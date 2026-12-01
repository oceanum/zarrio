"""
Enhanced core functionality for zarrio with retry logic for missing data and datamesh support.
"""

import logging
import time
import os
from typing import Dict, Optional, Union, Any, List
from pathlib import Path
from functools import cached_property

import xarray as xr
import numpy as np
import dask.array as da
import zarr

from .guarded_regions import GuardedRegionReceipt
from .packing import Packer
from .time import TimeManager
from .exceptions import ConversionError, RetryLimitExceededError
from .models import (
    ZarrConverterConfig,
    ChunkingConfig,
    PackingConfig,
    CompressionConfig,
    TimeConfig,
    VariableConfig,
    MissingDataConfig,
    RemoteFileConfig,
    DATAMESH_AVAILABLE,
)

# Try to import fsspec for remote file support
try:
    import fsspec

    FSSPEC_AVAILABLE = True
except ImportError:
    FSSPEC_AVAILABLE = False

if DATAMESH_AVAILABLE:
    from oceanum.datamesh.datasource import Datasource
    from oceanum.datamesh import Connector
    from oceanum.datamesh.zarr import ZarrClient
    from oceanum.datamesh.session import Session
    from oceanum.datamesh.exceptions import DatameshConnectError
else:
    Datasource = None
    Connector = None
    ZarrClient = None
    Session = None
    DatameshConnectError = Exception

logger = logging.getLogger(__name__)


class ZarrConverter:
    """Main class for converting data to Zarr format with retry logic."""

    def __init__(self, config: Optional[ZarrConverterConfig] = None, **kwargs):
        """
        Initialize the ZarrConverter.

        Args:
            config: Pydantic configuration object
            **kwargs: Backward compatibility parameters
        """
        if config is None:
            # Create config from kwargs for backward compatibility
            config_dict = {}

            # Map old parameter names to new ones
            if "chunking" in kwargs:
                config_dict["chunking"] = kwargs["chunking"]
            if "compression" in kwargs:
                config_dict["compression"] = {"method": kwargs["compression"]}
            if "packing" in kwargs:
                config_dict["packing"] = {"enabled": kwargs["packing"]}
            if "packing_bits" in kwargs:
                if "packing" not in config_dict:
                    config_dict["packing"] = {}
                config_dict["packing"]["bits"] = kwargs["packing_bits"]
            if "time_dim" in kwargs:
                config_dict["time"] = {"dim": kwargs["time_dim"]}
            if "append_dim" in kwargs:
                if "time" not in config_dict:
                    config_dict["time"] = {}
                config_dict["time"]["append_dim"] = kwargs["append_dim"]
            if "retries_on_missing" in kwargs:
                if "missing_data" not in config_dict:
                    config_dict["missing_data"] = {}
                config_dict["missing_data"]["retries_on_missing"] = kwargs[
                    "retries_on_missing"
                ]
            if "missing_check_vars" in kwargs:
                if "missing_data" not in config_dict:
                    config_dict["missing_data"] = {}
                config_dict["missing_data"]["missing_check_vars"] = kwargs[
                    "missing_check_vars"
                ]

            config = ZarrConverterConfig(**config_dict)

        self.config = config

        # Initialize components
        self.packer = (
            Packer(nbits=config.packing.bits) if config.packing.enabled else None
        )
        self.time_manager = TimeManager(time_dim=config.time.dim)

        # Initialize missing data handler counters
        self.retried_on_missing = 0

        # Internal state
        self._current_dataset = None
        self._region = None

        # Datamesh session state
        self._session = None
        self._store = None
        self._cycle = None
        self._guarded_failed = False

    @classmethod
    def from_config_file(cls, config_path: Union[str, Path]) -> "ZarrConverter":
        """
        Create ZarrConverter from configuration file.

        Args:
            config_path: Path to configuration file (YAML or JSON)

        Returns:
            ZarrConverter instance
        """
        from .models import load_config_from_file

        config = load_config_from_file(config_path)
        return cls(config=config)

    @cached_property
    def conn(self) -> Optional[Connector]:
        """Datamesh connector."""
        if not self.config.datamesh:
            return None
        return Connector(
            token=self.config.datamesh.token, service=self.config.datamesh.service
        )

    @property
    def use_datamesh_zarr_client(self) -> bool:
        """Whether to use the datamesh zarr client."""
        if not self.config.datamesh:
            return False
        return (
            self.config.datamesh.datasource is not None
            and self.config.datamesh.use_zarr_client
        )

    @property
    def guarded_region_writes(self) -> bool:
        return bool(self.config.datamesh and self.config.datamesh.guarded_region_writes)

    def _get_store(
        self, cycle: Optional[Any] = None, group: Optional[str] = None
    ) -> Union[str, Path, Any]:
        """Get the store path or datamesh zarr client."""
        if self.guarded_region_writes:
            raise ConversionError("Guarded mode only supports template and region writes")
        if self.use_datamesh_zarr_client and self.config.datamesh:
            logger.info(
                f"Writing to the {self.config.datamesh.datasource.id} datamesh store"
            )
            # Set the group to the cycle if provided
            if cycle is not None:
                logger.info(f"Writing to cycle group {cycle}")
                self._cycle = cycle
            # Persist the group for potential metadata updates
            if group is not None:
                self._group = group
            # Avoid opening a new session if already open
            if self._session is not None:
                return self._store
            # Start the session
            self._session = Session.acquire(self.conn)
            # Create the store
            self._store = ZarrClient(
                self.conn,
                self.config.datamesh.datasource.id,
                self._session,
                api="zarr",
                nocache=True,
            )
            return self._store
        else:
            # For regular file-based stores, we would return a path
            # This would be set by the calling method
            return self._store

    def _close_session(self) -> None:
        """Close the datamesh session if open."""
        if self._session is not None:
            logger.info("Closing datamesh session")
            self._session.close(finalise_write=True)
            self._session = None
        else:
            logger.info("No datamesh session to close")

    def _update_datamesh_metadata(self) -> None:
        """Update the datasource metadata on the datamesh server after writing data.

        The zarr data is written via the ZarrClient, but the datasource metadata
        (coordinates, schema, geometry, time range) is never sent to the server.
        This method fills that gap by fetching the existing datasource,
        updating its properties from the written dataset, and persisting them.
        """
        if not self.use_datamesh_zarr_client or not self.conn:
            return

        ds_config = self.config.datamesh.datasource
        if ds_config is None:
            return

        try:
            # Get the existing datasource from the server
            ds = self.conn.get_datasource(ds_config.id)

            # Update coordinates from config (these were set on the config object
            # but never persisted to the server)
            if ds_config.coordinates:
                ds.coordinates = ds_config.coordinates

            # Set the schema from the written dataset
            if self._current_dataset is not None:
                ds.dataschema = self._current_dataset.to_dict(data=False)

            # Guess geometry and time range from the written data.
            # Clear timerange/geom first because the server may return default
            # values (e.g. Unix epoch for tstart) which would make
            # _guess_props's "if not self.tstart" check fail.
            ds.tstart = None
            ds.tend = None
            ds.geom = None
            if self._current_dataset is not None:
                ds._guess_props(self._current_dataset)

            # Copy over other config properties
            if ds_config.name:
                ds.name = ds_config.name
            if ds_config.description:
                ds.description = ds_config.description
            if ds_config.tags:
                ds.tags = ds_config.tags
            if ds_config.labels:
                ds.labels = ds_config.labels
            if ds_config.info:
                ds.info = ds_config.info
            if ds_config.details:
                ds.details = ds_config.details
            if ds_config.geom:
                ds.geom = ds_config.geom
            if ds_config.tstart:
                ds.tstart = ds_config.tstart
            if ds_config.tend:
                ds.tend = ds_config.tend

            # Write the metadata back to the server
            self.conn._metadata_write(ds)
            logger.info(
                f"Updated datasource {ds_config.id} metadata on datamesh"
            )

        except Exception as e:
            logger.warning(f"Failed to update datasource metadata: {e}")

    def _get_rolling_archive_backend(
        self,
        output_path: Union[str, Path, Any],
        group: Optional[str] = None,
    ) -> Optional[Any]:
        """Get appropriate backend for rolling archive operations.

        Args:
            output_path: Path to output Zarr store or datamesh client
            group: Optional group name for datamesh

        Returns:
            RollingArchiveBackend instance or None if rolling archive disabled
        """
        if not self.config.rolling_archive.enabled:
            return None

        # Import here to avoid circular imports
        from .rolling_archive import (
            DatameshRollingArchiveBackend,
            FileRollingArchiveBackend,
        )

        if self.use_datamesh_zarr_client:
            # Get ZarrClient from existing session
            zarr_client = self._get_store(cycle=self._cycle, group=group)
            return DatameshRollingArchiveBackend(zarr_client)
        else:
            return FileRollingArchiveBackend(output_path)

    def cleanup_archive(
        self, output_path: Union[str, Path, Any], dry_run: bool = False
    ) -> Dict[str, Any]:
        """Clean up expired groups from archive.

        Args:
            output_path: Path to Zarr store or datamesh client
            dry_run: If True, simulate cleanup without deleting

        Returns:
            Dict with 'deleted', 'kept', 'skipped', 'failed' lists
        """
        if self.guarded_region_writes:
            raise ConversionError("Cleanup is not supported in guarded mode")
        backend = self._get_rolling_archive_backend(output_path)
        if not backend:
            logger.debug("Rolling archive not enabled")
            return {"deleted": [], "kept": [], "skipped": [], "failed": []}

        # Get all groups
        groups = backend.enumerate_groups()
        if not groups:
            logger.debug("No groups found in archive")
            return {"deleted": [], "kept": [], "skipped": [], "failed": []}

        # Calculate cutoff time
        from datetime import datetime, timedelta

        retention = self.config.rolling_archive.retention_window
        cutoff = datetime.now() - retention

        # Categorize groups
        expired = []
        kept = []
        skipped = []

        time_attr = self.config.rolling_archive.time_reference_attr

        for group in groups:
            timestamp = backend.get_group_timestamp(group, time_attr)
            if timestamp is None:
                logger.warning(f"Could not parse timestamp for group {group}, skipping")
                skipped.append(group)
            elif timestamp < cutoff:
                expired.append((group, timestamp))
            else:
                kept.append(group)

        min_keep = self.config.rolling_archive.min_groups_to_keep

        kept_with_timestamps = [
            (g, backend.get_group_timestamp(g, time_attr)) for g in kept
        ]
        all_with_timestamps = expired + kept_with_timestamps
        all_with_timestamps.sort(key=lambda x: x[1], reverse=True)

        if len(all_with_timestamps) > min_keep:
            newest_groups = all_with_timestamps[:min_keep]
            groups_to_keep = set(g for g, _ in newest_groups)

            new_expired = []
            new_kept = []

            for g, ts in all_with_timestamps:
                if g in groups_to_keep:
                    new_kept.append(g)
                else:
                    new_expired.append((g, ts))

            for g in new_kept:
                if g not in kept:
                    logger.info(
                        f"Keeping group {g} to maintain minimum of {min_keep} groups"
                    )

            expired = new_expired
            kept = new_kept
        else:
            kept = [g for g, _ in all_with_timestamps]
            expired = []

        # Extract just group names for deletion
        expired_groups = [group for group, _ in expired]

        # Delete expired groups
        if expired_groups:
            logger.info(
                f"Deleting {len(expired_groups)} expired groups (cutoff: {cutoff})"
            )
            result = backend.delete_groups(expired_groups, dry_run=dry_run)
            deleted = result.get("deleted", [])
            failed = result.get("failed", [])
        else:
            logger.debug("No expired groups to delete")
            deleted = []
            failed = []

        return {"deleted": deleted, "kept": kept, "skipped": skipped, "failed": failed}

    def _cleanup_if_enabled(
        self, output_path: Union[str, Path, Any], skip_cleanup: bool = False
    ) -> None:
        """Trigger cleanup if rolling archive is enabled.

        Args:
            output_path: Path to Zarr store or datamesh client
            skip_cleanup: If True, skip cleanup even if enabled
        """
        if skip_cleanup:
            return

        if not (
            self.config.rolling_archive.enabled
            and self.config.rolling_archive.auto_cleanup
        ):
            return

        try:
            result = self.cleanup_archive(output_path, dry_run=False)
            logger.info(
                f"Rolling archive cleanup: deleted={len(result['deleted'])}, "
                f"kept={len(result['kept'])}, skipped={len(result['skipped'])}"
            )
            if result["failed"]:
                logger.warning(
                    f"Failed to delete {len(result['failed'])} groups: {result['failed']}"
                )
        except Exception as e:
            logger.warning(f"Rolling archive cleanup failed: {e}")
            # Don't fail the primary operation

    def create_template(
        self,
        template_dataset: xr.Dataset,
        output_path: Optional[Union[str, Path]],
        global_start: Optional[Any] = None,
        global_end: Optional[Any] = None,
        freq: Optional[str] = None,
        compute: bool = False,
        cycle: Optional[Any] = None,
        group: Optional[str] = None,
        intelligent_chunking: bool = False,
        access_pattern: str = "balanced",
    ) -> Optional[GuardedRegionReceipt]:
        """
        Create a template Zarr archive for parallel writing.

        Args:
            template_dataset: Dataset to use as template for structure and metadata
            output_path: Path to output Zarr store
            global_start: Start time for the full archive
            global_end: End time for the full archive
            freq: Frequency for time coordinate (inferred from template if not provided)
            compute: Whether to compute immediately (False for template only)
            cycle: Cycle information for datamesh
            intelligent_chunking: Whether to perform intelligent chunking based on full archive dimensions
            access_pattern: Access pattern for chunking optimization ("temporal", "spatial", "balanced")

        Returns:
            GuardedRegionReceipt in guarded Datamesh mode, otherwise None.
        """
        if self.guarded_region_writes:
            from .guarded_regions import create_guarded_template

            return create_guarded_template(
                self,
                template_dataset,
                global_start,
                global_end,
                freq,
                compute,
                cycle,
                group,
                intelligent_chunking,
            )
        try:
            # Use config values if not provided
            if global_start is None:
                global_start = self.config.time.global_start
            if global_end is None:
                global_end = self.config.time.global_end
            if freq is None:
                freq = self.config.time.freq

            # Create the full archive dataset
            archive_ds = self._create_hindcast_template(
                template_dataset, global_start, global_end, freq
            )

            # Setup encoding
            encoding = self._setup_template_encoding(archive_ds)

            # Apply chunking
            chunking_dict = self._chunking_config_to_dict()

            # If intelligent chunking is requested and we have global time range info,
            # calculate optimal chunking based on the full archive dimensions
            if (
                intelligent_chunking
                and global_start is not None
                and global_end is not None
            ):
                logger.info(
                    "Performing intelligent chunking based on full archive dimensions"
                )

                # Create full time coordinate to get actual size
                import pandas as pd

                full_time = pd.date_range(start=global_start, end=global_end, freq=freq)
                full_time_size = len(full_time)

                # Get dimensions from template dataset and replace time dimension with full size
                dimensions = dict(template_dataset.sizes)
                time_dim = self.config.time.dim
                if time_dim in dimensions:
                    dimensions[time_dim] = full_time_size

                # Get data type size (assume float32 if not specified)
                dtype_size_bytes = 4
                if template_dataset.data_vars:
                    # Get dtype of first variable
                    first_var = next(iter(template_dataset.data_vars.values()))
                    dtype_size_bytes = first_var.dtype.itemsize

                # Get target chunk size from config or default to 50 MB
                target_chunk_size_mb = self.config.target_chunk_size_mb or 50

                # Perform chunking analysis based on full archive dimensions
                from .chunking import get_chunk_recommendation

                recommendation = get_chunk_recommendation(
                    dimensions=dimensions,
                    dtype_size_bytes=dtype_size_bytes,
                    access_pattern=access_pattern,
                    target_chunk_size_mb=target_chunk_size_mb,
                )

                # Use recommended chunking
                chunking_dict = recommendation.chunks
                logger.info(f"Applied intelligent chunking: {chunking_dict}")
                logger.info(
                    f"Estimated chunk size: {recommendation.estimated_chunk_size_mb:.2f} MB"
                )

                if recommendation.warnings:
                    for warning in recommendation.warnings:
                        logger.warning(warning)
            else:
                # Use existing chunking configuration
                if chunking_dict:
                    archive_ds = archive_ds.chunk(chunking_dict)

            # Apply chunking if we have chunking configuration
            if chunking_dict:
                archive_ds = archive_ds.chunk(chunking_dict)

            # Get store (could be file path or datamesh client)
            store = (
                self._get_store(cycle, group=group)
                if self.use_datamesh_zarr_client
                else output_path
            )

            # Write template (compute=False means metadata only)
            archive_ds.to_zarr(
                store, mode="w", encoding=encoding, compute=compute, group=group
            )

            logger.info(f"Created template Zarr archive at {output_path}")

            # Close datamesh session if used
            self._close_session()

        except Exception as e:
            logger.error(f"Template creation failed: {e}")
            # Close datamesh session if used
            self._close_session()
            raise ConversionError(f"Failed to create template: {e}") from e

    def _chunking_config_to_dict(self) -> Dict[str, int]:
        """Convert ChunkingConfig to dictionary."""
        chunking_dict = {}
        if self.config.chunking.time is not None:
            chunking_dict["time"] = self.config.chunking.time
        if self.config.chunking.lat is not None:
            chunking_dict["lat"] = self.config.chunking.lat
        if self.config.chunking.lon is not None:
            chunking_dict["lon"] = self.config.chunking.lon
        return chunking_dict

    def _create_hindcast_template(
        self,
        template_ds: xr.Dataset,
        global_start: Optional[Any] = None,
        global_end: Optional[Any] = None,
        freq: Optional[str] = None,
    ) -> xr.Dataset:
        """
        Create a hindcast template dataset with full time range.

        Args:
            template_ds: Template dataset to base structure on
            global_start: Start time for the full archive
            global_end: End time for the full archive
            freq: Frequency for time coordinate (inferred from template if not provided)

        Returns:
            Template dataset with full time range
        """
        # Determine time range
        if global_start is None:
            global_start = template_ds[self.config.time.dim].to_index()[0]
        if global_end is None:
            global_end = template_ds[self.config.time.dim].to_index()[-1]
        if freq is None:
            if len(template_ds[self.config.time.dim]) >= 2:
                times = template_ds[self.config.time.dim].to_index()
                freq = times[1] - times[0]
            else:
                # Default to daily if we can't infer
                freq = "1D"

        # Create full time coordinate
        import pandas as pd

        full_time = pd.date_range(start=global_start, end=global_end, freq=freq)

        # Create template dataset with dask arrays
        template_archive = xr.Dataset()

        # Copy global attributes
        template_archive.attrs.update(template_ds.attrs)

        # First, copy coordinate variables
        for coord_name in template_ds.coords:
            if coord_name == self.config.time.dim:
                # Replace time coordinate with full range while preserving CF metadata.
                template_archive.coords[coord_name] = xr.DataArray(
                    full_time,
                    dims=(coord_name,),
                )
            else:
                # Keep other coordinates as they are
                template_archive.coords[coord_name] = template_ds.coords[coord_name]

        # Then create variables with full time dimension
        for var_name, var in template_ds.data_vars.items():
            # Get dimensions and coordinates
            dims = var.dims
            coords = {}
            shape = []
            chunks = []

            # Process each dimension
            for i, dim in enumerate(dims):
                if dim == self.config.time.dim:
                    # An unlabeled time dimension has no coordinate to reuse.
                    if dim in template_archive.coords:
                        coords[dim] = template_archive.coords[dim]
                    shape.append(len(full_time))
                else:
                    # Use original coordinate
                    if dim in var.coords:
                        coords[dim] = var.coords[dim]
                    shape.append(var.sizes[dim])

                # Determine chunking
                chunking_dict = self._chunking_config_to_dict()
                if dim in chunking_dict:
                    chunks.append(chunking_dict[dim])
                else:
                    # Use variable's original chunking or full dimension size
                    if (
                        hasattr(var.data, "chunks")
                        and var.data.chunks
                        and i < len(var.data.chunks)
                    ):
                        chunks.append(var.data.chunks[i])
                    else:
                        chunks.append(shape[-1])

            # Create empty dask array
            data = da.zeros(shape, chunks=chunks, dtype=var.dtype)

            # Add variable to template
            template_archive[var_name] = xr.DataArray(
                data=data, coords=coords, dims=dims, attrs=var.attrs
            )
            if not self.config.packing.enabled:
                # Retain the source CF packing contract, not NetCDF backend options.
                for key in ("dtype", "_FillValue", "scale_factor", "add_offset"):
                    if key in var.encoding:
                        template_archive[var_name].encoding[key] = var.encoding[key]

        if (
            self.config.time.dim in template_archive.coords
            and self.config.time.dim in template_ds.coords
        ):
            time_coord = template_archive.coords[self.config.time.dim]
            source_time_coord = template_ds.coords[self.config.time.dim]
            time_coord.attrs.update(source_time_coord.attrs)
            time_coord.encoding.update(source_time_coord.encoding)

        return template_archive

    def write_region(
        self,
        input_path: Union[str, Path],
        zarr_path: Optional[Union[str, Path]],
        region: Optional[Dict[str, slice]] = None,
        variables: Optional[list] = None,
        drop_variables: Optional[list] = None,
        cycle: Optional[Any] = None,
        group: Optional[str] = None,
        skip_cleanup: bool = False,
    ) -> Optional[GuardedRegionReceipt]:
        """
        Write data to a specific region of an existing Zarr store with retry logic.

        Args:
            input_path: Path to input file
            zarr_path: Path to existing Zarr store
            region: Dictionary specifying the region to write to
            variables: List of variables to include (None for all)
            drop_variables: List of variables to exclude
            cycle: Cycle information for datamesh
            group: Optional datamesh group to write into
            skip_cleanup: Skip rolling archive cleanup even if enabled

        Returns:
            GuardedRegionReceipt in guarded Datamesh mode, otherwise None.
        """
        if self.guarded_region_writes:
            from .guarded_regions import write_guarded_region

            return write_guarded_region(
                self, input_path, region, variables, drop_variables, cycle, group
            )
        try:
            # Reset retry counter for new operation
            self.retried_on_missing = 0

            # Get store (could be file path or datamesh client)
            store = (
                self._get_store(cycle, group=group)
                if self.use_datamesh_zarr_client
                else zarr_path
            )

            # Perform the actual write operation with retry logic
            self._write_region_with_retry(
                input_path, store, region, variables, drop_variables, group
            )

            self._cleanup_if_enabled(zarr_path, skip_cleanup=skip_cleanup)

            # Update datasource metadata on datamesh if applicable
            self._update_datamesh_metadata()

            # Close datamesh session if used
            self._close_session()

        except Exception as e:
            logger.error(f"Region writing failed: {e}")
            # Close datamesh session if used
            self._close_session()
            raise ConversionError(f"Failed to write region: {e}") from e

    def _write_region_with_retry(
        self,
        input_path: Union[str, Path],
        zarr_path: Union[str, Path],
        region: Optional[Dict[str, slice]] = None,
        variables: Optional[list] = None,
        drop_variables: Optional[list] = None,
        group: Optional[str] = None,
    ) -> None:
        """
        Write data to a specific region with retry logic for missing data.

        Args:
            input_path: Path to input file
            zarr_path: Path to existing Zarr store
            region: Dictionary specifying the region to write to
            variables: List of variables to include (None for all)
            drop_variables: List of variables to exclude
            group: Optional datamesh group to write into
        """
        max_retries = self.config.missing_data.retries_on_missing

        while True:
            try:
                # Open dataset
                ds = self._open_dataset(input_path)

                # Process dataset
                ds = self._process_dataset(ds, variables, drop_variables)

                # Store current dataset for missing data check
                self._current_dataset = ds

                # If no region specified, determine automatically
                if region is None:
                    region = self._determine_region(ds, zarr_path)

                # Store region for missing data check
                self._region = region

                # Setup encoding (minimal for region writing)
                encoding = {}

                # Apply chunking
                chunking_dict = self._chunking_config_to_dict()
                if chunking_dict:
                    ds = ds.chunk(chunking_dict)

                # Write to region
                ds.to_zarr(
                    zarr_path,
                    region=region,
                    encoding=encoding,
                    safe_chunks=False,
                    group=group,
                )

                logger.info(
                    f"Successfully wrote region {region} from {input_path} to {zarr_path}"
                )

                # Check for missing data if configured
                if self.config.missing_data.missing_check_vars and self._has_missing(
                    zarr_path, ds, region
                ):
                    logger.info("Missing data detected - rewriting region")
                    if self.retried_on_missing < max_retries:
                        self.retried_on_missing += 1
                        logger.info(f"Retry {self.retried_on_missing}/{max_retries}")
                        # Wait a bit before retry to allow system to stabilize
                        time.sleep(0.1 * self.retried_on_missing)
                        continue
                    else:
                        raise RetryLimitExceededError(
                            f"Missing data present, retry limit exceeded after "
                            f"{self.retried_on_missing} retries"
                        )
                else:
                    # Success - no missing data or missing data check disabled
                    break

            except RetryLimitExceededError:
                raise
            except Exception as e:
                logger.error(f"Region writing attempt failed: {e}")
                if self.retried_on_missing < max_retries:
                    self.retried_on_missing += 1
                    logger.info(f"Retry {self.retried_on_missing}/{max_retries}")
                    # Wait a bit before retry
                    time.sleep(0.1 * self.retried_on_missing)
                    continue
                else:
                    raise ConversionError(
                        f"Region writing failed after {self.retried_on_missing} retries: {e}"
                    ) from e

    def _has_missing(
        self,
        zarr_path: Union[str, Path],
        input_dataset: xr.Dataset,
        region: Optional[Dict[str, slice]] = None,
    ) -> bool:
        """
        Check data just written for missing values.

        Args:
            zarr_path: Path to Zarr store
            input_dataset: Input dataset that was written
            region: Region that was written to

        Returns:
            True if missing data is detected, False otherwise
        """
        if not self.config.missing_data.missing_check_vars:
            logger.warning("No vars specified for checking for missing values")
            return False

        try:
            # Open existing Zarr store
            with xr.open_zarr(zarr_path, consolidated=True) as store_dset:
                # Determine variables to check
                missing_check_vars = self.config.missing_data.missing_check_vars
                if missing_check_vars == "all":
                    missing_check_vars = list(store_dset.data_vars.keys())
                elif not isinstance(missing_check_vars, (list, tuple)):
                    logger.warning(
                        "`missing_check_vars` must be one of 'all', None or a list of data"
                        f" vars to check for missing values, got {missing_check_vars}"
                    )
                    return False

                # Datasets to compare
                dset_out = store_dset[missing_check_vars]
                dset_in = input_dataset[missing_check_vars]

                # Missing values from input and output datasets
                if region is not None:
                    region_filtered = {
                        k: v for k, v in region.items() if k in dset_in.dims
                    }
                    dsmiss_in = dset_in.isnull()
                    dsmiss_out = dset_out.isel(region_filtered).isnull()
                else:
                    dsmiss_in = dset_in.isnull()
                    dsmiss_out = dset_out.isnull()

                # Check missing values are equal for each variable
                _has_missing = False
                for var in dsmiss_out.data_vars:
                    if not (dsmiss_out[var] == dsmiss_in[var]).all():
                        logger.warning(
                            f"Variable '{var}' has missing values in store {zarr_path} "
                            f"that are not present in input dataset {input_dataset.encoding.get('source', 'unknown')}"
                        )
                        _has_missing = True

                return _has_missing

        except Exception as e:
            logger.warning(f"Could not check for missing data: {e}")
            return False

    def _determine_region(
        self, ds: xr.Dataset, zarr_path: Union[str, Path]
    ) -> Dict[str, slice]:
        """
        Automatically determine the region for writing based on time coordinates.

        Args:
            ds: Dataset to write
            zarr_path: Path to existing Zarr store

        Returns:
            Dictionary specifying the region to write to
        """
        # Open existing Zarr store
        existing_ds = xr.open_zarr(zarr_path)

        # Get time ranges
        ds_start = ds[self.config.time.dim].to_index()[0]
        ds_end = ds[self.config.time.dim].to_index()[-1]
        existing_times = existing_ds[self.config.time.dim].to_index()

        # Find indices in existing dataset
        start_idx = np.searchsorted(existing_times, ds_start, side="left")
        end_idx = np.searchsorted(existing_times, ds_end, side="right")

        # Create region dictionary
        region = {self.config.time.dim: slice(start_idx, end_idx)}

        # Add full slices for other dimensions
        for dim in existing_ds.dims:
            if dim != self.config.time.dim:
                region[dim] = slice(None)

        return region

    def convert(
        self,
        input_path: Union[str, Path],
        output_path: Optional[Union[str, Path]] = None,
        variables: Optional[list] = None,
        drop_variables: Optional[list] = None,
        attrs: Optional[Dict[str, Any]] = None,
        cycle: Optional[Any] = None,
        group: Optional[str] = None,
        intelligent_chunking: bool = False,
        access_pattern: Optional[str] = None,
        skip_cleanup: bool = False,
    ) -> None:
        """
        Convert input data to Zarr format with retry logic.

        Args:
            input_path: Path to input file
            output_path: Path to output Zarr store (optional if using datamesh)
            variables: List of variables to include (None for all)
            drop_variables: List of variables to exclude
            attrs: Additional global attributes to add
            cycle: Cycle information for datamesh
            group: Optional datamesh group to write into
            intelligent_chunking: Whether to use intelligent chunking based on dataset dimensions
            access_pattern: Access pattern for intelligent chunking ("temporal", "spatial", "balanced")
            skip_cleanup: Skip rolling archive cleanup even if enabled
        """
        if self.guarded_region_writes:
            raise ConversionError("Convert is not supported in guarded mode")
        try:
            # Reset retry counter for new operation
            self.retried_on_missing = 0

            # Check zarr version compatibility with datamesh
            if self.use_datamesh_zarr_client:
                zarr_version = tuple(map(int, zarr.__version__.split(".")[:2]))
                if zarr_version >= (3, 0):
                    raise ConversionError(
                        "Datamesh integration requires zarr < 3.0. "
                        f"Current zarr version is {zarr.__version__}. "
                        "Please downgrade: pip install 'zarr<3'"
                    )

            # Get store (could be file path or datamesh client)
            store = (
                self._get_store(cycle, group=group)
                if self.use_datamesh_zarr_client
                else output_path
            )

            # Perform conversion with retry logic
            self._convert_with_retry(
                input_path,
                store,
                variables,
                drop_variables,
                attrs,
                group,
                intelligent_chunking=intelligent_chunking,
                access_pattern=access_pattern or self.config.access_pattern,
            )

            self._cleanup_if_enabled(output_path or store, skip_cleanup=skip_cleanup)

            # Update datasource metadata on datamesh if applicable
            self._update_datamesh_metadata()

            # Close datamesh session if used
            self._close_session()

        except Exception as e:
            logger.error(f"Conversion failed: {e}")
            # Close datamesh session if used
            self._close_session()
            raise ConversionError(f"Failed to convert {input_path} to Zarr: {e}") from e

    def _convert_with_retry(
        self,
        input_path: Union[str, Path],
        store: Union[str, Path, Any],
        variables: Optional[list] = None,
        drop_variables: Optional[list] = None,
        attrs: Optional[Dict[str, Any]] = None,
        group: Optional[str] = None,
        intelligent_chunking: bool = False,
        access_pattern: str = "balanced",
    ) -> None:
        """
        Convert input data to Zarr format with retry logic.

        Args:
            input_path: Path to input file
            store: Path to output Zarr store or datamesh client
            variables: List of variables to include (None for all)
            drop_variables: List of variables to exclude
            attrs: Additional global attributes to add
            group: Optional datamesh group to write into
            intelligent_chunking: Whether to use intelligent chunking based on dataset dimensions
            access_pattern: Access pattern for intelligent chunking ("temporal", "spatial", "balanced")
        """
        max_retries = self.config.missing_data.retries_on_missing

        while True:
            try:
                # Open dataset
                ds = self._open_dataset(input_path)

                # Process dataset
                ds = self._process_dataset(ds, variables, drop_variables, attrs)

                # Store current dataset for missing data check
                self._current_dataset = ds

                # Setup encoding
                encoding = self._setup_encoding(ds)

                # Apply chunking
                chunking_dict = self._chunking_config_to_dict()

                # If intelligent chunking is requested, calculate optimal chunking
                if intelligent_chunking:
                    logger.info(
                        f"Performing intelligent chunking with access pattern: {access_pattern}"
                    )

                    # Get dimensions from dataset
                    dimensions = dict(ds.sizes)

                    # Get data type size (assume float32 if not specified)
                    dtype_size_bytes = 4
                    if ds.data_vars:
                        first_var = next(iter(ds.data_vars.values()))
                        dtype_size_bytes = first_var.dtype.itemsize

                    # Get target chunk size from config or default
                    target_chunk_size_mb = self.config.target_chunk_size_mb or 50

                    # Perform chunking analysis
                    from .chunking import get_chunk_recommendation

                    recommendation = get_chunk_recommendation(
                        dimensions=dimensions,
                        dtype_size_bytes=dtype_size_bytes,
                        access_pattern=access_pattern,
                        target_chunk_size_mb=target_chunk_size_mb,
                    )

                    # Merge with any user-specified chunking (user takes precedence)
                    chunking_dict = recommendation.chunks.copy()
                    manual_chunks = self._chunking_config_to_dict()
                    if manual_chunks:
                        chunking_dict.update(manual_chunks)

                    logger.info(f"Applied intelligent chunking: {chunking_dict}")
                    logger.info(
                        f"Estimated chunk size: {recommendation.estimated_chunk_size_mb:.2f} MB"
                    )

                    if recommendation.warnings:
                        for warning in recommendation.warnings:
                            logger.warning(warning)

                if chunking_dict:
                    ds = ds.chunk(chunking_dict)

                # Write to Zarr
                ds.to_zarr(store, mode="w", encoding=encoding, group=group)

                logger.info(f"Successfully converted {input_path} to store")

                # Check for missing data if configured
                # For datamesh, we need to check differently
                if self.config.missing_data.missing_check_vars:
                    if self.use_datamesh_zarr_client:
                        # For datamesh, we'll skip the missing data check for now
                        # A more sophisticated implementation would check the written data
                        logger.info("Skipping missing data check for datamesh store")
                    elif self._has_missing(store, ds):
                        logger.info("Missing data detected - rewriting")
                        if self.retried_on_missing < max_retries:
                            self.retried_on_missing += 1
                            logger.info(
                                f"Retry {self.retried_on_missing}/{max_retries}"
                            )
                            # Wait a bit before retry to allow system to stabilize
                            time.sleep(0.1 * self.retried_on_missing)
                            continue
                        else:
                            raise RetryLimitExceededError(
                                f"Missing data present, retry limit exceeded after "
                                f"{self.retried_on_missing} retries"
                            )

                # Success - no missing data or missing data check disabled
                break

            except RetryLimitExceededError:
                raise
            except Exception as e:
                logger.error(f"Conversion attempt failed: {e}")
                if self.retried_on_missing < max_retries:
                    self.retried_on_missing += 1
                    logger.info(f"Retry {self.retried_on_missing}/{max_retries}")
                    # Wait a bit before retry
                    time.sleep(0.1 * self.retried_on_missing)
                    continue
                else:
                    raise ConversionError(
                        f"Conversion failed after {self.retried_on_missing} retries: {e}"
                    ) from e

    def append(
        self,
        input_path: Union[str, Path],
        zarr_path: Union[str, Path],
        variables: Optional[list] = None,
        drop_variables: Optional[list] = None,
        group: Optional[str] = None,
        skip_cleanup: bool = False,
    ) -> None:
        """
        Append data to an existing Zarr store with retry logic.

        Args:
            input_path: Path to input file
            zarr_path: Path to existing Zarr store
            variables: List of variables to include (None for all)
            drop_variables: List of variables to exclude
            group: Optional datamesh group to write into
            skip_cleanup: Skip rolling archive cleanup even if enabled
        """
        if self.guarded_region_writes:
            raise ConversionError("Append is not supported in guarded mode")
        try:
            # Reset retry counter for new operation
            self.retried_on_missing = 0

            # Perform append with retry logic
            self._append_with_retry(
                input_path, zarr_path, variables, drop_variables, group
            )

            self._cleanup_if_enabled(zarr_path, skip_cleanup=skip_cleanup)

            # Close datamesh session if used
            self._close_session()

        except Exception as e:
            logger.error(f"Append failed: {e}")
            # Close datamesh session if used
            self._close_session()
            raise ConversionError(
                f"Failed to append {input_path} to {zarr_path}: {e}"
            ) from e

    def _append_with_retry(
        self,
        input_path: Union[str, Path],
        zarr_path: Union[str, Path],
        variables: Optional[list] = None,
        drop_variables: Optional[list] = None,
        group: Optional[str] = None,
    ) -> None:
        """
        Append data to an existing Zarr store with retry logic.

        Args:
            input_path: Path to input file
            zarr_path: Path to existing Zarr store
            variables: List of variables to include (None for all)
            drop_variables: List of variables to exclude
            group: Optional datamesh group to write into
        """
        max_retries = self.config.missing_data.retries_on_missing

        while True:
            try:
                # Open datasets
                new_ds = self._open_dataset(input_path)
                existing_ds = xr.open_zarr(zarr_path)

                # Process new dataset
                new_ds = self._process_dataset(new_ds, variables, drop_variables)

                # Store current dataset for missing data check
                self._current_dataset = new_ds

                # Align time dimensions
                new_ds = self.time_manager.align_for_append(existing_ds, new_ds)

                # Setup encoding (minimal for append)
                encoding = {}

                # Apply chunking
                chunking_dict = self._chunking_config_to_dict()
                if chunking_dict:
                    new_ds = new_ds.chunk(chunking_dict)

                # Append to Zarr
                new_ds.to_zarr(
                    zarr_path,
                    append_dim=self.config.time.append_dim,
                    encoding=encoding,
                    group=group,
                )

                logger.info(f"Successfully appended {input_path} to {zarr_path}")

                # Check for missing data if configured
                if self.config.missing_data.missing_check_vars and self._has_missing(
                    zarr_path, new_ds
                ):
                    logger.info("Missing data detected - rewriting")
                    if self.retried_on_missing < max_retries:
                        self.retried_on_missing += 1
                        logger.info(f"Retry {self.retried_on_missing}/{max_retries}")
                        # Wait a bit before retry to allow system to stabilize
                        time.sleep(0.1 * self.retried_on_missing)
                        continue
                    else:
                        raise RetryLimitExceededError(
                            f"Missing data present, retry limit exceeded after "
                            f"{self.retried_on_missing} retries"
                        )
                else:
                    # Success - no missing data or missing data check disabled
                    break

            except RetryLimitExceededError:
                raise
            except Exception as e:
                logger.error(f"Append attempt failed: {e}")
                if self.retried_on_missing < max_retries:
                    self.retried_on_missing += 1
                    logger.info(f"Retry {self.retried_on_missing}/{max_retries}")
                    # Wait a bit before retry
                    time.sleep(0.1 * self.retried_on_missing)
                    continue
                else:
                    raise ConversionError(
                        f"Append failed after {self.retried_on_missing} retries: {e}"
                    ) from e

    def _is_remote_url(self, path: str) -> bool:
        """Check if path is a remote URL (e.g., gs://, s3://, https://)."""
        return "://" in path and not path.startswith("file://")

    def _open_remote_dataset(self, url: str) -> xr.Dataset:
        """Open remote dataset via fsspec.

        Args:
            url: Remote URL (e.g., gs://bucket/file.nc)

        Returns:
            xarray Dataset

        Raises:
            ImportError: If fsspec is not installed
            ValueError: If the file format is not supported
        """
        if not FSSPEC_AVAILABLE:
            raise ImportError(
                "Remote file support requires fsspec. "
                "Install with: pip install zarrio[remote]"
            )

        engine = self.config.remote_files.engine

        if url.endswith(".nc") or url.endswith(".nc4"):
            if engine == "h5netcdf":
                try:
                    import h5netcdf
                except ImportError:
                    raise ImportError(
                        "Remote NetCDF files require h5netcdf. "
                        "Install with: pip install zarrio[remote]"
                    )
            return xr.open_dataset(url, engine=engine)
        elif url.endswith(".zarr"):
            return xr.open_zarr(url)
        else:
            return xr.open_dataset(url, engine=engine)

    def _open_dataset(self, path: Union[str, Path]) -> xr.Dataset:
        """Open dataset from file or remote URL."""
        path_str = str(path)

        # Check if this is a remote URL
        if self._is_remote_url(path_str):
            logger.info(f"Opening remote dataset: {path_str}")
            return self._open_remote_dataset(path_str)

        # Local file handling
        if path_str.endswith(".nc") or path_str.endswith(".nc4"):
            return xr.open_dataset(path_str)
        elif path_str.endswith(".zarr"):
            return xr.open_zarr(path_str)
        else:
            return xr.open_dataset(path_str)

    def _process_dataset(
        self,
        ds: xr.Dataset,
        variables: Optional[list] = None,
        drop_variables: Optional[list] = None,
        attrs: Optional[Dict[str, Any]] = None,
    ) -> xr.Dataset:
        """Process dataset with standard operations."""
        # Select variables
        if variables is not None:
            ds = ds[variables]
        elif self.config.variables.include:
            ds = ds[self.config.variables.include]

        # Drop variables
        if drop_variables is not None:
            ds = ds.drop_vars(drop_variables, errors="ignore")
        elif self.config.variables.exclude:
            ds = ds.drop_vars(self.config.variables.exclude, errors="ignore")

        # Remove duplicate times
        ds = self.time_manager.remove_duplicates(ds)

        # Add attributes
        if attrs is not None:
            ds.attrs.update(attrs)
        elif self.config.attrs:
            ds.attrs.update(self.config.attrs)

        return ds

    def _setup_template_encoding(self, ds: xr.Dataset) -> Dict[str, Any]:
        """Preserve CF encodings when explicit template storage options are set."""
        encoding = self._setup_encoding(ds)
        if not self.config.packing.enabled:
            for name, options in encoding.items():
                for key in (
                    "dtype", "_FillValue", "scale_factor", "add_offset", "units", "calendar"
                ):
                    if key in ds[name].encoding:
                        options.setdefault(key, ds[name].encoding[key])
        return encoding

    def _setup_encoding(self, ds: xr.Dataset) -> Dict[str, Any]:
        """Setup encoding for Zarr storage."""
        encoding = {}

        # Setup compression
        if self.config.compression:
            compressor = self._create_compressor()
            for var in ds.data_vars:
                encoding[var] = {"compressor": compressor}

        if self.config.packing.enabled and self.packer:
            exclude_vars = self.config.packing.exclude or []
            variables_to_pack = [
                var
                for var in ds.data_vars
                if np.issubdtype(ds[var].dtype, np.number) and var not in exclude_vars
            ]

            packing_encoding = self.packer.setup_encoding(
                ds,
                variables=variables_to_pack,
                manual_ranges=self.config.packing.manual_ranges,
                auto_buffer_factor=self.config.packing.auto_buffer_factor,
                check_range_exceeded=self.config.packing.check_range_exceeded,
                range_exceeded_action=self.config.packing.range_exceeded_action,
            )
            encoding.update(packing_encoding)

        # Setup coordinate chunking
        for coord_name in ds.coords:
            if coord_name == self.config.time.append_dim:
                encoding[coord_name] = {
                    "chunks": (int(1e6),)
                }  # Large chunk for append dim
            else:
                encoding[coord_name] = {"chunks": ds[coord_name].shape}

        return encoding

    def _create_compressor(self):
        """Create compressor from configuration."""
        try:
            import zarr
            from zarr.codecs import BloscCodec

            if self.config.compression and self.config.compression.method:
                method = self.config.compression.method
                if method.startswith("blosc:"):
                    parts = method.split(":")
                    cname = parts[1] if len(parts) > 1 else "zstd"
                    clevel = int(parts[2]) if len(parts) > 2 else 1
                    return BloscCodec(cname=cname, clevel=clevel, shuffle="shuffle")

            # Default compressor
            return BloscCodec(cname="zstd", clevel=1, shuffle="shuffle")
        except ImportError:
            logger.warning("zarr not available, compression disabled")
            return None


# Convenience functions
def convert_to_zarr(
    input_path: Union[str, Path],
    output_path: Optional[Union[str, Path]] = None,
    chunking: Optional[Dict[str, int]] = None,
    compression: Optional[str] = None,
    packing: bool = False,
    packing_bits: int = 16,
    packing_manual_ranges: Optional[Dict[str, Dict[str, float]]] = None,
    packing_auto_buffer_factor: float = 0.01,
    packing_check_range_exceeded: bool = True,
    packing_range_exceeded_action: str = "warn",
    variables: Optional[list] = None,
    drop_variables: Optional[list] = None,
    attrs: Optional[Dict[str, Any]] = None,
    time_dim: str = "time",
    retries_on_missing: int = 0,
    missing_check_vars: Optional[Union[str, List[str]]] = "all",
    datamesh_datasource: Optional[Dict[str, Any]] = None,
    datamesh_token: Optional[str] = None,
    datamesh_service: str = "https://datamesh-v1.oceanum.io",
) -> None:
    """
    Convert data to Zarr format using default settings with retry logic.

    Args:
        input_path: Path to input file
        output_path: Path to output Zarr store (optional if using datamesh)
        chunking: Dictionary specifying chunk sizes for dimensions
        compression: Compression specification
        packing: Whether to enable data packing
        packing_bits: Number of bits for packing
        packing_manual_ranges: Manual min/max ranges for variables
        packing_auto_buffer_factor: Buffer factor for automatically calculated ranges
        packing_check_range_exceeded: Whether to check if data exceeds specified ranges
        packing_range_exceeded_action: Action when data exceeds range ("warn", "error", "ignore")
        variables: List of variables to include
        drop_variables: List of variables to exclude
        attrs: Additional global attributes
        time_dim: Name of the time dimension
        retries_on_missing: Number of retries if missing values are encountered
        missing_check_vars: Data variables to check for missing values
        datamesh_datasource: Datamesh datasource configuration
        datamesh_token: Datamesh token for authentication
        datamesh_service: Datamesh service URL
    """
    # Create config from parameters
    config_dict = {}
    if chunking:
        config_dict["chunking"] = chunking
    if compression:
        config_dict["compression"] = {"method": compression}
    if packing or packing_bits or packing_manual_ranges:
        config_dict["packing"] = {
            "enabled": packing,
            "bits": packing_bits,
            "manual_ranges": packing_manual_ranges,
            "auto_buffer_factor": packing_auto_buffer_factor,
            "check_range_exceeded": packing_check_range_exceeded,
            "range_exceeded_action": packing_range_exceeded_action,
        }
    if time_dim:
        config_dict["time"] = {"dim": time_dim}
    if retries_on_missing or missing_check_vars:
        config_dict["missing_data"] = {
            "retries_on_missing": retries_on_missing,
            "missing_check_vars": missing_check_vars,
        }
    if datamesh_datasource:
        config_dict["datamesh"] = {
            "datasource": datamesh_datasource,
            "token": datamesh_token,
            "service": datamesh_service,
        }

    config = ZarrConverterConfig(**config_dict)
    converter = ZarrConverter(config=config)
    converter.convert(input_path, output_path, variables, drop_variables, attrs)


def append_to_zarr(
    input_path: Union[str, Path],
    zarr_path: Union[str, Path],
    chunking: Optional[Dict[str, int]] = None,
    variables: Optional[list] = None,
    drop_variables: Optional[list] = None,
    append_dim: str = "time",
    time_dim: str = "time",
    retries_on_missing: int = 0,
    missing_check_vars: Optional[Union[str, List[str]]] = "all",
    datamesh_datasource: Optional[Dict[str, Any]] = None,
    datamesh_token: Optional[str] = None,
    datamesh_service: str = "https://datamesh-v1.oceanum.io",
) -> None:
    """
    Append data to an existing Zarr store with retry logic.

    Args:
        input_path: Path to input file
        zarr_path: Path to existing Zarr store
        chunking: Dictionary specifying chunk sizes for dimensions
        variables: List of variables to include
        drop_variables: List of variables to exclude
        append_dim: Dimension to append along
        time_dim: Name of the time dimension
        retries_on_missing: Number of retries if missing values are encountered
        missing_check_vars: Data variables to check for missing values
        datamesh_datasource: Datamesh datasource configuration
        datamesh_token: Datamesh token for authentication
        datamesh_service: Datamesh service URL
    """
    # Create config from parameters
    config_dict = {}
    if chunking:
        config_dict["chunking"] = chunking
    if append_dim or time_dim:
        config_dict["time"] = {"append_dim": append_dim, "dim": time_dim}
    if retries_on_missing or missing_check_vars:
        config_dict["missing_data"] = {
            "retries_on_missing": retries_on_missing,
            "missing_check_vars": missing_check_vars,
        }
    if datamesh_datasource:
        config_dict["datamesh"] = {
            "datasource": datamesh_datasource,
            "token": datamesh_token,
            "service": datamesh_service,
        }

    config = ZarrConverterConfig(**config_dict)
    converter = ZarrConverter(config=config)
    converter.append(input_path, zarr_path, variables, drop_variables)
