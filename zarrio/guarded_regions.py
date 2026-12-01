"""Opt-in single-attempt publication using Oceanum's native session and Zarr APIs."""

import atexit
import re
from dataclasses import dataclass
from importlib.metadata import version
from pathlib import Path
from typing import Any, Dict, Optional, TYPE_CHECKING, Union
from urllib.parse import urlsplit

import dask
import numpy as np
import pandas as pd
import requests
import xarray as xr

from .exceptions import ConversionError

if TYPE_CHECKING:
    from .core import ZarrConverter


@dataclass(frozen=True)
class GuardedRegionReceipt:
    """Client-observed acknowledgements, not proof of durability or completeness."""

    datasource_id: str
    session_id: str
    metadata_status: int
    finalisation_status: int


class _SingleAttemptTransport:
    """Supply the native SDK's http_session interface without its retry semantics.

    Oceanum 1.1.2 retries RequestExceptions and 502s, and treats some errors as
    missing Zarr keys. Raise ConversionError before either can happen.
    """

    def __init__(self, service: str, datasource_id: str) -> None:
        self.service = service
        self.zarr_prefix = f"{service}/zarr/{datasource_id}/"
        self.metadata_url = f"{service}/datasource/{datasource_id}"
        self.http = requests.Session()
        self.http.trust_env = False
        self.http.mount("https://", requests.adapters.HTTPAdapter(max_retries=0))
        self.finalisation_status = None

    def request(self, method: str, url: str, **kwargs: Any) -> requests.Response:
        method = method.upper()
        if not url.startswith(self.service + "/"):
            raise ConversionError("Guarded request left the explicit service")
        is_zarr = url.startswith(self.zarr_prefix)
        if method == "DELETE" and (
            not url.startswith(self.service + "/session/")
            or kwargs.get("params") != {"finalise_write": True}
        ):
            raise ConversionError(
                "Guarded publication does not delete data or abandon sessions"
            )
        if method in ("GET", "HEAD") and is_zarr:
            accepted = (200, 404)
        elif method == "GET" and url in (self.service + "/session/", self.metadata_url):
            accepted = (200,)
        elif method == "POST" and is_zarr:
            accepted = (200, 201, 204)
        elif method == "PATCH" and url == self.metadata_url + "/":
            accepted = (200, 204)
        elif method == "DELETE":
            accepted = (204,)
        else:
            raise ConversionError("Unsupported guarded request")
        try:
            response = self.http.request(method, url, allow_redirects=False, **kwargs)
        except requests.RequestException as exc:
            raise ConversionError(
                f"Guarded {method} request failed; outcome unknown"
            ) from exc
        status = response.status_code
        if status not in accepted:
            raise ConversionError(f"Guarded {method} request returned HTTP {status}")
        if method == "DELETE":
            self.finalisation_status = status
        return response


class _Publication:
    def __init__(self, converter: "ZarrConverter") -> None:
        from oceanum.datamesh import Connector
        from oceanum.datamesh.session import Session
        from oceanum.datamesh.zarr import ZarrClient

        config = converter.config.datamesh
        self.datasource = config.datasource
        self.transport = _SingleAttemptTransport(config.service, self.datasource.id)
        self.zarr_transport = _SingleAttemptTransport(
            config.service, self.datasource.id
        )
        transport = self.transport

        class GuardedConnector(Connector):
            def _check_info(self) -> None:
                # The native informational probe logs and ignores failures. It
                # is not needed for publication; install the guarded transport
                # before any SDK requests instead.
                self.http_session = transport
                transport.http.headers.update(self._auth_headers)

        try:
            self.conn = GuardedConnector(
                token=config.token, service=config.service, _gateway=config.service
            )
            self.session = Session.acquire(self.conn, allow_multiwrite=False)
            # The SDK registers an automatic close at exit. On uncertainty the
            # caller must stop, not perform even a non-finalising remote close.
            atexit.unregister(self.session.close)
            if (
                not re.fullmatch(r"[a-zA-Z0-9_-]+", self.session.id)
                or self.session.allow_multiwrite
            ):
                raise ConversionError("Unexpected guarded session receipt")
            self.store = ZarrClient(
                self.conn,
                self.datasource.id,
                self.session,
                api="zarr",
                nocache=True,
                retries=1,
            )
            self.store.http_session = self.zarr_transport
            # Preserve the native client's session-scoped Zarr headers without
            # adding them to the separate connector metadata requests.
            self.zarr_transport.http.headers.update(self.store.headers)
        except BaseException:
            self.close_transport()
            raise

    def acknowledge(self, archive: xr.Dataset) -> GuardedRegionReceipt:
        ds = self.conn.get_datasource(self.datasource.id)
        if ds.id != self.datasource.id or ds.driver != "vzarr":
            raise ConversionError("Unexpected canonical datasource identity or driver")
        ds.coordinates = self.datasource.coordinates
        ds.dataschema = archive.to_dict(data=False)
        ds.tstart = ds.tend = ds.geom = None
        ds._guess_props(archive)
        time = archive[ds.coordinates["t"]].to_index()
        expected_start, expected_end = pd.Timestamp(time[0]), pd.Timestamp(time[-1])
        if (
            pd.Timestamp(ds.tstart).tz_localize(None) != expected_start
            or pd.Timestamp(ds.tend).tz_localize(None) != expected_end
        ):
            raise ConversionError("Metadata time bounds differ from the full archive")
        for field in ("name", "description", "tags", "info"):
            value = getattr(self.datasource, field)
            if value:
                setattr(ds, field, value)
        if ds.geom is None or ds.tstart is None or ds.tend is None:
            raise ConversionError("Full archive geometry/time metadata is absent")
        response = self.conn._metadata_write(ds)
        # Native _metadata_write returns the HTTP response; the transport has
        # already rejected redirects, async acceptance and ambiguous statuses.
        self.session.close(finalise_write=True)
        if self.transport.finalisation_status != 204:
            raise ConversionError("Missing finalisation acknowledgement")
        return GuardedRegionReceipt(
            ds.id,
            self.session.id,
            response.status_code,
            self.transport.finalisation_status,
        )

    def close_transport(self) -> None:
        self.transport.http.close()
        self.zarr_transport.http.close()


def _settings(
    converter: "ZarrConverter",
    cycle: Any,
    group: Optional[str],
    start: Any = None,
    end: Any = None,
    freq: Optional[str] = None,
) -> pd.DatetimeIndex:
    config = converter.config
    dm = config.datamesh
    if converter._guarded_failed:
        raise ConversionError("Guarded publication has failed; do not replay")
    for package, required in (
        ("oceanum", "1.1.2"),
        ("xarray", "2026.7.0"),
        ("zarr", "2.18.7"),
    ):
        if version(package) != required:
            raise ConversionError(f"Guarded publication requires {package}=={required}")
    if (
        not converter.use_datamesh_zarr_client
        or not dm.token
        or "service" not in dm.model_fields_set
    ):
        raise ConversionError(
            "Guarded publication requires explicit datasource and token"
        )
    service = urlsplit(dm.service)
    if (
        service.scheme != "https"
        or not service.netloc
        or service.username
        or service.path
        or service.query
        or service.fragment
    ):
        raise ConversionError(
            "Guarded publication requires an explicit HTTPS service origin"
        )
    if (
        config.rolling_archive.enabled
        or config.packing.enabled
        or config.missing_data.retries_on_missing
        or config.retries_on_missing
        or config.variables.include
        or config.variables.exclude
        or cycle is not None
        or group is not None
    ):
        raise ConversionError(
            "Guarded publication forbids retries, cleanup, repacking and groups"
        )
    if dm.datasource.driver not in ("onzarr", "vzarr"):
        raise ConversionError("Guarded publication requires an onzarr/vzarr datasource")
    coordinates = dm.datasource.coordinates
    if set(coordinates) != {"t", "x", "y"} or coordinates["t"] != config.time.dim:
        raise ConversionError(
            "Guarded publication requires explicit time and geometry coordinates"
        )
    start = config.time.global_start if start is None else start
    end = config.time.global_end if end is None else end
    freq = config.time.freq if freq is None else freq
    if start is None or end is None or not freq:
        raise ConversionError(
            "Guarded publication requires explicit full archive time bounds and frequency"
        )
    first, last = (pd.Timestamp(v) for v in (start, end))
    first, last = (
        v.tz_convert("UTC").tz_localize(None) if v.tzinfo else v for v in (first, last)
    )
    times = pd.date_range(first, last, freq=freq)
    if (
        len(times) == 0
        or times[0] != first
        or times[-1] != last
        or not times.is_monotonic_increasing
        or not times.is_unique
    ):
        raise ConversionError("Invalid full archive time range")
    return times


def _check_axis(ds: xr.Dataset, dim: str, times: pd.DatetimeIndex) -> None:
    if (
        dim not in ds.coords
        or ds[dim].dims != (dim,)
        or not np.array_equal(ds[dim].values, times.values)
    ):
        raise ConversionError(
            "Dataset time axis does not match the exact owned timestamps"
        )


def create_guarded_template(
    converter: "ZarrConverter",
    template: xr.Dataset,
    start: Any,
    end: Any,
    freq: Optional[str],
    compute: bool,
    cycle: Any,
    group: Optional[str],
    intelligent_chunking: bool,
) -> GuardedRegionReceipt:
    publication = None
    try:
        times = _settings(converter, cycle, group, start, end, freq)
        if compute or intelligent_chunking:
            raise ConversionError(
                "Guarded template requires metadata-only initialization and explicit chunking"
            )
        dim = converter.config.time.dim
        _check_axis(template, dim, times[: template.sizes[dim]])
        if (
            not template.sizes[dim]
            or not template.data_vars
            or any(dim not in template[name].dims for name in template.data_vars)
        ):
            raise ConversionError(
                "Guarded template requires nonempty time-dependent data variables"
            )
        if any(dim in template[name].dims for name in template.coords if name != dim):
            raise ConversionError(
                "Guarded template requires static spatial coordinates"
            )
        for key in ("x", "y"):
            name = converter.config.datamesh.datasource.coordinates[key]
            if (
                name not in template.coords
                or not np.isfinite(template[name].values).all()
            ):
                raise ConversionError(
                    "Guarded template requires finite spatial coordinates"
                )
        archive = converter._create_hindcast_template(
            template, times[0], times[-1], times.freq
        )
        # Each owned time sample has its own data chunk; adjacent regions never
        # need to rewrite one another's data chunks.
        archive = archive.chunk({dim: 1})
        for name in archive.coords:
            archive[name].load()
        encoding = converter._setup_template_encoding(archive)
        with dask.config.set(scheduler="synchronous"):
            publication = _Publication(converter)
            if any(iter(publication.store)):
                raise ConversionError(
                    "Guarded archive is not empty; do not reinitialize"
                )
            archive.to_zarr(
                publication.store,
                mode="w-",
                encoding=encoding,
                compute=False,
                consolidated=True,
            )
            with xr.open_zarr(publication.store, consolidated=True) as written:
                _check_axis(written, dim, times)
                _check_region(
                    template, written.isel({dim: slice(0, template.sizes[dim])}), dim
                )
                return publication.acknowledge(written)
    except BaseException:
        converter._guarded_failed = True
        raise
    finally:
        if publication is not None:
            publication.close_transport()


def _check_region(source: xr.Dataset, archive: xr.Dataset, dim: str) -> None:
    if set(source.variables) != set(archive.variables) or set(source.data_vars) != set(
        archive.data_vars
    ):
        raise ConversionError("Owned region schema differs from archive")
    for name in source.variables:
        src, dst = source[name], archive[name]
        if src.dims != dst.dims or src.shape != dst.shape or src.attrs != dst.attrs:
            raise ConversionError(f"Owned region schema differs for {name}")
        if dim not in src.dims:
            xr.testing.assert_identical(src.variable, dst.variable)
        if name == dim:
            continue
        for key in ("dtype", "_FillValue", "scale_factor", "add_offset"):
            # NaN fill values represent the same packing; compare other values exactly.
            a, b = src.encoding.get(key), dst.encoding.get(key)
            if key == "dtype":
                a, b = src.encoding.get(key, src.dtype), dst.encoding.get(
                    key, dst.dtype
                )
                if np.dtype(a) != np.dtype(b):
                    raise ConversionError(f"Owned region dtype differs for {name}")
                continue
            if a is None or b is None:
                if a is not b:
                    raise ConversionError(
                        f"Owned region packing differs for {name}: {key}"
                    )
            elif not np.array_equal(a, b, equal_nan=True):
                raise ConversionError(f"Owned region packing differs for {name}: {key}")


def write_guarded_region(
    converter: "ZarrConverter",
    input_path: Union[str, Path],
    region: Optional[Dict[str, slice]],
    variables: Optional[list],
    drop_variables: Optional[list],
    cycle: Any,
    group: Optional[str],
) -> GuardedRegionReceipt:
    publication = None
    try:
        times = _settings(converter, cycle, group)
        dim = converter.config.time.dim
        if not region or set(region) != {dim}:
            raise ConversionError(
                "Guarded region requires an explicit owned time slice"
            )
        owned = region[dim]
        if (
            not isinstance(owned, slice)
            or not isinstance(owned.start, int)
            or not isinstance(owned.stop, int)
            or owned.step not in (None, 1)
            or not 0 <= owned.start < owned.stop <= len(times)
        ):
            raise ConversionError("Invalid owned region slice")
        if (
            variables
            or drop_variables
            or converter.config.variables.include
            or converter.config.variables.exclude
            or converter._is_remote_url(str(input_path))
            or Path(input_path).suffix not in (".nc", ".nc4")
        ):
            raise ConversionError(
                "Guarded publication requires the complete local source schema"
            )
        with dask.config.set(scheduler="synchronous"), converter._open_dataset(
            input_path
        ) as source:
            _check_axis(source, dim, times[owned])
            publication = _Publication(converter)
            with xr.open_zarr(publication.store, consolidated=True) as archive:
                _check_axis(archive, dim, times)
                _check_region(source, archive.isel(region), dim)
                for name in archive.data_vars:
                    if (
                        dim in archive[name].dims
                        and archive[name].encoding["chunks"][
                            archive[name].dims.index(dim)
                        ]
                        != 1
                    ):
                        raise ConversionError(
                            "Guarded archive requires one-sample time chunks"
                        )
            # Do not rewrite static coordinates or the preallocated time axis.
            payload = source.drop_vars(
                [n for n in source.variables if n == dim or dim not in source[n].dims]
            )
            payload.to_zarr(
                publication.store,
                mode="r+",
                region=region,
                consolidated=False,
                safe_chunks=True,
            )
            with xr.open_zarr(publication.store, consolidated=True) as archive:
                _check_axis(archive, dim, times)
                # Zarr serializes float32 CF scale/offset as JSON numbers; its
                # decoder may use float64. Require exact encoded values and
                # decoded masks rather than a lossy tolerance on decoded data.
                with xr.open_zarr(
                    publication.store, consolidated=True, decode_cf=False
                ) as raw_archive:
                    with xr.open_dataset(input_path, decode_cf=False) as raw_source:
                        for name in source.variables:
                            if name == dim:
                                continue
                            np.testing.assert_array_equal(
                                raw_source[name].values,
                                raw_archive.isel(region)[name].values,
                            )
                            np.testing.assert_array_equal(
                                source[name].isnull().values,
                                archive.isel(region)[name].isnull().values,
                            )
                return publication.acknowledge(archive)
    except BaseException:
        converter._guarded_failed = True
        raise
    finally:
        if publication is not None:
            publication.close_transport()
