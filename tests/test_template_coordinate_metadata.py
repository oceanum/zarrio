import numpy as np
import pandas as pd
import xarray as xr

from zarrio import ZarrConverter


def test_create_template_and_write_regions_preserve_coordinate_metadata(tmp_path):
    times = pd.date_range("2023-01-01", periods=4, freq="h")
    lat = np.array([[52.0, 52.1], [52.2, 52.3]])
    lon = np.array([[3.0, 3.1], [3.2, 3.3]])

    def region(region_times, values):
        return xr.Dataset(
            {"hs": (("time", "y", "x"), values, {"units": "m", "long_name": "significant wave height"})},
            coords={
                "time": ("time", region_times, {"standard_name": "time", "long_name": "time", "axis": "T"}),
                "lat": (("y", "x"), lat, {"standard_name": "latitude", "units": "degrees_north", "axis": "Y"}),
                "lon": (("y", "x"), lon, {"standard_name": "longitude", "units": "degrees_east", "axis": "X"}),
            },
            attrs={"title": "metadata preservation regression"},
        )

    first = region(times[:2], np.ones((2, 2, 2), dtype=np.float32))
    second = region(times[2:], np.full((2, 2, 2), 2, dtype=np.float32))
    first_path, second_path, archive = tmp_path / "first.nc", tmp_path / "second.nc", tmp_path / "archive.zarr"
    first.to_netcdf(first_path)
    second.to_netcdf(second_path)

    converter = ZarrConverter()
    converter.create_template(
        first.isel(time=slice(0, 1)), archive,
        global_start=times[0], global_end=times[-1], freq="1h", compute=False,
    )
    converter.write_region(first_path, archive)
    converter.write_region(second_path, archive)

    with xr.open_zarr(archive) as result:
        assert result.time.attrs == {"standard_name": "time", "long_name": "time", "axis": "T"}
        assert result.lat.attrs == {"standard_name": "latitude", "units": "degrees_north", "axis": "Y"}
        assert result.lon.attrs == {"standard_name": "longitude", "units": "degrees_east", "axis": "X"}
        assert result.hs.attrs == {"units": "m", "long_name": "significant wave height"}
        assert result.attrs["title"] == "metadata preservation regression"
        np.testing.assert_array_equal(result.hs.values[:2], first.hs.values)
        np.testing.assert_array_equal(result.hs.values[2:], second.hs.values)
