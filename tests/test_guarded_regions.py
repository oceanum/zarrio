"""Exercise the real Oceanum SDK against a recording HTTP transport, never a server."""

import json
import os
from urllib.parse import urlsplit

import numpy as np
import pandas as pd
import pytest
import requests
import xarray as xr

from zarrio import ZarrConverter
from zarrio.exceptions import ConversionError
from zarrio.models import ZarrConverterConfig

pytest.importorskip("oceanum.datamesh")

SERVICE = "https://guarded.invalid"
ID = "guarded-fixture"
TIMES = pd.date_range("2023-01-01T06:00:00", periods=13, freq="1h")
PREFIX = f"/zarr/{ID}/"


class TransportFixture:
    def __init__(self):
        self.keys = {}
        self.requests = []
        self.metadata = []
        self.session_ids = []
        self.finalised = []
        self.failure = None

    def send(self, adapter, request, **kwargs):
        parsed = urlsplit(request.url)
        assert f"{parsed.scheme}://{parsed.netloc}" == SERVICE
        assert adapter.max_retries.total == 0
        assert request.headers["X-DATAMESH-TOKEN"] == "fixture-token"
        method, path = request.method, parsed.path
        self.requests.append((method, path, parsed.query))
        response = requests.Response()
        response.request = request
        response.url = request.url
        response._content = b""
        response.status_code = 200
        if self.failure:
            status = self.failure(method, path)
            if status == "timeout":
                raise requests.ReadTimeout("injected lost acknowledgement")
            if status:
                response.status_code = status
                if status in (301, 302, 307, 308):
                    response.headers["Location"] = SERVICE + "/unexpected-redirect"
                return response
        if path == "/session/":
            assert method == "GET" and "allow_multiwrite=False" in parsed.query
            sid = f"fixture-session-{len(self.session_ids) + 1}"
            self.session_ids.append(sid)
            response._content = json.dumps(
                {
                    "id": sid,
                    "user": "fixture",
                    "creation_time": "2023-01-01T00:00:00Z",
                    "end_time": "2023-01-01T01:00:00Z",
                    "write": False,
                    "allow_multiwrite": False,
                }
            ).encode()
        elif path.startswith("/session/"):
            assert method == "DELETE" and parsed.query == "finalise_write=True"
            sid = path.split("/")[-1]
            assert request.headers["X-DATAMESH-SESSIONID"] == sid
            self.finalised.append(sid)
            response.status_code = 204
        elif path.startswith(PREFIX):
            assert request.headers["X-DATAMESH-SESSIONID"] == self.session_ids[-1]
            key = path[len(PREFIX) :]
            if method == "GET" and not key:
                response._content = "".join(
                    f'<a href="{k}">{k}</a>' for k in self.keys
                ).encode()
            elif method in ("GET", "HEAD"):
                response.status_code = 200 if key in self.keys else 404
                response._content = self.keys.get(key, b"")
            elif method == "POST":
                self.keys[key] = bytes(request.body)
                response.status_code = 200
            else:
                pytest.fail(f"Unexpected Zarr mutation: {method} {path}")
        elif path == f"/datasource/{ID}" and method == "GET":
            response._content = json.dumps(
                {"geometry": None, "properties": {"name": "fixture", "driver": "vzarr"}}
            ).encode()
        elif path == f"/datasource/{ID}/" and method == "PATCH":
            self.metadata.append(json.loads(request.body))
            response.status_code = 200
        else:
            pytest.fail(f"Unexpected request: {method} {path}")
        return response


@pytest.fixture
def transport(monkeypatch):
    fixture = TransportFixture()
    monkeypatch.setattr(
        requests.adapters.HTTPAdapter,
        "send",
        lambda adapter, request, **kw: fixture.send(adapter, request, **kw),
    )
    return fixture


def converter(**overrides):
    config = {
        "datamesh": {
            "service": SERVICE,
            "token": "fixture-token",
            "guarded_region_writes": True,
            "datasource": {
                "id": ID,
                "name": "fixture",
                "driver": "onzarr",
                "coordinates": {"t": "time", "x": "longitude", "y": "latitude"},
            },
        },
        "time": {
            "global_start": "2023-01-01T06:00:00Z",
            "global_end": "2023-01-01T18:00:00Z",
            "freq": "1h",
        },
    }
    config.update(overrides)
    return ZarrConverter(config=ZarrConverterConfig(**config))


@pytest.fixture(params=["synthetic", "retained"])
def regions(tmp_path, request):
    if request.param == "retained":
        path = os.getenv("ZARRIO_RETAINED_GRID")
        if not path:
            pytest.skip(
                "Set ZARRIO_RETAINED_GRID to the independently retained source artifact"
            )
        raw = xr.open_dataset(path, decode_cf=False).load()
    else:
        # Exact retained shape, variable roles, CF packing and unlabeled spatial dimensions;
        # values are synthetic, not retained or scientifically meaningful model output.
        latitude, longitude = np.meshgrid(
            np.linspace(-35, -23, 13, dtype="f4"),
            np.linspace(110, 117, 8, dtype="f4"),
            indexing="ij",
        )
        coords = {
            "time": ("time", TIMES, {"standard_name": "time", "long_name": "time"}),
            "latitude": (("yc", "xc"), latitude, {"units": "degrees_north"}),
            "longitude": (("yc", "xc"), longitude, {"units": "degrees_east"}),
        }
        ds = xr.Dataset(coords=coords)
        attrs = {
            "depth": ("m", None, None),
            "xwnd": ("m s-1", 0.003051851, 0),
            "ywnd": ("m s-1", 0.003051851, 0),
            "hs": ("m", 0.00076296274, 25),
            "tps": ("s", 0.00076296274, 25),
            "theta0": ("degrees", 0.0054933317, 180),
        }
        for i, (name, (units, scale, offset)) in enumerate(attrs.items()):
            values = (np.arange(13 * 13 * 8).reshape(13, 13, 8) % 60 + i).astype("f4")
            values[:, 0, 0] = np.nan
            values[:, 0, i + 1] = np.nan
            if scale is not None:
                # Start from exact packed values, with a differing mask by variable.
                values = values * np.float32(scale) + np.float32(offset)
            ds[name] = (("time", "yc", "xc"), values, {"units": units})
            if scale is not None:
                ds[name].encoding.update(
                    dtype="int16",
                    _FillValue=np.int16(-32768),
                    scale_factor=np.float32(scale),
                    add_offset=np.float32(offset),
                )
        path = tmp_path / "synthetic.nc"
        ds.to_netcdf(path)
        raw = xr.open_dataset(path, decode_cf=False).load()
    paths = []
    for i, owned in enumerate((slice(0, 6), slice(6, 13))):
        path = tmp_path / f"region-{i}.nc"
        raw.isel(time=owned).to_netcdf(path)
        paths.append(path)
    yield raw, paths
    raw.close()


def check_fidelity(raw, store, stop):
    with xr.open_zarr(store, decode_cf=False, consolidated=True) as result:
        for name in raw.variables:
            dims = raw[name].dims
            expected = (
                raw[name].isel(time=slice(0, stop)) if "time" in dims else raw[name]
            )
            actual = (
                result[name].isel(time=slice(0, stop))
                if "time" in dims
                else result[name]
            )
            if name == "time":
                continue  # Check decoded, not encoded, timestamp identity below.
            assert actual.dtype == expected.dtype
            np.testing.assert_array_equal(actual.values, expected.values)
            for key in ("scale_factor", "add_offset", "_FillValue", "units"):
                if key in expected.attrs:
                    np.testing.assert_equal(actual.attrs[key], expected.attrs[key])
    with xr.open_zarr(store, consolidated=True) as result:
        np.testing.assert_array_equal(result.time.values, TIMES.values)
        expected = xr.decode_cf(raw).isel(time=slice(0, stop))
        for name in expected.data_vars:
            values = result[name].isel(time=slice(0, stop)).values
            np.testing.assert_array_equal(
                np.isnan(values), expected[name].isnull().values
            )
            # NetCDF decodes float32 scale/offset at float32, Zarr JSON at
            # float64. Verify exact canonical decoding of the same raw values.
            encoded = raw[name].isel(time=slice(0, stop))
            if "scale_factor" in encoded.attrs:
                canonical = encoded.values.astype("f8") * float(
                    encoded.attrs["scale_factor"]
                ) + float(encoded.attrs["add_offset"])
                canonical[expected[name].isnull().values] = np.nan
                np.testing.assert_array_equal(values, canonical)
            else:
                np.testing.assert_array_equal(values, expected[name].values)


def test_guarded_serial_regions_have_full_archive_metadata_and_packing(
    transport, regions
):
    from shapely.geometry import box, shape

    raw, paths = regions
    decoded = xr.decode_cf(raw)
    expected_geometry = box(
        float(decoded.longitude.min()),
        float(decoded.latitude.min()),
        float(decoded.longitude.max()),
        float(decoded.latitude.max()),
    )
    # Compare the complete wire schema to the full source, not to a written region.
    expected_schema = json.loads(json.dumps(decoded.to_dict(data=False)))
    for name in decoded.data_vars:
        if "scale_factor" in raw[name].attrs:
            # Zarr's JSON scale/offset decode at float64 rather than NetCDF float32.
            expected_schema["data_vars"][name]["dtype"] = "float64"
    with xr.open_dataset(paths[0]) as first:
        receipt = converter().create_template(first, None)
    assert receipt.session_id == "fixture-session-1"
    assert receipt.metadata_status == 200 and receipt.finalisation_status == 204
    template_keys = set(transport.keys)
    assert not any(
        key.split("/")[-1][0].isdigit()
        for key in template_keys
        if key.split("/")[0] in raw.data_vars
        and key.split("/")[0] not in ("longitude", "latitude")
    )
    for path, owned in zip(paths, (slice(0, 6), slice(6, 13))):
        previous = transport.keys.copy()
        request_count = len(transport.requests)
        # Separate converter instance as in separately owned native tasks.
        receipt = converter().write_region(path, None, region={"time": owned})
        assert receipt.finalisation_status == 204
        check_fidelity(raw, transport.keys, owned.stop)
        assert all(transport.keys[key] == value for key, value in previous.items())
        posts = [
            r[1][len(PREFIX) :]
            for r in transport.requests[request_count:]
            if r[0] == "POST"
        ]
        assert posts and all(
            owned.start <= int(key.split("/")[-1].split(".")[0]) < owned.stop
            for key in posts
        )
    assert (
        transport.finalised
        == transport.session_ids
        == ["fixture-session-1", "fixture-session-2", "fixture-session-3"]
    )
    assert len(transport.metadata) == 3
    for meta in transport.metadata:
        assert meta["schema"]["dims"] == {"time": 13, "yc": 13, "xc": 8}
        assert pd.Timestamp(meta["tstart"]).tz_localize(None) == TIMES[0]
        assert pd.Timestamp(meta["tend"]).tz_localize(None) == TIMES[-1]
        assert meta["coordinates"] == {"t": "time", "x": "longitude", "y": "latitude"}
        geometry = shape(json.loads(meta["geom"]))
        assert geometry.geom_type == "Polygon" and geometry.is_valid
        assert geometry.equals(expected_geometry)
        assert meta["schema"] == expected_schema
    # No second initialization or deletion, including from a different instance.
    mutations = len([r for r in transport.requests if r[0] == "POST"])
    with xr.open_dataset(paths[0]) as first, pytest.raises(Exception):
        converter().create_template(first, None)
    assert len([r for r in transport.requests if r[0] == "POST"]) == mutations
    assert len(transport.finalised) == 3


def test_local_packed_regions_keep_earlier_values(tmp_path, regions):
    raw, paths = regions
    archive = tmp_path / "archive.zarr"
    local = ZarrConverter()
    with xr.open_dataset(paths[0]) as first:
        local.create_template(first, archive, TIMES[0], TIMES[-1], "1h")
    for path, stop in zip(paths, (6, 13)):
        local.write_region(path, archive)
        check_fidelity(raw, archive, stop)


@pytest.mark.parametrize(
    "phase,status",
    [
        ("acquire", 502),
        ("acquire", "timeout"),
        ("write", 307),
        ("write", 502),
        ("write", "timeout"),
        ("metadata-read", 403),
        ("metadata-write", 202),
        ("metadata-write", 308),
        ("metadata-write", "timeout"),
        ("finalise", 500),
        ("finalise", "timeout"),
    ],
)
def test_guarded_failure_never_retries_or_finalises_after_uncertainty(
    transport, phase, status, tmp_path, monkeypatch
):
    import atexit
    from oceanum.datamesh.session import Session

    callbacks = []
    real_register, real_unregister = atexit.register, atexit.unregister

    def register(callback, *args, **kwargs):
        if isinstance(getattr(callback, "__self__", None), Session):
            callbacks.append(callback)
            return callback
        return real_register(callback, *args, **kwargs)

    def unregister(callback):
        if callback in callbacks:
            callbacks.remove(callback)
        else:
            real_unregister(callback)

    monkeypatch.setattr(atexit, "register", register)
    monkeypatch.setattr(atexit, "unregister", unregister)
    monkeypatch.setenv("DATAMESH_GATEWAY", "https://unexpected.invalid")
    data = xr.Dataset(
        {"hs": (("time", "yc", "xc"), np.ones((6, 2, 2), dtype="f4"))},
        coords={
            "time": TIMES[:6],
            "latitude": (("yc", "xc"), [[-35.0, -35.0], [-34.0, -34.0]]),
            "longitude": (("yc", "xc"), [[110.0, 111.0], [110.0, 111.0]]),
        },
    )
    path = tmp_path / "source.nc"
    data.to_netcdf(path)
    data = xr.open_dataset(path).load()
    matches = []

    def fail(method, path):
        match = {
            "acquire": method == "GET" and path == "/session/",
            "write": method == "POST" and path.startswith(PREFIX),
            "metadata-read": method == "GET" and path.startswith("/datasource/"),
            "metadata-write": method == "PATCH",
            "finalise": method == "DELETE",
        }[phase]
        if match:
            matches.append((method, path))
            return status

    transport.failure = fail
    guarded = converter()
    with pytest.raises(Exception):
        guarded.create_template(data, None)
    assert len(matches) == 1
    assert not transport.finalised
    assert not callbacks
    assert len([r for r in transport.requests if r[0] == "DELETE"]) == (
        1 if phase == "finalise" else 0
    )
    assert transport.requests[-1][:2] == matches[0]
    count = len(transport.requests)
    with pytest.raises(ConversionError, match="do not replay"):
        guarded.create_template(data, None)
    assert len(transport.requests) == count


@pytest.mark.parametrize(
    "phase,status",
    [
        ("read", 403),
        ("write", 502),
        ("metadata", 400),
        ("metadata", "timeout"),
        ("finalise", 307),
    ],
)
def test_guarded_region_failure_stops_without_replaying_earlier_region(
    transport, regions, phase, status
):
    raw, paths = regions
    with xr.open_dataset(paths[0]) as first:
        converter().create_template(first, None)
    converter().write_region(paths[0], None, region={"time": slice(0, 6)})
    earlier = transport.keys.copy()
    matches = []

    def fail(method, path):
        match = {
            "read": method == "GET" and path.startswith(PREFIX),
            "write": method == "POST",
            "metadata": method == "PATCH",
            "finalise": method == "DELETE",
        }[phase]
        if match:
            matches.append((method, path))
            return status

    transport.failure = fail
    with pytest.raises(ConversionError):
        converter().write_region(paths[1], None, region={"time": slice(6, 13)})
    assert len(matches) == 1
    assert transport.requests[-1][:2] == matches[0]
    assert transport.finalised == ["fixture-session-1", "fixture-session-2"]
    assert all(transport.keys[key] == value for key, value in earlier.items())
    check_fidelity(raw, transport.keys, 6)


@pytest.mark.parametrize(
    "problem", ["time", "duplicate", "geometry", "schema", "packing"]
)
def test_guarded_region_rejects_wrong_owned_source_without_writing(
    transport, regions, tmp_path, problem
):
    _, paths = regions
    with xr.open_dataset(paths[0]) as first:
        converter().create_template(first, None)
    with xr.open_dataset(paths[1], decode_cf=False) as source:
        wrong = source.load()
    if problem == "time":
        wrong["time"] = wrong.time + 1
    elif problem == "duplicate":
        times = wrong.time.values.copy()
        times[1] = times[0]
        wrong = wrong.assign_coords(time=("time", times, wrong.time.attrs))
    elif problem == "geometry":
        wrong["latitude"] = wrong.latitude + 0.1
    elif problem == "schema":
        wrong = wrong.drop_vars("hs")
    elif problem == "packing":
        wrong.hs.attrs["scale_factor"] *= 2
    path = tmp_path / "wrong.nc"
    wrong.to_netcdf(path)
    keys = transport.keys.copy()
    with pytest.raises((ConversionError, AssertionError)):
        converter().write_region(path, None, region={"time": slice(6, 13)})
    assert transport.keys == keys
    assert transport.finalised == ["fixture-session-1"]


def test_guarded_invalid_settings_do_not_open_a_session(transport):
    guarded = converter(missing_data={"retries_on_missing": 1})
    with pytest.raises(ConversionError, match="forbids retries"):
        guarded.write_region("missing.nc", None, region={"time": slice(0, 6)})
    assert not transport.requests


def test_guarded_metadata_failure_exits_cli_nonzero(
    transport, regions, tmp_path, monkeypatch
):
    from zarrio.cli import main

    _, paths = regions
    guarded = converter()
    with xr.open_dataset(paths[0]) as first:
        guarded.create_template(first, None)
    transport.failure = lambda method, path: 400 if method == "PATCH" else None
    config = tmp_path / "fixture-config.json"
    config.write_text(guarded.config.model_dump_json(by_alias=True))
    monkeypatch.setattr(
        "sys.argv",
        [
            "zarrio",
            "write-region",
            str(paths[0]),
            "unused",
            "--region",
            "time=0:6",
            "--config",
            str(config),
        ],
    )
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 1
    assert transport.requests[-1][:2] == ("PATCH", f"/datasource/{ID}/")
    assert transport.finalised == ["fixture-session-1"]


def test_guarded_rejects_unsupported_store_stack_before_session(transport, monkeypatch):
    from importlib.metadata import version

    monkeypatch.setattr(
        "zarrio.guarded_regions.version",
        lambda name: "2026.9.0" if name == "xarray" else version(name),
    )
    with pytest.raises(ConversionError, match="requires xarray==2026.7.0"):
        converter().write_region("missing.nc", None, region={"time": slice(0, 6)})
    assert not transport.requests
