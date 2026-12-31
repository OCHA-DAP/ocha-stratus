"""Tests for the GloFAS reanalysis mirror reader.

Nothing here touches Azure: the cell index is a local parquet file and the
discharge store is a small local Zarr built with the same layout as the
real one (sharded, shard index at the start, time as days since 1979-01-01).
"""

import numpy as np
import pandas as pd
import pytest

from ocha_stratus.datasources import glofas

# A 3 x 3 block of the real grid, with one cell missing (sea).
# Row 1263 / col 5342 is the cell centred on lat 26.825, lon 87.125.
ROWS = [1262, 1263, 1264]
COLS = [5341, 5342, 5343]
SEA = (1264, 5343)
UPAREA = {(1263, 5342): 54000.0, (1262, 5342): 53000.0}

# The store's time axis: 2 Jan 2000 to 1 Jan 2002 (two yearly files),
# of which only the first is loaded, one day short.
AXIS = pd.date_range("2000-01-02", "2002-01-01", freq="D")
LOADED_LAST = pd.Timestamp("2000-12-31")
RECORDS = {
    "2000": {
        "days": 365,
        "first": "2000-01-02",
        "last": "2000-12-31",
        "complete": False,
    }
}


def _cells() -> pd.DataFrame:
    rows = []
    for r in ROWS:
        for c in COLS:
            if (r, c) == SEA:
                continue
            rows.append(
                {
                    "cell": len(rows),
                    "row": r,
                    "col": c,
                    "lat": glofas.LAT0 - r * glofas.RESOLUTION,
                    "lon": glofas.LON0 + c * glofas.RESOLUTION,
                    "uparea_km2": UPAREA.get((r, c), 40.0),
                    "downstream_cell": -1,
                    "ldd": 5,
                }
            )
    return pd.DataFrame(rows)


@pytest.fixture
def cells(tmp_path, monkeypatch):
    """The cell index as a local parquet file."""
    df = _cells()
    path = tmp_path / "cells.parquet"
    df.to_parquet(path)
    monkeypatch.setattr(glofas, "_cells_source", lambda v, s: str(path))
    return df


@pytest.fixture
def store(tmp_path, monkeypatch, cells):
    """A local discharge store; returns the values written to it."""
    zarr = pytest.importorskip("zarr")
    n = len(cells)
    values = np.full((n, len(AXIS)), np.nan, dtype="float32")
    n_loaded = int((AXIS <= LOADED_LAST).sum())
    values[:, :n_loaded] = (
        np.arange(n)[:, None] * 1000 + np.arange(n_loaded)[None, :]
    )
    root = zarr.open_group(str(tmp_path / "q.zarr"), mode="w")
    q = root.create_array(
        "q",
        shape=values.shape,
        shards={"shape": (4, 400), "index_location": "start"},
        chunks=(2, 400),
        dtype="float32",
        fill_value=np.nan,
        dimension_names=("cell", "time"),
    )
    q[:] = values
    # Created empty then filled: create_array(data=...) needs zarr 3.1.
    time = root.create_array(
        "time",
        shape=(len(AXIS),),
        dtype="int32",
        dimension_names=("time",),
    )
    time[:] = (AXIS - glofas.EPOCH).days.values.astype("int32")
    time.attrs["units"] = "days since 1979-01-01"
    monkeypatch.setattr(
        glofas,
        "_open_group",
        lambda v, s: zarr.open_group(str(tmp_path / "q.zarr"), mode="r"),
    )
    monkeypatch.setattr(glofas, "_loaded_records", lambda v, s: RECORDS)
    return values


# ---------------------------------------------------------------- cells


def test_find_cells_returns_the_cell_containing_the_point(cells):
    """A point inside a cell (not at its centre) maps to that cell."""
    df = glofas.find_cells(lat=26.84, lon=87.11)
    assert len(df) == 1
    assert (df.loc[0, "row"], df.loc[0, "col"]) == (1263, 5342)
    assert df.loc[0, "uparea_km2"] == pytest.approx(54000.0)
    assert 0 < df.loc[0, "distance_km"] < 4


def test_find_cells_search_returns_neighbours_nearest_first(cells):
    """Neighbours come back with upstream area, so a gauge sitting off
    the river can be matched to the right cell by catchment size."""
    df = glofas.find_cells(lat=26.825, lon=87.125, search_cells=1)
    assert len(df) == 8  # the 3 x 3 block minus the sea cell
    assert df["distance_km"].is_monotonic_increasing
    assert df.loc[0, "distance_km"] == pytest.approx(0, abs=1e-6)
    assert {"cell", "uparea_km2", "downstream_cell"} <= set(df.columns)


def test_find_cells_on_a_corner_returns_every_cell_touching_it(cells):
    """Cell edges are on multiples of 0.05 degrees, so a coordinate given
    to one decimal is on a corner. Rounding used to pick one of the four
    cells by float error: the 40 km2 tributary instead of the 54,000 km2
    river. All four must come back, and the caller is warned."""
    with pytest.warns(UserWarning, match="on the edge between 4"):
        df = glofas.find_cells(lat=26.85, lon=87.15)
    assert set(zip(df["row"], df["col"])) == {
        (1262, 5342),
        (1262, 5343),
        (1263, 5342),
        (1263, 5343),
    }
    assert df["distance_km"].max() == pytest.approx(df["distance_km"].min())
    assert df["uparea_km2"].max() == pytest.approx(54000.0)


def test_find_cells_on_an_edge_returns_both_cells(cells):
    """On an edge but not a corner: the two cells sharing that edge."""
    with pytest.warns(UserWarning, match="on the edge between 2"):
        df = glofas.find_cells(lat=26.825, lon=87.15)
    assert set(zip(df["row"], df["col"])) == {(1263, 5342), (1263, 5343)}


def test_find_cells_just_off_an_edge_returns_one_cell(cells, recwarn):
    """A point clearly inside a cell, however close to the edge, is not
    a tie and does not warn."""
    df = glofas.find_cells(lat=26.84, lon=87.1500001)
    assert list(zip(df["row"], df["col"])) == [(1263, 5343)]
    assert not recwarn.list


def test_find_cells_search_around_a_corner_is_symmetric(cells):
    """The search block is built around all the cells touching the point,
    so no side is left out: here the whole fixture, minus the sea cell."""
    df = glofas.find_cells(lat=26.85, lon=87.15, search_cells=1)
    assert len(df) == 8


def test_find_cells_raises_at_sea(cells):
    """A point with no land cell is an error, never a nearby cell."""
    sea_lat = glofas.LAT0 - SEA[0] * glofas.RESOLUTION
    sea_lon = glofas.LON0 + SEA[1] * glofas.RESOLUTION
    with pytest.raises(ValueError, match="No GloFAS v4 land cell"):
        glofas.find_cells(lat=sea_lat, lon=sea_lon)
    # Widening the search is the explicit way to look further.
    assert len(glofas.find_cells(sea_lat, sea_lon, search_cells=1)) == 3


def test_load_cells_filters(cells):
    assert len(glofas.load_cells()) == len(cells)
    big = glofas.load_cells(min_uparea_km2=1000)
    assert sorted(big["uparea_km2"]) == [53000.0, 54000.0]
    box = glofas.load_cells(bbox=(87.1, 26.8, 87.15, 26.85))
    assert len(box) == 1
    with pytest.raises(ValueError, match="bbox"):
        glofas.load_cells(bbox=(88, 26, 87, 27))


def test_numpy_scalars_are_accepted(cells):
    """Arguments usually come out of a DataFrame or an array, so they are
    numpy scalars, which duckdb refuses to bind as query parameters."""
    df = glofas.find_cells(
        lat=np.float64(26.825),
        lon=np.float32(87.125),
        search_cells=np.int64(1),
    )
    assert len(df) == 8
    for threshold in (np.int64(1000), np.float32(1000), np.float64(1000)):
        assert len(glofas.load_cells(min_uparea_km2=threshold)) == 2
    box = np.array([87.1, 26.8, 87.15, 26.85], dtype="float32")
    assert len(glofas.load_cells(bbox=box)) == 1
    # A fractional search distance is a mistake, not something to round.
    with pytest.raises(TypeError):
        glofas.find_cells(lat=26.825, lon=87.125, search_cells=1.5)


def test_unknown_version_raises(cells):
    """A version with no mirror must not return another version's data."""
    with pytest.raises(ValueError, match="not mirrored"):
        glofas.find_cells(lat=26.825, lon=87.125, version="v3")
    with pytest.raises(ValueError, match="not mirrored"):
        glofas.load_cells(version="v3")
    with pytest.raises(ValueError, match="not mirrored"):
        glofas.load_reanalysis(0, version="v3")


def test_each_version_reads_its_own_store():
    """v4 and v5 are separate stores with the same layout. The version picks
    the folder, and nothing else."""
    assert glofas._prefix("v4") == "glofas/v4/reanalysis"
    assert glofas._prefix("v5") == "glofas/v5/reanalysis"


def test_missing_sas_raises(monkeypatch):
    """A missing credential is reported as such, not as a failed read."""
    monkeypatch.delenv("DSCI_AZ_BLOB_DEV_SAS")
    with pytest.raises(OSError, match="DSCI_AZ_BLOB_DEV_SAS is not set"):
        glofas.find_cells(lat=26.825, lon=87.125)


def test_missing_mirror_raises_without_leaking_the_sas(monkeypatch):
    """A stage with no mirror says so, and the message carries no URL
    (the URL holds the SAS token, and error messages get pasted around)."""
    from unittest.mock import MagicMock

    container = MagicMock()
    blob = container.get_blob_client.return_value
    blob.exists.return_value = False
    blob.url = "https://host/global/x?sig=SECRET"
    monkeypatch.setattr(glofas, "get_container_client", lambda **kw: container)
    with pytest.raises(FileNotFoundError, match="no GloFAS v4") as err:
        glofas.find_cells(lat=26.825, lon=87.125, stage="prod")
    assert "SECRET" not in str(err.value)


def test_a_failed_read_of_the_index_does_not_leak_the_sas(
    tmp_path, monkeypatch
):
    """duckdb names the file it could not read, query string and all. The
    error must still say what failed, but the token must not be in the
    message or anywhere in the traceback (no chained original error)."""
    import traceback

    import duckdb

    source = f"{tmp_path}/cells.parquet?sv=2024&sig=SECRET"
    monkeypatch.setattr(glofas, "_cells_source", lambda v, s: source)
    for call in (
        lambda: glofas.load_cells(),
        lambda: glofas.find_cells(lat=26.825, lon=87.125),
    ):
        with pytest.raises(duckdb.IOException, match="cells.parquet") as err:
            call()
        shown = "".join(traceback.format_exception(err.value))
        assert "SECRET" not in shown
        assert "sig=" not in shown


# ---------------------------------------------------------------- discharge


def test_coverage_is_reported_in_stamps(store):
    cov = glofas.get_reanalysis_coverage()
    assert cov.loc[0, "year"] == 2000
    assert cov.loc[0, "first"] == pd.Timestamp("2000-01-02")
    assert cov.loc[0, "last"] == LOADED_LAST
    assert not cov.loc[0, "complete"]


def test_load_reanalysis_default_is_the_loaded_period(store):
    """With no dates, exactly the loaded days come back, unshifted."""
    df = glofas.load_reanalysis([1, 4])
    assert list(df.columns) == ["cell", "valid_time", "discharge"]
    one = df[df["cell"] == 4]
    assert one["valid_time"].min() == pd.Timestamp("2000-01-02")
    assert one["valid_time"].max() == LOADED_LAST
    n_loaded = int((AXIS <= LOADED_LAST).sum())
    np.testing.assert_array_equal(one["discharge"].values, store[4, :n_loaded])
    assert not df["discharge"].isna().any()


def test_load_reanalysis_date_window(store):
    df = glofas.load_reanalysis(2, start="2000-03-01", end="2000-03-10")
    assert len(df) == 10
    i0 = AXIS.get_loc(pd.Timestamp("2000-03-01"))
    np.testing.assert_array_equal(
        df["discharge"].values, store[2, i0 : i0 + 10]
    )


def test_load_reanalysis_refuses_dates_with_a_time_zone(store):
    """valid_time has no time zone. A zoned date used to fail with a
    misleading "not loaded" error, or a TypeError when only one end had a
    zone; converting it silently could move the window by a day."""
    zoned = pd.Timestamp("2000-03-01", tz="Asia/Kathmandu")
    with pytest.raises(ValueError, match="start has a time zone"):
        glofas.load_reanalysis(2, start=zoned, end="2000-03-10")
    with pytest.raises(ValueError, match="end has a time zone"):
        glofas.load_reanalysis(2, start="2000-02-01", end=zoned)
    with pytest.raises(ValueError, match="start has a time zone"):
        glofas.load_reanalysis(2, start="2000-03-01T00:00:00Z")


def test_load_reanalysis_raises_on_unloaded_days(store):
    """The time axis runs past the loaded data; asking for those days
    must fail instead of quietly returning NaN."""
    with pytest.raises(ValueError, match="are not loaded"):
        glofas.load_reanalysis(0, start="2000-12-01", end="2001-01-01")
    # ... including the day before the first stamp.
    with pytest.raises(ValueError, match="are not loaded"):
        glofas.load_reanalysis(0, start="2000-01-01", end="2000-01-05")


def test_load_reanalysis_allow_unloaded_returns_nan(store):
    df = glofas.load_reanalysis(
        0, start="2000-12-30", end="2001-01-02", allow_unloaded=True
    )
    assert df["discharge"].isna().tolist() == [False, False, True, True]


def test_load_reanalysis_refuses_a_request_over_the_row_budget(store):
    """A box of cells over the whole period can be many GB and kill the
    machine; the size is checked before anything is read. Here 8 cells x
    365 days = 2,920 rows against a limit of 2,919."""
    with pytest.raises(ValueError, match=r"8 cells x 365 days = 2,920 rows"):
        glofas.load_reanalysis(range(8), max_rows=2919)
    # At the limit it goes through: the budget is deliberate, not a guess.
    assert len(glofas.load_reanalysis(range(8), max_rows=2920)) == 2920


def test_load_reanalysis_rejects_bad_cells(store):
    with pytest.raises(ValueError, match="between 0 and 7"):
        glofas.load_reanalysis(8)
    with pytest.raises(ValueError, match="integer"):
        glofas.load_reanalysis([1.5])
    with pytest.raises(ValueError, match="No cells"):
        glofas.load_reanalysis([])


def test_load_reanalysis_raises_on_a_hole_in_loaded_data(store, tmp_path):
    """NaN on a day the ledger says is loaded means a damaged store."""
    import zarr

    q = zarr.open_group(str(tmp_path / "q.zarr"), mode="r+")["q"]
    q[3, 10] = np.nan
    with pytest.raises(RuntimeError, match="damaged"):
        glofas.load_reanalysis(3)
