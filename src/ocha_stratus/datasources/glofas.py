"""
Read the team's mirror of the GloFAS river discharge reanalysis.

The mirror holds the whole GloFAS grid (every land cell, daily) in the
``global`` container, so a point's history is one small read instead of an
EWDS request. Layout, per GloFAS version::

    glofas/<version>/reanalysis/cells.parquet   one row per land cell
    glofas/<version>/reanalysis/q.zarr          q (cell, time), m3/s
    glofas/<version>/reanalysis/q.zarr/_loaded  one JSON record per loaded year

Typical use::

    import ocha_stratus as stratus

    # The cells around a gauge, each with its upstream area. The cell under
    # the coordinates is often a small tributary next to the river, so
    # look, and pick the cell whose upstream area matches the gauge's
    # catchment (here the Koshi at Chatara, about 54,000 km2).
    near = stratus.glofas.find_cells(lat=26.85, lon=87.15, search_cells=1)
    print(near[["cell", "uparea_km2", "distance_km"]])
    df = stratus.glofas.load_reanalysis(3937844, start="2000-01-01")

Reading the discharge needs ``zarr`` and ``adlfs``, which are not installed
by default: ``pip install "ocha-stratus[zarr]"`` (Python 3.11 or later).
"""

import io
import json
import logging
import math
import operator
import os
import re
import warnings
from concurrent.futures import ThreadPoolExecutor
from typing import Iterable, Literal

import duckdb
import numpy as np
import pandas as pd

from ..azure_blob import get_container_client

logger = logging.getLogger(__name__)

CONTAINER = "global"
VERSIONS = ("v4", "v5")
ACCOUNTS = {"dev": "imb0chd0dev", "prod": "imb0chd0prod"}
SAS_ENV = {"dev": "DSCI_AZ_BLOB_DEV_SAS", "prod": "DSCI_AZ_BLOB_PROD_SAS"}

# The GloFAS grid, the same in v4 and v5: 0.05 degree cells, centre of the
# north-west cell.
RESOLUTION = 0.05
LAT0 = 89.975
LON0 = -179.975
EPOCH = pd.Timestamp("1979-01-01")
KM_PER_DEGREE = 111.195
# A point this close to a cell edge, in cells, is treated as on the edge.
# It is far above the float error of the index arithmetic (about 1e-11
# cells) and far below the precision of any real coordinate (5e-8 degrees).
EDGE_TOLERANCE = 1e-6
# Default ceiling on what load_reanalysis returns. A row (cell, valid_time,
# discharge) takes 20 bytes, so this is about 2 GB as a DataFrame.
MAX_ROWS = 100_000_000
BYTES_PER_ROW = 20


def _prefix(version: str) -> str:
    if version not in VERSIONS:
        raise ValueError(
            f"GloFAS version {version!r} is not mirrored; "
            f"available: {', '.join(VERSIONS)}"
        )
    return f"glofas/{version}/reanalysis"


def _sas(stage: str) -> str:
    if stage not in SAS_ENV:
        raise ValueError(f"Invalid stage: {stage}")
    sas = os.getenv(SAS_ENV[stage])
    if not sas:
        raise OSError(f"{SAS_ENV[stage]} is not set")
    return sas


def _touching(position: float) -> list[int]:
    """
    Grid indices of the cells a position touches, in cells from the first
    cell centre: one index, or two when the position is on the edge between
    two cells.
    """
    low = math.floor(position + 0.5 - EDGE_TOLERANCE)
    high = math.floor(position + 0.5 + EDGE_TOLERANCE)
    return list(range(low, high + 1))


def _cells_source(version: str, stage: str) -> str:
    """URL of the cell index, readable by duckdb with range requests."""
    prefix = _prefix(version)
    _sas(stage)
    blob = get_container_client(
        container_name=CONTAINER, stage=stage
    ).get_blob_client(f"{prefix}/cells.parquet")
    # Checked here so that a missing mirror is reported as such, not as a
    # duckdb IO error.
    if not blob.exists():
        raise FileNotFoundError(
            f"There is no GloFAS {version} reanalysis mirror on {stage} "
            f"({CONTAINER}/{prefix}/cells.parquet not found)"
        )
    return blob.url


def _query_cells(source: str, query: str, params: list) -> pd.DataFrame:
    """
    Run a query on the cell index, keeping the SAS token out of any error.

    duckdb puts the file URL, query string included, in its IO errors (a
    dropped connection, a timeout), and error messages get pasted around.
    """
    failure = None
    try:
        return duckdb.connect().execute(query, params).df()
    except duckdb.Error as e:
        base, _, token = source.partition("?")
        # The query string wherever the URL appears, whole or cut short...
        message = re.sub(re.escape(base) + r"\?[^\s'\"]*", base, str(e))
        # ... and the token itself, should it appear any other way.
        if token:
            message = message.replace(token, "<SAS removed>")
        failure = type(e)(message)
    # Raised outside the except block so that the original error, which
    # holds the token, is not chained to this one in the traceback.
    raise failure


def _open_group(version: str, stage: str):
    """Open the discharge store read-only."""
    prefix = _prefix(version)
    sas = _sas(stage)
    try:
        import adlfs  # noqa: F401
        import zarr
        from zarr.storage import FsspecStore
    except ImportError as e:
        raise ImportError(
            "Reading the GloFAS mirror needs zarr>=3 and adlfs "
            "(Python 3.11 or later): pip install 'ocha-stratus[zarr]'"
        ) from e
    store = FsspecStore.from_url(
        f"abfs://{CONTAINER}/{prefix}/q.zarr",
        storage_options={
            "account_name": ACCOUNTS[stage],
            "sas_token": sas,
            # Without timeouts a dropped connection hangs the read forever.
            "connection_timeout": 60,
            "read_timeout": 300,
        },
        read_only=True,
    )
    return zarr.open_group(store, mode="r")


def _loaded_records(version: str, stage: str) -> dict:
    """The per-year load records written by the mirror pipeline."""
    prefix = _prefix(version)
    _sas(stage)
    container = get_container_client(container_name=CONTAINER, stage=stage)
    names = [
        blob.name
        for blob in container.list_blobs(
            name_starts_with=f"{prefix}/q.zarr/_loaded/"
        )
        if blob.name.endswith(".json")
    ]

    def read(name: str) -> dict:
        data = container.get_blob_client(name).download_blob().readall()
        return json.load(io.BytesIO(data))

    # One small blob per year: fetch them together, not one by one.
    with ThreadPoolExecutor(max_workers=8) as pool:
        records = list(pool.map(read, names))
    return {
        name.rsplit("/", 1)[1].removesuffix(".json"): record
        for name, record in zip(names, records)
    }


def get_reanalysis_coverage(
    version: str = "v4",
    stage: Literal["dev", "prod"] = "dev",
) -> pd.DataFrame:
    """
    Report which days of the GloFAS reanalysis are loaded in the mirror.

    The mirror is loaded one EWDS yearly file at a time. A yearly file is
    stamped from 2 January to 1 January of the next year (see
    :func:`load_reanalysis` for the time convention), so coverage is given
    in stamps, not calendar years.

    Parameters
    ----------
    version : str, optional
        GloFAS version, by default "v4"
    stage : Literal["dev", "prod"], optional
        Environment stage to load from, by default "dev"

    Returns
    -------
    pd.DataFrame
        One row per loaded yearly file: ``year``, ``first`` and ``last``
        (the first and last ``valid_time`` it covers), ``days``, and
        ``complete`` (False when the file ended early).

    Raises
    ------
    RuntimeError
        If the mirror holds no load records.
    """
    records = _loaded_records(version, stage)
    if not records:
        raise RuntimeError(
            f"No load records found for GloFAS {version} in the {stage} "
            "mirror: the store is missing or was never loaded"
        )
    rows = [
        {
            "year": int(year),
            "first": pd.Timestamp(rec["first"]),
            "last": pd.Timestamp(rec["last"]),
            "days": int(rec["days"]),
            "complete": bool(rec.get("complete", True)),
        }
        for year, rec in records.items()
    ]
    return pd.DataFrame(rows).sort_values("year").reset_index(drop=True)


def load_cells(
    bbox: tuple[float, float, float, float] | None = None,
    min_uparea_km2: float | None = None,
    version: str = "v4",
    stage: Literal["dev", "prod"] = "dev",
) -> pd.DataFrame:
    """
    Load the index of GloFAS land cells held in the mirror.

    The full index has about 6.2 million rows; pass ``bbox`` and/or
    ``min_uparea_km2`` to read only the part needed.

    Parameters
    ----------
    bbox : tuple of float, optional
        (min_lon, min_lat, max_lon, max_lat) in degrees. Cells whose centre
        falls inside are returned. Default is None (the whole globe).
    min_uparea_km2 : float, optional
        Keep only cells with at least this upstream area. Default is None.
    version : str, optional
        GloFAS version, by default "v4"
    stage : Literal["dev", "prod"], optional
        Environment stage to load from, by default "dev"

    Returns
    -------
    pd.DataFrame
        One row per cell: ``cell`` (the row number in the discharge store),
        ``row`` and ``col`` (position in the 0.05 degree grid), ``lat`` and
        ``lon`` (cell centre), ``uparea_km2`` (upstream area) and
        ``downstream_cell`` (the cell this one drains into, -1 for an
        outlet).
    """
    _prefix(version)
    source = _cells_source(version, stage)
    conditions = []
    params = []
    if bbox is not None:
        # float(): duckdb cannot bind numpy scalars as parameters.
        min_lon, min_lat, max_lon, max_lat = (float(v) for v in bbox)
        if min_lon > max_lon or min_lat > max_lat:
            raise ValueError(
                "bbox must be (min_lon, min_lat, max_lon, max_lat), "
                f"got {bbox}"
            )
        conditions.append("lon BETWEEN ? AND ? AND lat BETWEEN ? AND ?")
        params += [min_lon, max_lon, min_lat, max_lat]
    if min_uparea_km2 is not None:
        conditions.append("uparea_km2 >= ?")
        params.append(float(min_uparea_km2))
    query = (
        "SELECT cell, row, col, lat, lon, uparea_km2, downstream_cell "
        f"FROM read_parquet('{source}')"
    )
    if conditions:
        query += " WHERE " + " AND ".join(conditions)
    query += " ORDER BY cell"
    return _query_cells(source, query, params)


def find_cells(
    lat: float,
    lon: float,
    search_cells: int = 0,
    version: str = "v4",
    stage: Literal["dev", "prod"] = "dev",
) -> pd.DataFrame:
    """
    Find the GloFAS cell at a point, and optionally its neighbours.

    A gauge's coordinates often sit a few kilometres off the model river,
    where the cell belongs to a small tributary instead. The upstream area
    is returned with every cell so the match can be checked: with
    ``search_cells=1`` or ``2``, pick the neighbour whose ``uparea_km2`` is
    closest to the gauge's known catchment area.

    Cell edges fall on every multiple of 0.05 degrees, so a coordinate
    given to one decimal sits on an edge or a corner and belongs to no
    single cell. Every cell touching the point is then returned (2 on an
    edge, 4 on a corner, fewer where some are sea), with a warning when
    ``search_cells`` is 0. Neighbouring cells can differ by orders of
    magnitude in upstream area, so choose between them by ``uparea_km2``.
    A coordinate held as float32 is not exactly on the edge (87.15 becomes
    87.1500015) and gets the single cell on that side, with no warning:
    another reason to search the neighbours.

    The grid is not wrapped at the antimeridian: at longitude 180 or -180,
    and in a neighbour search from the first or last column, only the
    cells on the near side are returned.

    Parameters
    ----------
    lat, lon : float
        Point in degrees (EPSG:4326).
    search_cells : int, optional
        How many cells to look around the one containing the point: 0
        returns that cell only (or all the cells touching a point on an
        edge), 1 the surrounding 3 x 3 block, and so on. Default is 0.
    version : str, optional
        GloFAS version, by default "v4"
    stage : Literal["dev", "prod"], optional
        Environment stage to load from, by default "dev"

    Returns
    -------
    pd.DataFrame
        The columns of :func:`load_cells` plus ``distance_km`` (from the
        point to the cell centre), nearest first.

    Raises
    ------
    ValueError
        If no land cell is found: the point is in the sea or outside the
        GloFAS domain. This is never filled with a nearby cell silently;
        widen ``search_cells`` to look further.
    """
    # Plain Python numbers: duckdb cannot bind numpy scalars as parameters.
    # operator.index refuses a fractional search_cells instead of cutting it.
    lat, lon = float(lat), float(lon)
    search_cells = operator.index(search_cells)
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        raise ValueError(f"Point out of range: lat {lat}, lon {lon}")
    if search_cells < 0:
        raise ValueError("search_cells must be 0 or more")
    _prefix(version)
    source = _cells_source(version, stage)
    rows = _touching((LAT0 - lat) / RESOLUTION)
    cols = _touching((lon - LON0) / RESOLUTION)
    query = (
        "SELECT cell, row, col, lat, lon, uparea_km2, downstream_cell "
        f"FROM read_parquet('{source}') "
        "WHERE row BETWEEN ? AND ? AND col BETWEEN ? AND ?"
    )
    params = [
        rows[0] - search_cells,
        rows[-1] + search_cells,
        cols[0] - search_cells,
        cols[-1] + search_cells,
    ]
    df = _query_cells(source, query, params)
    if df.empty:
        where = (
            "at this point"
            if search_cells == 0
            else f"within {search_cells} cells of this point"
        )
        raise ValueError(
            f"No GloFAS {version} land cell {where} (lat {lat}, lon {lon}): "
            "it is in the sea or outside the model domain"
        )
    if search_cells == 0 and len(df) > 1:
        warnings.warn(
            f"lat {lat}, lon {lon} is on the edge between {len(df)} GloFAS "
            "cells, with upstream areas of "
            f"{', '.join(f'{a:,.0f}' for a in sorted(df['uparea_km2']))} "
            "km2. All are returned: choose one by uparea_km2.",
            stacklevel=2,
        )
    dlat = (df["lat"] - lat) * KM_PER_DEGREE
    dlon = (df["lon"] - lon) * KM_PER_DEGREE * math.cos(math.radians(lat))
    df["distance_km"] = np.hypot(dlat, dlon)
    return df.sort_values("distance_km").reset_index(drop=True)


def load_reanalysis(
    cells: int | Iterable[int],
    start: str | pd.Timestamp | None = None,
    end: str | pd.Timestamp | None = None,
    allow_unloaded: bool = False,
    max_rows: int = MAX_ROWS,
    version: str = "v4",
    stage: Literal["dev", "prod"] = "dev",
) -> pd.DataFrame:
    """
    Load daily river discharge from the GloFAS reanalysis mirror.

    **Time convention.** ``valid_time`` is the stamp GloFAS gives the value:
    the END of the 24-hour averaging window. The mean discharge over
    calendar day D is therefore stamped D + 1 day. Nothing is shifted here;
    subtract one day if you need to line the series up with a source that
    stamps the start of the day.

    Parameters
    ----------
    cells : int or iterable of int
        Cell numbers, from :func:`find_cells` or :func:`load_cells`.
        Duplicates are dropped and the result is ordered by cell number,
        not by the order given.
    start, end : str or pd.Timestamp, optional
        First and last ``valid_time`` to return, inclusive, without a time
        zone (``valid_time`` is in UTC). Default is the whole loaded period
        (see :func:`get_reanalysis_coverage`).
    allow_unloaded : bool, optional
        The store's time axis runs past what has been loaded. By default a
        request touching days that are not loaded raises. Set True to get
        those days back as NaN instead. Default is False.
    max_rows : int, optional
        The most rows (cells x days) a call may return. A larger request
        raises before anything is read, because the result is held in
        memory: the whole period for every cell in a 10 degree box is about
        13 GB. Default is 100 million rows, about 2 GB. Raise it only on a
        machine with the memory for it.
    version : str, optional
        GloFAS version, by default "v4"
    stage : Literal["dev", "prod"], optional
        Environment stage to load from, by default "dev"

    Returns
    -------
    pd.DataFrame
        Long format, one row per cell and day: ``cell``, ``valid_time`` and
        ``discharge`` (m3/s, mean over the 24 hours ending at
        ``valid_time``).

    Raises
    ------
    ValueError
        If a cell number is not in the store, the dates are out of order
        or carry a time zone, the request is larger than ``max_rows``, or
        it touches days that are not loaded and ``allow_unloaded`` is
        False.
    RuntimeError
        If a loaded day comes back empty for a cell, which means the store
        is damaged.
    ImportError
        If ``zarr`` and ``adlfs`` are not installed.
    """
    cell_ids = np.atleast_1d(np.asarray(cells))
    if cell_ids.size == 0:
        raise ValueError("No cells given")
    if not np.issubdtype(cell_ids.dtype, np.integer):
        raise ValueError("cells must be integer cell numbers")
    cell_ids = np.unique(cell_ids)
    for name, value in (("start", start), ("end", end)):
        if value is not None and pd.Timestamp(value).tzinfo is not None:
            raise ValueError(
                f"{name} has a time zone ({value}). valid_time is in UTC "
                "and carries no time zone: pass a date without one."
            )
    _prefix(version)

    coverage = get_reanalysis_coverage(version=version, stage=stage)
    loaded = pd.DatetimeIndex([])
    for rec in coverage.itertuples():
        loaded = loaded.union(pd.date_range(rec.first, rec.last, freq="D"))

    group = _open_group(version, stage)
    q = group["q"]
    n_cells, n_times = q.shape
    if cell_ids.min() < 0 or cell_ids.max() >= n_cells:
        raise ValueError(
            f"Cell numbers must be between 0 and {n_cells - 1}; got "
            f"{cell_ids.min()} to {cell_ids.max()}"
        )
    units = group["time"].attrs.get("units")
    if units != f"days since {EPOCH.date()}":
        raise RuntimeError(
            f"Unexpected time units in the GloFAS {version} mirror: {units!r}"
        )
    axis = EPOCH + pd.to_timedelta(np.asarray(group["time"][:]), unit="D")

    start = pd.Timestamp(start) if start is not None else loaded.min()
    end = pd.Timestamp(end) if end is not None else loaded.max()
    if start > end:
        raise ValueError(f"start {start.date()} is after end {end.date()}")
    wanted = pd.date_range(start.normalize(), end.normalize(), freq="D")

    n_rows = len(cell_ids) * len(wanted)
    if n_rows > max_rows:
        raise ValueError(
            f"This request is {len(cell_ids):,} cells x {len(wanted):,} days "
            f"= {n_rows:,} rows, about {n_rows * BYTES_PER_ROW / 1e9:,.1f} "
            f"GB in memory; the limit is {max_rows:,} rows. Ask for fewer "
            "cells (min_uparea_km2 in load_cells), a shorter period (start, "
            "end), or pass a higher max_rows if the machine has the memory."
        )

    missing = wanted.difference(loaded)
    if len(missing) and not allow_unloaded:
        raise ValueError(
            f"{len(missing)} of the {len(wanted)} days requested are not "
            f"loaded in the GloFAS {version} mirror (first missing "
            f"{missing.min().date()}, last {missing.max().date()}). Loaded: "
            f"{loaded.min().date()} to {loaded.max().date()}. Pass "
            "allow_unloaded=True to get them back as NaN."
        )
    on_axis = wanted.intersection(axis)
    if len(on_axis) != len(wanted):
        raise ValueError(
            f"Requested days fall outside the store's time axis "
            f"({axis.min().date()} to {axis.max().date()})"
        )

    i0 = int(axis.get_loc(wanted[0]))
    i1 = int(axis.get_loc(wanted[-1])) + 1
    if i1 - i0 != len(wanted):
        raise RuntimeError(
            f"The time axis of the GloFAS {version} mirror has gaps between "
            f"{wanted[0].date()} and {wanted[-1].date()}"
        )
    values = np.asarray(q.get_orthogonal_selection((cell_ids, slice(i0, i1))))

    is_loaded = np.asarray(wanted.isin(loaded))
    empty = np.isnan(values[:, is_loaded])
    if empty.any():
        bad = cell_ids[empty.any(axis=1)]
        raise RuntimeError(
            f"The GloFAS {version} mirror returned no data on loaded days "
            f"for cell(s) {bad[:5].tolist()}: the store is damaged"
        )

    return pd.DataFrame(
        {
            "cell": np.repeat(cell_ids, len(wanted)),
            "valid_time": np.tile(wanted.values, len(cell_ids)),
            "discharge": values.reshape(-1),
        }
    )
