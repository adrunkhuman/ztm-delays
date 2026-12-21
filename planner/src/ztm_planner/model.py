"""LightGBM correction on top of the lookup: predicts the lookup's residual from richer features."""

from __future__ import annotations

from typing import TYPE_CHECKING

import lightgbm as lgb
import numpy as np

from ztm_planner.db import one
from ztm_planner.lookup import LEGACY_LEVEL_COUNT, LEVELS, TOP
from ztm_planner.settings import EARLY_STOPPING_ROUNDS, GBM_PARAMS
from ztm_planner.weather import WEATHER_FEATURES

if TYPE_CHECKING:
    import duckdb

_K = len(LEVELS)
_COMMON_FEATURES = (
    "sched_s", "dist_m", "sod_h", "dow", "daytype", "is_holiday", "is_tram", "a_request", "b_request", "pos",
    "direction_id", "line_id", "shift_seg", "shift_seghb", "recent_n_seg", "recent_n_seghb",
)  # fmt: skip
# Only rain features enter new models; temperature/freeze/wind/snow stay available in scoring for older live bundles.
TRAIN_WEATHER_FEATURES = ("precip", "precip_3h")
FEATURES = (
    *(f"p{k}" for k in range(_K + 1)), *(f"n{k}" for k in range(1, _K + 1)),
    *_COMMON_FEATURES, *TRAIN_WEATHER_FEATURES,
)  # fmt: skip
# Older 3-level bundles: 31-column layout with all weather features (same count as FEATURES, distinguished by
# meta["features"] or 3 lookup files), and 30-column pre-snow_depth layout.
LEGACY_31_FEATURES = (
    *(f"p{k}" for k in range(LEGACY_LEVEL_COUNT + 1)), *(f"n{k}" for k in range(1, LEGACY_LEVEL_COUNT + 1)),
    *_COMMON_FEATURES, *WEATHER_FEATURES,
)  # fmt: skip
LEGACY_FEATURES = tuple(f for f in LEGACY_31_FEATURES if f != "snow_depth")
SUPPORTED_FEATURES = frozenset((*FEATURES, *LEGACY_31_FEATURES))
CATEGORICAL = ("line_id",)
MONOTONE_UP = TRAIN_WEATHER_FEATURES  # rain never speeds a ride up


def base_column(features: tuple[str, ...] = FEATURES) -> str:
    """Highest lookup prediction column present in ``features`` (the residual anchor: p6 for new, p3 for legacy)."""
    levels = [int(f[1:]) for f in features if f.startswith("p") and f[1:].isdigit()]
    if not levels:
        raise ValueError(f"bundle features lack a lookup prediction column: {features}")
    return f"p{max(levels)}"


def bundle_features(
    booster: lgb.Booster, meta: dict | None = None, lookup_levels: int = _K
) -> tuple[str, ...]:
    """Feature columns a loaded booster expects, staying compatible with older promoted bundles."""
    declared = meta.get("features") if meta else None
    if declared is not None:
        cols = tuple(declared)
    elif booster.num_feature() == len(FEATURES) and lookup_levels == _K:
        cols = FEATURES
    elif booster.num_feature() == len(LEGACY_31_FEATURES) and lookup_levels == LEGACY_LEVEL_COUNT:
        cols = LEGACY_31_FEATURES
    elif booster.num_feature() == len(LEGACY_FEATURES):
        cols = LEGACY_FEATURES
    else:
        raise ValueError(f"bundle expects {booster.num_feature()} features; current schema has {len(FEATURES)}")
    if len(cols) != booster.num_feature():
        raise ValueError(f"bundle declares {len(cols)} features but model expects {booster.num_feature()}")
    unknown = [c for c in cols if c not in SUPPORTED_FEATURES]
    if unknown:
        raise ValueError(f"bundle requires unsupported features: {unknown}")
    return cols


def matrix(con: duckdb.DuckDBPyConnection, table: str, features: tuple[str, ...] = FEATURES) -> np.ndarray:
    """Feature matrix as float32, filled column by column to keep the memory peak near the result size."""
    n = one(con, f"select count(*) from {table}")[0]
    out = np.empty((n, len(features)), dtype=np.float32)
    for i, name in enumerate(features):
        column = con.execute(f"select {name}::double from {table} order by row_id").fetchnumpy()
        values = next(iter(column.values())).astype(np.float32, copy=False)
        # Plain ndarray assignment discards DuckDB's NULL mask; LightGBM needs explicit missing values.
        out[:, i] = np.ma.filled(values, np.nan)
    return out


def target(con: duckdb.DuckDBPyConnection, table: str) -> np.ndarray:
    """Residual of the top lookup level: what LightGBM learns."""
    result = con.execute(f"select (actual_s - {TOP})::double from {table} order by row_id").fetchnumpy()
    return next(iter(result.values()))


def train(
    x: np.ndarray, y: np.ndarray, threads: int, rounds: int, valid: tuple[np.ndarray, np.ndarray] | None = None
) -> lgb.Booster:
    """Train, with early stopping when a validation set is given."""
    params = {
        **GBM_PARAMS,
        "num_threads": threads,
        "monotone_constraints": [int(f in MONOTONE_UP) for f in FEATURES],
    }
    categorical = [FEATURES.index(c) for c in CATEGORICAL]
    data = lgb.Dataset(x, y, categorical_feature=categorical, free_raw_data=True)
    if valid is None:
        return lgb.train(params, data, num_boost_round=rounds)
    vdata = lgb.Dataset(valid[0], valid[1], reference=data, categorical_feature=categorical)
    return lgb.train(
        params, data, num_boost_round=rounds, valid_sets=[vdata],
        callbacks=[lgb.early_stopping(EARLY_STOPPING_ROUNDS, verbose=False)],
    )  # fmt: skip


def predict(
    booster: lgb.Booster,
    con: duckdb.DuckDBPyConnection,
    table: str,
    threads: int,
    features: tuple[str, ...] = FEATURES,
) -> np.ndarray:
    """Predicted segment seconds (top lookup level for this bundle + correction), ordered by row_id."""
    top = con.execute(f"select {base_column(features)}::double from {table} order by row_id").fetchnumpy()
    return next(iter(top.values())) + booster.predict(matrix(con, table, features), num_threads=threads)
