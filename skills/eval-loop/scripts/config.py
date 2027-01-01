"""The numbers the table proposals start from, and which files of a package are its model. Stdlib only.

`Config` is what the simulator reads its settings from: [performance] keys by the names below, each with the
built-in value here when nobody set it."""
from __future__ import annotations

import pathlib
from typing import Any

BUILTIN: dict[tuple[str, str], Any] = {
    # A query moved only when its time changed by more than 20% AND by more than 30 ms. 20%: one unchanged package
    # replayed twice on a loaded machine measured 11 to 24% apart. 30 ms: just above the noise of one fast query.
    ("performance", "latency_band"): 0.2,
    ("performance", "min_delta_ms"): 30.0,
    # The share a table's gain must clear to earn its place (simulate.gain_band). Its own number: widening
    # latency_band for a noisy machine must not drop useful tables.
    ("performance", "min_table_gain"): 0.2,
    # The cheapest tables that meet every domain's targets (domains.py): fast first, then cheap.
    ("performance", "objective"): "targets",
    # A slow run: one a person waits for. Not tail_ms, a domain's target for its slowest 5% of runs (domains.py).
    ("performance", "slow_query_ms"): 1000.0,
    ("performance", "tail_ms"): 1000.0,
    # Daily refresh, and an hour of warehouse time a day to build in.
    ("performance", "max_staleness_hours"): 24.0,
    ("performance", "max_build_ms_per_day"): 3_600_000.0,
    # A warm read of a stored table: 33 to 78 ms measured on a hosted stored copy of 302,560 rows (costmodel.py).
    ("performance", "table_read_ms"): 40.0,
    ("performance", "serving"): "lake",
}


TABLE_STORAGE = ("warehouse", "lake", "either")


def table_storage(cfg: Any) -> str:
    """Where a stored table may live: `[performance] serving` ("lake",
    the default, "warehouse" or "either"). `table_storage` is the older key,
    read when the file sets it. The two set to different places is refused."""
    data = getattr(cfg, "data", None)
    given = data.get("performance", {}) if isinstance(data, dict) else {}
    serving = cfg.get("performance", "serving") or "lake"
    v = cfg.get("performance", "table_storage")
    if v is None:
        if serving not in TABLE_STORAGE:
            raise SystemExit(f"Invalid setting 'performance.serving': expected one of "
                             f"{', '.join(TABLE_STORAGE)}, got {serving!r}. Fix: serving = \"lake\"")
        return serving
    if v not in TABLE_STORAGE:
        raise SystemExit(f"Invalid setting 'performance.table_storage': expected one of "
                         f"{', '.join(TABLE_STORAGE)}, got {v!r}. Fix: table_storage = \"warehouse\"")
    if "serving" in given and v != serving:
        raise SystemExit(f"Invalid setting 'performance': serving is {serving!r} and table_storage "
                         f"is {v!r}. Fix: keep serving = \"{serving}\" and delete table_storage, "
                         f"its older name")
    return v


def table_storage_set(cfg: Any) -> bool:
    """Whether the settings say where a stored table may live, or
    table_storage() returns its default."""
    data = getattr(cfg, "data", None)
    given = data.get("performance", {}) if isinstance(data, dict) else {}
    return "serving" in given or "table_storage" in given


def freshness_set(cfg: Any) -> bool:
    """Whether the settings say how old stored data may be, or domains.settings fills in its default."""
    data = getattr(cfg, "data", None)
    given = data.get("performance", {}) if isinstance(data, dict) else {}
    return "freshness_hours" in given or "max_staleness_hours" in given


# Folders of a package that hold no model file, beside any whose name starts with ".".
NOT_MODEL_FOLDERS = ("node_modules", "evals", "publisher_data")


def is_model_file(root: pathlib.Path, path: str) -> bool:
    """Whether the file at `path`, under the package folder `root`, is one of the model's own: the one rule for
    it. What tests the model is not, nor is a copy of it: a file in an `evals` folder, an eval set
    (`cases.jsonl`), another package's folder (`publisher.json`: a truth package), `node_modules`,
    `publisher_data`, or a dot folder (a host's dev command keeps its server root, with a copy of every package,
    in `.<host>/`)."""
    p = pathlib.PurePath(path)
    if any(x in NOT_MODEL_FOLDERS or x.startswith(".") for x in p.parts):
        return False
    folders = [root / d for d in p.parents if d.parts]
    return not any((d / f).is_file() for d in folders for f in ("publisher.json", "cases.jsonl"))


def malloy_files(root: pathlib.Path, recursive: bool = True) -> list[pathlib.Path]:
    """The model files of a package folder (is_model_file)."""
    found = root.rglob("*.malloy") if recursive else root.glob("*.malloy")
    return sorted(f for f in found if is_model_file(root, f.relative_to(root).as_posix()))


class Config:
    def __init__(self, data: dict[str, dict[str, Any]], set_meta: dict[str, Any] | None = None):
        self.data, self.set_meta = data, set_meta or {}

    def get(self, section: str, key: str) -> Any:
        """The value given, else the built-in, else None."""
        return self.data.get(section, {}).get(key, BUILTIN.get((section, key)))

    def model_publisher(self) -> str:
        return self.get("model", "publisher")
