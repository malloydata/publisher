"""What the built-in sources' tests share: the built-ins loaded by path, a temporary directory and a monkeypatch on unittest, and `parametrize`.

The built-ins import dlt, pyarrow and the rest of the skill's pins; a test file imports them through `builtin` inside
`unittest.skipUnless(AT_PINS, ...)`, so the file is a no-op where they are missing (`bun run test:skills-python`).
"""
from __future__ import annotations

import functools
import importlib.util
import os
import sys
import tempfile
import unittest
import unittest.mock
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

from source_mocks.served import Served

SCRIPTS = Path(__file__).resolve().parent

# What the built-ins import beyond the standard library; the script's header pins each.
PIN_MODULES = ("dlt", "pyarrow", "stripe", "requests", "openpyxl", "defusedxml", "pendulum")

try:
    import dlt
    import pyarrow

    import dlt_sync

    # Another dlt or pyarrow version runs the 1.33.0-specific assertions and fails them, so it skips instead.
    AT_PINS = {"dlt": dlt.__version__, "pyarrow": pyarrow.__version__} == dlt_sync.PINS and all(
        importlib.util.find_spec(name) for name in PIN_MODULES
    )
except ImportError:
    AT_PINS = False


def builtin(name: str) -> Any:
    """The skill's `sources/<name>.py` under the module name `load_source` gives it, which keeps `stripe` the SDK."""
    key = f"dlt_sync_builtin_{name}"
    if key not in sys.modules:
        spec = importlib.util.spec_from_file_location(key, SCRIPTS / "sources" / f"{name}.py")
        sys.modules[key] = module = importlib.util.module_from_spec(spec)
        dlt_sync.inject_builtin(module)
        spec.loader.exec_module(module)
    return sys.modules[key]


class Monkeypatch:
    def __init__(self) -> None:
        self.patches: list[Any] = []

    def setattr(self, target: Any, name: str, value: Any, raising: bool = True) -> None:
        patch = unittest.mock.patch.object(target, name, value, create=not raising)
        patch.start()
        self.patches.append(patch)

    def setenv(self, name: str, value: str) -> None:
        patch = unittest.mock.patch.dict(os.environ, {name: value})
        patch.start()
        self.patches.append(patch)

    def undo(self) -> None:
        while self.patches:
            self.patches.pop().stop()


class Support(unittest.TestCase):
    def tmp_path(self) -> Path:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        return Path(directory.name).resolve()

    def monkeypatch(self) -> Monkeypatch:
        patches = Monkeypatch()
        self.addCleanup(patches.undo)
        return patches

    def serve(self, respond: Callable[..., Any], **tls: str) -> Served:
        served = Served(respond, **tls)
        self.addCleanup(served.stop)
        return served


def parametrize(names: str | tuple[str, ...], cases: Iterable[Any], ids: Any = None) -> Callable[[Callable[..., None]], Callable[..., None]]:
    """The test once per case, each with fresh fixtures: its arguments are `names`, one value per name (or the case itself for one)."""
    keys = [name.strip() for name in names.split(",")] if isinstance(names, str) else list(names)
    cases = list(cases)

    def decorate(test: Callable[..., None]) -> Callable[..., None]:
        @functools.wraps(test)
        def run(self: Support, **fixed: Any) -> None:
            for case in cases:
                values = case if len(keys) > 1 else (case,)
                with self.subTest(case=repr(case)[:100]):
                    test(self, **fixed, **dict(zip(keys, values, strict=True)))
                self.doCleanups()

        return run

    return decorate
