#!/usr/bin/env python3
"""Runs the boxes' tests (boxes/*_test.py), which the skill's test command,
a glob of scripts/*_test.py, would not find on their own."""
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import pathlib
import unittest

HERE = pathlib.Path(__file__).resolve().parent


def load_tests(loader: unittest.TestLoader, tests: unittest.TestSuite, pattern: str | None) -> unittest.TestSuite:
    return loader.discover(str(HERE / "boxes"), pattern="*_test.py", top_level_dir=str(HERE))


if __name__ == "__main__":
    unittest.main()
