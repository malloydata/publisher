#!/usr/bin/env python3
"""The -dlt image installs `requirements.lock.txt`, which is `uv export` of `dlt_sync.py.lock`, the one lock the skill ships; this
fails when it drifts from the PEP 723 pins in dlt_sync.py's header or from that export. Standard library only, and `uv` for the export.

    python3 -m unittest dlt_lock_test
"""
import re
import shutil
import subprocess
import tomllib
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
REQUIREMENTS = SCRIPTS.parent / "requirements.lock.txt"

# Run from skills/dlt-sync; the sed puts the comment line back that `uv export` does not write.
REGEN = (
    "uv lock --script scripts/dlt_sync.py && "
    "uv export --script scripts/dlt_sync.py --format requirements-txt --no-header -o requirements.lock.txt && "
    "sed -i '1i # Hashed lock of the pins in scripts/dlt_sync.py'\"'\"'s header. Regenerate with the REGEN command in scripts/dlt_lock_test.py.' requirements.lock.txt"
)


def header_pins() -> dict[str, str]:
    block = re.search(r"^# /// script\n(.*?)^# ///$", (SCRIPTS / "dlt_sync.py").read_text(), re.S | re.M)
    deps = re.search(r"dependencies = \[(.*?)\]", block.group(1), re.S).group(1)
    return dict(re.fullmatch(r"([A-Za-z0-9_.-]+)==([^\s;]+)", dep).groups() for dep in re.findall(r'"([^"]+)"', deps))


def locked_requirements() -> dict[str, tuple[str, frozenset[str]]]:
    """Each pinned name to its version and its hashes, environment markers ignored."""
    found: dict[str, tuple[str, frozenset[str]]] = {}
    for entry in re.split(r"\n(?=[A-Za-z0-9])", REQUIREMENTS.read_text().split("\n", 1)[1]):
        head = re.match(r"([A-Za-z0-9_.-]+)==([^\s;]+)", entry)
        found[head.group(1).lower()] = (head.group(2), frozenset(re.findall(r"--hash=(sha256:[0-9a-f]{64})", entry)))
    return found


class LockTest(unittest.TestCase):
    def test_every_header_pin_is_locked_at_that_version(self):
        locked = locked_requirements()
        for name, version in header_pins().items():
            self.assertIn(name, locked, f"{name} is pinned in the header but not locked; run: {REGEN}")
            self.assertEqual(locked[name][0], version, f"{name} differs from the header; run: {REGEN}")

    def test_orjson_itself_is_not_locked(self):
        self.assertNotIn("orjson", locked_requirements(), "the header's override leaves it out: CVE-2026-120506 has no fixed release")

    def test_every_locked_requirement_carries_hashes(self):
        for name, (_, hashes) in locked_requirements().items():
            self.assertTrue(hashes, f"{name} has no hash, so --require-hashes would refuse the file; run: {REGEN}")

    def test_the_requirements_are_exactly_the_uv_lock_the_script_ships(self):
        lock = tomllib.loads((SCRIPTS / "dlt_sync.py.lock").read_text())
        manifest = {r["name"]: r["specifier"] for r in lock["manifest"]["requirements"]}
        self.assertEqual(manifest, {n: f"=={v}" for n, v in header_pins().items()}, f"the uv lock is stale; run: {REGEN}")
        from_uv = {
            p["name"].lower(): (p["version"], frozenset(h["hash"] for h in [*([p["sdist"]] if "sdist" in p else []), *p.get("wheels", [])]))
            for p in lock["package"]
        }
        # Both directions, name by name: a package only one side has, or a version or hash set that differs, is drift.
        self.assertEqual(locked_requirements(), from_uv, f"requirements.lock.txt and the uv lock differ; run: {REGEN}")

    @unittest.skipUnless(shutil.which("uv"), "uv is not installed")
    def test_the_requirements_are_the_uv_export_of_the_lock_the_skill_ships(self):
        exported = subprocess.run(
            ["uv", "export", "--script", str(SCRIPTS / "dlt_sync.py"), "--frozen", "--format", "requirements-txt", "--no-header"],
            capture_output=True, text=True, check=True,
        ).stdout
        self.assertEqual(REQUIREMENTS.read_text().split("\n", 1)[1], exported, f"requirements.lock.txt is not the lock's export; run: {REGEN}")


if __name__ == "__main__":
    unittest.main()
