"""The manifest `dlt_sync.py manifest` emits: it is what each built-in's own code declares, and nothing else."""
from __future__ import annotations

import inspect
import json
import re
import shutil
import subprocess
import sys

import dlt_sync
from dlt_builtin_testing import SCRIPTS, Support

# The least each built-in needs to be built: its required settings and secrets, as the environment provider reads them.
PLACEHOLDERS = {
    "stripe": {"SOURCES__KEY": "sk_test_placeholder"},
    "github": {"SOURCES__OWNER": "octo", "SOURCES__REPO": "cat"},
    "url": {"SOURCES__URL": "https://example.test/data", "SOURCES__FORMAT": "csv"},
}


class ManifestTests(Support):
    def manifest(self) -> dict:
        return json.loads(dlt_sync.manifest_text())

    def test_every_built_in_is_listed_by_name_with_the_shape_a_form_derives_from(self):
        manifest = self.manifest()
        self.assertEqual(manifest["schema"], 1)
        self.assertEqual([b["name"] for b in manifest["builtins"]], dlt_sync.builtin_names())
        self.assertEqual(sorted(PLACEHOLDERS), dlt_sync.builtin_names(), "a new built-in needs placeholders here")
        for built in manifest["builtins"]:
            self.assertRegex(built["codeVersion"], r"^[0-9a-f]{64}$")
            self.assertNotIn("version", built)
            self.assertNotIn("distribution", built, "a skill source has no distribution")
            self.assertTrue(built["streams"], built["name"])
            for stream in built["streams"]:
                self.assertEqual(sorted(stream), ["cursor", "key", "mode", "name"])
                self.assertIn(stream["mode"], ("merge", "replace"))
            for setting in built["settings"].values():
                self.assertIn(setting["type"], dlt_sync.MANIFEST_TYPES)
                self.assertIsInstance(setting["required"], bool)
            for secret in built["secrets"].values():
                self.assertIsInstance(secret["required"], bool)

    def test_every_key_a_manifest_uses_is_one_the_check_enforces(self):
        def unknown(rule: dict, where: str, allowed: frozenset[str]) -> list[str]:
            found = [f"{where}.{key}" for key in rule if key not in allowed]
            for name, inner in rule.get("properties", {}).items():
                found += unknown(inner, f"{where}.{name}", allowed)
            return found

        for built in self.manifest()["builtins"]:
            module, _ = dlt_sync.load_module(f"builtin:{built['name']}")
            self.assertEqual([key for key in module.MANIFEST if key not in dlt_sync.MANIFEST_KEYS], [], built["name"])
            for side, allowed in (("settings", dlt_sync.MANIFEST_RULE_KEYS), ("secrets", frozenset({"required"}))):  # a secret has no value rule: its text is never read
                for key, rule in module.MANIFEST.get(side, {}).items():
                    self.assertEqual(unknown(rule, f"{built['name']}.{side}.{key}", allowed), [])

    def test_the_streams_are_what_the_source_itself_plans(self):
        monkeypatch = self.monkeypatch()
        for built in self.manifest()["builtins"]:
            for name, value in PLACEHOLDERS[built["name"]].items():
                monkeypatch.setenv(name, value)
            source = dlt_sync.load_source(f"builtin:{built['name']}")
            planned = []
            for resource in source.resources.values():
                facts = dlt_sync.introspect(resource)
                spec = dlt_sync.spec_from_hints(facts.table, dlt_sync.snake_case(), facts.cursor_path is not None)
                planned.append({"name": spec.stream, "mode": spec.mode, "key": list(spec.key) or None, "cursor": spec.cursor})
            self.assertEqual(sorted(planned, key=lambda s: s["name"]), sorted(built["streams"], key=lambda s: s["name"]), built["name"])

    def test_each_key_is_on_the_side_the_source_function_reads_it_from_and_is_required_as_its_default_says(self):
        import dlt

        for built in self.manifest()["builtins"]:
            module, attribute = dlt_sync.load_module(f"builtin:{built['name']}")
            parameters = inspect.signature(getattr(module, attribute).__wrapped__).parameters
            alternatives = {name.split(".", 1)[1] for group in built.get("atLeastOne", []) for name in group}
            for name, parameter in parameters.items():
                optional = "Optional" in str(parameter.annotation) or parameter.default is not dlt.secrets.value and parameter.default is not dlt.config.value
                if parameter.default is dlt.secrets.value:
                    self.assertIn(name, built["secrets"], f"{built['name']}.{name} is read as a secret")
                    self.assertNotIn(name, built["settings"], f"{built['name']}.{name}")
                    self.assertEqual(built["secrets"][name]["required"], not optional, f"{built['name']}.{name}")
                else:
                    self.assertIn(name, built["settings"], f"{built['name']}.{name} is read as a setting")
                    # A name given in settings or in secrets is required by its group, not on its own.
                    self.assertEqual(built["settings"][name]["required"], not optional and name not in alternatives, f"{built['name']}.{name}")
                    if name in built["secrets"]:
                        self.assertIn(name, alternatives, f"{built['name']}.{name} is in both sides only as an alternative")
            declared = set(built["settings"]) | set(built["secrets"])
            self.assertEqual(set(parameters), declared, built["name"])

    def test_every_at_least_one_entry_names_a_declared_key(self):
        for built in self.manifest()["builtins"]:
            for group in built.get("atLeastOne", []):
                self.assertGreater(len(group), 1)
                for name in group:
                    side, _, key = name.partition(".")
                    self.assertIn(side, ("settings", "secrets"), name)
                    self.assertIn(key, built[side], f"{built['name']}: {name}")

    def test_the_schema_is_generated_from_the_codes_own_constants(self):
        built = {b["name"]: b for b in self.manifest()["builtins"]}
        owner = built["github"]["settings"]["owner"]["pattern"]
        repo = built["github"]["settings"]["repo"]["pattern"]
        self.assertTrue(re.fullmatch(owner, "octo-cat") and not re.fullmatch(owner, "-bad"))
        self.assertTrue(re.fullmatch(repo, "my.repo_1") and not re.fullmatch(repo, ".."))
        url_setting = built["url"]["settings"]["url"]
        self.assertTrue(re.fullmatch(url_setting["pattern"], "https://example.test/data.csv"))
        for good in ("https://example.test", "https://example.test:8443/data.csv", "https://example.test/users/@me", "https://example.test/x#frag"):
            self.assertTrue(re.fullmatch(url_setting["pattern"], good), good)
        for bad in (
            "http://example.test/x",
            "https://example.test/x?token=1",
            "https://exa mple.test/x",
            "https://user:pw@example.test/x",
            "https://user@example.test/x",
            "https://example.test\\evil.test/x",
            "https://exa\x01mple.test/x",
            "https://example.test/x\x7f",
            "https://example.test/x y",
        ):
            self.assertFalse(re.fullmatch(url_setting["pattern"], bad), repr(bad))
        self.assertEqual(
            built["url"]["settings"]["options"]["properties"],
            {
                "header": {"type": "boolean"},
                "delimiter": {"type": "string", "pattern": r"^[\x01-\x09\x0b\x0c\x0e-\x7f]$"},
                "sheet": {"type": "string", "pattern": r"^[\s\S]+$"},
                "skip": {"type": "integer", "minimum": 0},
            },
        )
        options = built["url"]["settings"]["options"]["properties"]
        for good in (",", "\t", "\x01", "\x1f", "\x7f"):
            self.assertTrue(re.fullmatch(options["delimiter"]["pattern"], good), repr(good))
        for bad in ("", ";;", "\x00", "\r", "\n", "\u00e9"):
            self.assertFalse(re.fullmatch(options["delimiter"]["pattern"], bad), repr(bad))
        self.assertTrue(re.fullmatch(options["sheet"]["pattern"], "a\nb") and not re.fullmatch(options["sheet"]["pattern"], ""))

    def test_the_subcommand_prints_that_manifest_and_prints_it_the_same_every_time(self):
        first = subprocess.run([sys.executable, str(SCRIPTS / "dlt_sync.py"), "manifest"], capture_output=True, text=True, check=True).stdout
        self.assertEqual(first, dlt_sync.manifest_text())
        self.assertEqual(first, dlt_sync.manifest_text())
        self.assertTrue(first.endswith("}\n"))

    def test_a_code_version_changes_with_whatever_a_built_ins_behaviour_depends_on(self):
        tmp = self.tmp_path()
        shutil.copytree(SCRIPTS, tmp / "skill", ignore=shutil.ignore_patterns("__pycache__", "*_test.py", "source_*"))
        copied = tmp / "skill"
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(dlt_sync, "BUILTIN_DIR", copied / "sources")
        monkeypatch.setattr(dlt_sync, "__file__", str(copied / "dlt_sync.py"))
        self.addCleanup(dlt_sync.environment_digest.cache_clear)  # the copy's digest must not outlive the patch

        def versions() -> dict[str, str]:
            dlt_sync.environment_digest.cache_clear()
            registry = dlt_sync.builtin_registry()
            return {name: dlt_sync.code_version(registry[name]) for name in PLACEHOLDERS}

        def touch(path) -> None:
            path.write_text(path.read_text() + "\n# changed\n")

        state = versions()
        self.assertEqual(versions(), state)

        def changed(only: set[str]) -> None:
            nonlocal state
            now = versions()
            self.assertEqual({name for name in now if now[name] != state[name]}, only)
            state = now

        touch(copied / "sources" / "github.py")  # the built-in's own file: that built-in alone
        changed({"github"})
        touch(copied / "sources" / "vendor" / "stripe_analytics" / "helpers.py")  # anything vendored: every built-in
        changed(set(PLACEHOLDERS))
        touch(copied / "dlt_sync.py")  # the child
        changed(set(PLACEHOLDERS))
        touch(copied / "dlt_sync_support.py")  # what the sources import from it
        changed(set(PLACEHOLDERS))
        touch(copied / "dlt_sync.py.lock")  # not hashed: the installed distributions are
        changed(set())
        monkeypatch.setattr(dlt_sync, "PYTHON_VERSION", "3.0.0")  # the interpreter
        changed(set(PLACEHOLDERS))
