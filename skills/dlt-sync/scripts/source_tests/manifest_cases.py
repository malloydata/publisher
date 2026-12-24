"""The manifest `dlt_sync.py manifest` emits: each built-in's `MANIFEST`, held to what the check enforces and to its committed copy."""
from __future__ import annotations

import json
import re
import subprocess
import sys

import dlt_sync
import dlt_sync_support
from dlt_builtin_testing import SCRIPTS, Support

COMMITTED = SCRIPTS / "sources" / "manifest.json"
# What `check_manifest` and `rule_breach` read, and `default`, which the merge-base check compares.
MANIFEST_KEYS = {"auth", "settings", "secrets", "atLeastOne", "streams"}
# `role` is what the server reads a setting as, so it names none by its source; `defaults` is a default that applies only `when`.
RULE_KEYS = {"type", "required", "default", "defaults", "enum", "pattern", "maxLength", "minimum", "properties", "additionalProperties", "valueKey", "propertyNames", "role"}
ROLES = {"address", "method", "headers", "params", "param_name", "key", "cursor"}


def built_in_defaults(manifest: dict, name: str, setting: str) -> list:
    return next(b for b in manifest["builtins"] if b["name"] == name)["settings"][setting]["defaults"]


class ManifestTests(Support):
    def manifest(self) -> dict:
        return json.loads(dlt_sync.manifest_text())

    def test_every_built_in_is_listed_by_name_with_the_shape_a_form_derives_from(self):
        manifest = self.manifest()
        self.assertEqual(manifest["schema"], 1)
        self.assertEqual([b["name"] for b in manifest["builtins"]], dlt_sync.builtin_names())
        for built in manifest["builtins"]:
            (stream,) = built["streams"]
            self.assertEqual(sorted(stream), ["cursor", "key", "mode", "name"])
            self.assertIn(stream["mode"], ("merge", "replace"))
            self.assertLessEqual(set(built["auth"]), set(dlt_sync.AUTH_SECRETS), built["name"])
            for setting in built["settings"].values():
                self.assertIn(setting["type"], dlt_sync_support.MANIFEST_TYPES)
                self.assertIsInstance(setting["required"], bool)
            for secret in built["secrets"].values():
                self.assertIsInstance(secret["required"], bool)

    def test_every_key_a_manifest_uses_is_one_the_check_enforces(self):
        def unknown(rule: dict, where: str) -> list[str]:
            found = [f"{where}.{key}" for key in rule if key not in RULE_KEYS]
            inner = {**rule.get("properties", {})}
            if isinstance(rule.get("additionalProperties"), dict):
                inner["*"] = rule["additionalProperties"]
            if "propertyNames" in rule:
                inner["(names)"] = rule["propertyNames"]
            for name, sub in inner.items():
                found += unknown(sub, f"{where}.{name}")
            return found

        for built in self.manifest()["builtins"]:
            self.assertEqual(set(built) - {"name"} - MANIFEST_KEYS, set(), built["name"])
            for key, rule in built["settings"].items():
                self.assertEqual(unknown(rule, f"{built['name']}.settings.{key}"), [])

    def test_each_built_in_has_one_address_setting_and_names_no_other_role(self):
        for built in self.manifest()["builtins"]:
            roles = [rule["role"] for rule in built["settings"].values() if "role" in rule]
            self.assertLessEqual(set(roles), ROLES, built["name"])
            self.assertEqual(roles.count("address"), 1, built["name"])

    def test_the_settings_a_credential_is_checked_against_have_their_roles(self):
        built = {b["name"]: b["settings"] for b in self.manifest()["builtins"]}
        roles = {name: {key: rule["role"] for key, rule in settings.items() if "role" in rule} for name, settings in built.items()}
        self.assertEqual(roles["url"], {"url": "address", "params": "params"})
        self.assertEqual(roles["rest_api"], {"base_url": "address", "method": "method", "headers": "headers", "params": "params", "primary_key": "key", "cursor": "cursor", "cursor_param": "param_name", "cursor_end_param": "param_name"})
        options = built["rest_api"]["paginator"]["properties"]
        self.assertEqual({name: rule["role"] for name, rule in options.items() if "role" in rule}, {name: "param_name" for name in options if name.endswith("_param")})

    def test_a_default_that_applies_only_sometimes_says_when(self):
        for built in self.manifest()["builtins"]:
            pending = list(built["settings"].items())
            while pending:
                name, rule = pending.pop()
                siblings = rule.get("properties", {})
                pending.extend(siblings.items())
                for option, inner in siblings.items():
                    for case in inner.get("defaults", ()):
                        self.assertEqual(sum(key in case for key in ("value", "from", "required")), 1, f"{name}.{option}")
                        self.assertNotIn("default", inner, f"{name}.{option}")
                        for key, value in case["when"].items():
                            self.assertIn(key, siblings, f"{name}.{option}")
                            self.assertTrue(value is None if key != "type" else set(value) <= set(siblings["type"]["enum"]), f"{name}.{option}")
        types = {kind for case in built_in_defaults(self.manifest(), "rest_api", "cursor_format") for kind in case["when"]["$cursorType"]}
        self.assertEqual(types, set(dlt_sync.CURSOR_TYPES))

    def test_the_declared_stream_is_what_the_source_plans(self):
        for built in self.manifest()["builtins"]:
            plan = dlt_sync.load_builtin(dlt_sync.BUILTIN_DIR / f"{built['name']}.py").plan({})
            (stream,) = built["streams"]
            self.assertEqual((stream["mode"], stream["key"], stream["cursor"]), (plan.mode, list(plan.key) or None, plan.cursor), built["name"])

    def test_a_run_is_checked_against_the_manifest(self):
        url = {b["name"]: b for b in self.manifest()["builtins"]}["url"]
        good = {"url": "https://example.test/data.csv"}
        dlt_sync.check_manifest(url, good, {})
        for settings, secrets in (({**good, "branch": "main"}, {}), (good, {"api_key": "LEAKY"})):
            with self.assertRaises(dlt_sync.Refusal) as refused:
                dlt_sync.check_manifest(url, settings, secrets)
            self.assertEqual(refused.exception.code, "source-error")
            self.assertNotIn("LEAKY", str(refused.exception))

    def test_url_on_both_sides_is_refused_and_on_either_side_alone_passes(self):
        url = {b["name"]: b for b in self.manifest()["builtins"]}["url"]
        good = "https://example.test/data.csv"
        dlt_sync.check_manifest(url, {"url": good}, {})
        dlt_sync.check_manifest(url, {}, {"url": good})
        with self.assertRaises(dlt_sync.Refusal):
            dlt_sync.check_manifest(url, {"url": good}, {"url": good})

    def test_every_at_least_one_entry_names_a_declared_key(self):
        for built in self.manifest()["builtins"]:
            for group in built.get("atLeastOne", []):
                self.assertGreater(len(group), 1)
                for name in group:
                    side, _, key = name.partition(".")
                    self.assertIn(side, ("settings", "secrets"), name)
                    self.assertIn(key, built[side], f"{built['name']}: {name}")

    def test_the_url_sources_patterns_and_options_are_what_the_read_applies(self):
        built = {b["name"]: b for b in self.manifest()["builtins"]}
        url_setting = built["url"]["settings"]["url"]
        self.assertTrue(re.fullmatch(url_setting["pattern"], "https://example.test/data.csv"))
        for good in ("https://example.test", "https://example.test:8443/data.csv", "https://example.test/users/@me"):
            self.assertTrue(re.fullmatch(url_setting["pattern"], good), good)
        for bad in (
            "http://example.test/x",
            "https://example.test/x?token=1",
            "https://example.test/x#frag",
            "https://example.test#frag",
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
                "header": {"type": "boolean", "default": True},
                "delimiter": {"type": "string", "pattern": r"^[\x01-\x09\x0b\x0c\x0e-\x21\x23-\x7f]$", "default": ","},
                "sheet": {"type": "string", "pattern": r"^[\s\S]+$"},
                "skip": {"type": "integer", "minimum": 0, "default": 0},
            },
        )
        options = built["url"]["settings"]["options"]["properties"]
        for good in (",", "\t", "\x01", "\x1f", "\x7f"):
            self.assertTrue(re.fullmatch(options["delimiter"]["pattern"], good), repr(good))
        for bad in ("", ";;", "\x00", "\r", "\n", "\u00e9"):
            self.assertFalse(re.fullmatch(options["delimiter"]["pattern"], bad), repr(bad))
        self.assertTrue(re.fullmatch(options["sheet"]["pattern"], "a\nb") and not re.fullmatch(options["sheet"]["pattern"], ""))

    def test_the_committed_manifest_is_what_the_subcommand_prints(self):
        printed = subprocess.run([sys.executable, str(SCRIPTS / "dlt_sync.py"), "manifest"], capture_output=True, text=True, check=True).stdout
        self.assertEqual(COMMITTED.read_text(encoding="utf-8"), printed, "regenerate it: uv run dlt_sync.py manifest > sources/manifest.json")
