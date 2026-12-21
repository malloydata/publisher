"""The manifest `dlt_sync.py manifest` emits: derived from each built-in's signature and its `MANIFEST` rules, and nothing else."""
from __future__ import annotations

import copy
import io
import json
import re
import shutil
import subprocess
import sys
from contextlib import redirect_stderr
from typing import Any, Callable, Literal, Optional

import dlt
from dlt.common.typing import TSecretStrValue

import dlt_sync
import dlt_sync_support
from dlt_builtin_testing import SCRIPTS, Support

GOLDEN = SCRIPTS / "source_tests" / "manifest_golden.json"

# The least each built-in needs to be built: its required settings and secrets, as the environment provider reads them.
PLACEHOLDERS = {
    "stripe": {"SOURCES__KEY": "sk_test_placeholder"},
    "github": {"SOURCES__OWNER": "octo", "SOURCES__REPO": "cat"},
    "url": {"SOURCES__URL": "https://example.test/data", "SOURCES__FORMAT": "csv"},
}


@dlt.source(name="spellings")
def spellings(
    api_key: str = dlt.secrets.value,
    typed: TSecretStrValue = dlt.config.value,  # secret by its type, whatever default it has
    later: str | None = dlt.secrets.value,
    note: Optional[str] = dlt.config.value,
    count: int = dlt.config.value,
    flag: bool = False,
    options: dict[str, Any] | None = dlt.config.value,
    kind: Literal["a", "b"] = dlt.config.value,
    *args: Any,
    **kwargs: Any,
):
    return []


# A value a rule cannot hold, one for each kind the shape check refuses.
BAD_RULES = {
    "a pattern that does not compile": {"pattern": "("},
    "a pattern that is not text": {"pattern": 7},
    "an enum that is a string": {"enum": "ab"},
    "an empty enum": {"enum": []},
    "a boolean maxLength": {"maxLength": True},
    "a text maxLength": {"maxLength": "9"},
    "a boolean minimum": {"minimum": True},
    "a fractional minimum": {"minimum": 1.5},
    "properties as a list": {"properties": []},
    "a property that is not a rule": {"properties": {"a": 1}},
    "a property whose rule is malformed": {"properties": {"a": {"pattern": "("}}},
    "a property whose type is a list": {"properties": {"a": {"type": ["string"]}}},
    "a property whose type is unknown": {"properties": {"a": {"type": "number"}}},
    "additionalProperties that is not a boolean": {"additionalProperties": "no"},
}


@dlt.source(name="grouped")
def grouped(alpha: str = dlt.config.value, beta: str = dlt.config.value):
    return []


@dlt.source(name="no_default")
def no_default(a):
    return []


@dlt.source(name="callable_hint")
def callable_hint(cb: Callable[..., Any] = dlt.config.value):  # a sentinel over a hint dlt drops from its spec
    return []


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
                self.assertIn(setting["type"], dlt_sync_support.MANIFEST_TYPES)
                self.assertIsInstance(setting["required"], bool)
            for secret in built["secrets"].values():
                self.assertIsInstance(secret["required"], bool)

    def test_every_key_a_manifest_uses_is_one_the_check_enforces(self):
        def unknown(rule: dict, where: str, allowed: frozenset[str]) -> list[str]:
            found = [f"{where}.{key}" for key in rule if key not in allowed]
            for name, inner in rule.get("properties", {}).items():
                found += unknown(inner, f"{where}.{name}", allowed | {"type"})  # a property carries its own type, which the top-level rule takes from the signature
            return found

        for built in self.manifest()["builtins"]:
            module, _ = dlt_sync.load_module(f"builtin:{built['name']}")
            declared = getattr(module, "MANIFEST", {})
            self.assertEqual([key for key in declared if key not in dlt_sync.MANIFEST_KEYS], [], built["name"])
            for key, rule in declared.get("settings", {}).items():
                self.assertEqual(unknown(rule, f"{built['name']}.settings.{key}", dlt_sync.MANIFEST_RULE_KEYS), [])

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

    def test_each_spelling_of_a_parameter_derives_its_side_type_and_required_flag(self):
        self.assertEqual(
            dlt_sync.derive_manifest(spellings, None, "fixture"),
            {
                "settings": {
                    "note": {"required": False, "type": "string"},
                    "count": {"required": True, "type": "integer"},
                    "flag": {"required": False, "type": "boolean"},
                    "options": {"required": False, "type": "object"},
                    "kind": {"required": True},
                },
                "secrets": {"api_key": {"required": True}, "typed": {"required": True}, "later": {"required": False}},
                "streams": [],
            },
        )

    def test_a_rule_and_a_group_in_manifest_join_the_derived_keys(self):
        declared = {"settings": {"count": {"maximum": 1}}, "streams": []}
        with self.assertRaises(dlt_sync.Refusal):
            dlt_sync.derive_manifest(spellings, declared, "fixture")
        declared = {"settings": {"count": {"minimum": 1}, "note": {"maxLength": 9}}, "atLeastOne": [["settings.note", "secrets.later"]], "streams": []}
        derived = dlt_sync.derive_manifest(spellings, declared, "fixture")
        self.assertEqual(derived["settings"]["count"], {"required": True, "type": "integer", "minimum": 1})
        self.assertEqual(derived["settings"]["note"], {"required": False, "type": "string", "maxLength": 9})
        self.assertEqual(derived["atLeastOne"], [["settings.note", "secrets.later"]])
        self.assertEqual(derived["secrets"]["later"], {"required": False})

    def test_a_parameter_a_sync_could_never_set_is_refused_source_unavailable(self):
        for function, name in ((no_default, "'a'"), (callable_hint, "'cb'")):
            with self.subTest(function=function.__name__), self.assertRaises(dlt_sync.Refusal) as refused:
                dlt_sync.derive_manifest(function, None, "fixture")
            self.assertEqual(refused.exception.code, "source-unavailable")
            self.assertIn(name, str(refused.exception))

    def test_a_manifest_the_signature_cannot_back_is_refused_source_unavailable(self):
        for declared in (
            {"settings": {"ghost": {"pattern": "^x$"}}},  # a rule for a parameter the source lacks
            {"settings": {"api_key": {"pattern": "^x$"}}},  # a secret has no value rule
            {"settings": {"count": {"type": "string"}}},  # the signature gives the type
            {"settings": {"count": {"required": False}}},
            {"secrets": {"api_key": {"required": False}}},
            {"unknown": 1},
            {"atLeastOne": [[]]},  # a group no run can satisfy or fail
            {"atLeastOne": "settings.note"},
            {"atLeastOne": [["settings.api_key", "secrets.later"]]},  # a secret exposed as a setting is not scrubbed
            {"streams": ["items"]},
            {"streams": [{"mode": "replace"}]},
        ):
            with self.subTest(declared=declared), self.assertRaises(dlt_sync.Refusal) as refused:
                dlt_sync.derive_manifest(spellings, declared, "fixture")
            self.assertEqual(refused.exception.code, "source-unavailable")

    def test_a_rule_value_that_cannot_be_read_is_refused_source_unavailable_when_the_manifest_is_derived(self):
        for label, rule in BAD_RULES.items():
            with self.subTest(label), self.assertRaises(dlt_sync.Refusal) as refused:
                dlt_sync.derive_manifest(spellings, {"settings": {"note": rule}}, "fixture")
            self.assertEqual(refused.exception.code, "source-unavailable")
            self.assertIn("MANIFEST is malformed", str(refused.exception))
            self.assertIn("settings.note", str(refused.exception))

    def test_a_group_adds_the_other_sides_entry_for_any_key_not_only_url(self):
        derived = dlt_sync.derive_manifest(grouped, {"atLeastOne": [["settings.alpha", "secrets.alpha", "settings.beta"]]}, "fixture")
        self.assertEqual(derived["settings"], {"alpha": {"required": False, "type": "string"}, "beta": {"required": False, "type": "string"}})
        self.assertEqual(derived["secrets"], {"alpha": {"required": False}})
        dlt_sync.check_manifest(derived, {"alpha": "a"}, {})
        dlt_sync.check_manifest(derived, {}, {"alpha": "a"})
        with self.assertRaises(dlt_sync.ManifestRefusal) as refused:
            dlt_sync.check_manifest(derived, {"alpha": "a"}, {"alpha": "b"})
        self.assertEqual(refused.exception.code, "config-rejected")

    def test_a_module_without_a_manifest_derives_one_from_its_signature(self):
        derived = dlt_sync.derive_manifest(spellings, None, "fixture")
        self.assertEqual(sorted(derived), ["secrets", "settings", "streams"])
        self.assertNotIn("atLeastOne", derived)

    def test_a_run_is_checked_against_the_derived_manifest(self):
        manifest = self.manifest()
        built = {b["name"]: b for b in manifest["builtins"]}
        github = {"owner": "octo", "repo": "cat"}
        dlt_sync.check_manifest(built["github"], github, {})
        with self.assertRaises(dlt_sync.ManifestRefusal) as refused:
            dlt_sync.check_manifest(built["github"], {**github, "branch": "main"}, {})
        self.assertEqual((refused.exception.code, str(refused.exception)), ("config-rejected", "settings.branch is not a setting the source declares"))
        with self.assertRaises(dlt_sync.ManifestRefusal) as refused:
            dlt_sync.check_manifest(built["stripe"], {}, {"key": "k", "api_key": "LEAKY"})
        self.assertEqual(refused.exception.code, "config-rejected")
        self.assertNotIn("LEAKY", str(refused.exception))

    def test_url_on_both_sides_is_refused_and_on_either_side_alone_passes(self):
        url = {b["name"]: b for b in self.manifest()["builtins"]}["url"]
        good = "https://example.test/data.csv"
        dlt_sync.check_manifest(url, {"url": good, "format": "csv"}, {})
        dlt_sync.check_manifest(url, {"format": "csv"}, {"url": good})
        with self.assertRaises(dlt_sync.ManifestRefusal) as refused:
            dlt_sync.check_manifest(url, {"url": good, "format": "csv"}, {"url": good})
        self.assertEqual(refused.exception.code, "config-rejected")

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
                "header": {"type": "boolean"},
                "delimiter": {"type": "string", "pattern": r"^[\x01-\x09\x0b\x0c\x0e-\x21\x23-\x7f]$"},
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


def acme() -> dict[str, Any]:
    """A released source with one of each thing a break can touch."""
    return {
        "name": "acme",
        "codeVersion": "0" * 64,
        "settings": {
            "owner": {"type": "string", "required": True, "pattern": "^[a-z]+$"},
            "name": {"type": "string", "required": False, "enum": ["a", "b"], "maxLength": 10},
            "count": {"type": "integer", "required": False, "minimum": 5},
            "options": {"type": "object", "required": False, "properties": {"skip": {"type": "integer", "minimum": 1}}, "additionalProperties": False},
        },
        "secrets": {"key": {"required": True}, "token": {"required": False}},
        "atLeastOne": [["settings.name", "secrets.token"]],
        "streams": [{"name": "s", "mode": "merge", "key": ["id"], "cursor": "t"}],
    }


def manifest_of(*builtins: dict[str, Any]) -> dict[str, Any]:
    return {"schema": 1, "builtins": list(builtins)}


class ManifestAgainstTests(Support):
    def against(self, older: Any, current: dict[str, Any]) -> tuple[int, str, str]:
        """`manifest --against` of `older` (a manifest, or raw text) over `current`, as (exit code, stdout, stderr)."""
        path = self.tmp_path() / "older.json"
        path.write_text(older if isinstance(older, str) else json.dumps(older), encoding="utf-8")
        self.monkeypatch().setattr(dlt_sync, "builtin_manifest", lambda: current)
        out, err = io.StringIO(), io.StringIO()
        with redirect_stderr(err):
            code = dlt_sync.against_command(str(path), out)
        return code, out.getvalue(), err.getvalue()

    def changed(self, change: Callable[[dict[str, Any]], None]) -> dict[str, Any]:
        entry = acme()
        change(entry)
        return manifest_of(entry)

    def assert_break(self, change: Callable[[dict[str, Any]], None], *named: str) -> None:
        code, out, err = self.against(manifest_of(acme()), self.changed(change))
        self.assertEqual(code, 1, out + err)
        for text in ("acme: ", *named):
            self.assertIn(text, out)

    def assert_allowed(self, change: Callable[[dict[str, Any]], None]) -> None:
        code, out, err = self.against(manifest_of(acme()), self.changed(change))
        self.assertEqual((code, out), (0, ""), err)

    def test_an_unchanged_manifest_is_no_break(self):
        self.assertEqual(self.against(manifest_of(acme()), manifest_of(acme()))[:2], (0, ""))

    def test_the_source_lost_is_a_break(self):
        code, out, _ = self.against(manifest_of(acme()), manifest_of())
        self.assertEqual((code, out), (1, "acme: the source is lost\n"))

    def test_a_key_lost_is_a_break_on_either_side(self):
        self.assert_break(lambda e: e["settings"].pop("count"), "settings.count is lost")
        self.assert_break(lambda e: e["secrets"].pop("key"), "secrets.key is lost")

    def test_a_key_added_as_required_is_a_break_and_an_optional_one_is_not(self):
        self.assert_break(lambda e: e["settings"].update(extra={"type": "string", "required": True}), "settings.extra was added as required")
        self.assert_break(lambda e: e["secrets"].update(extra={"required": True}), "secrets.extra was added as required")
        self.assert_allowed(lambda e: e["settings"].update(extra={"type": "string", "required": False}))
        self.assert_allowed(lambda e: e["secrets"].update(extra={"required": False}))

    def test_a_key_made_required_is_a_break(self):
        self.assert_break(lambda e: e["settings"]["count"].update(required=True), "settings.count was made required")
        self.assert_break(lambda e: e["secrets"]["token"].update(required=True), "secrets.token was made required")

    def test_a_key_made_optional_is_a_break_because_the_appendix_is_silent(self):
        self.assert_break(lambda e: e["settings"]["owner"].update(required=False), "settings.owner was made optional")
        self.assert_break(lambda e: e["secrets"]["key"].update(required=False), "secrets.key was made optional")

    def test_a_key_moved_between_sides_is_one_break_naming_the_side_it_left(self):
        def to_secrets(entry):
            entry["secrets"]["owner"] = {"required": True}
            del entry["settings"]["owner"]

        def to_settings(entry):
            entry["settings"]["token"] = {"type": "string", "required": False}
            del entry["secrets"]["token"]

        code, out, _ = self.against(manifest_of(acme()), self.changed(to_secrets))
        self.assertEqual((code, out), (1, "acme: settings.owner moved to secrets\n"))
        self.assert_break(to_settings, "secrets.token moved to settings")

    def test_a_change_to_a_keys_rules_is_a_break(self):
        for label, change, named in (
            ("type", lambda e: e["settings"]["count"].update(type="string"), "settings.count type changed"),
            ("pattern", lambda e: e["settings"]["owner"].update(pattern="^[a-z0-9]+$"), "settings.owner pattern changed"),
            ("an enum value added", lambda e: e["settings"]["name"]["enum"].append("c"), "settings.name enum changed"),
            ("an enum value removed", lambda e: e["settings"]["name"]["enum"].remove("b"), "settings.name enum changed"),
            ("properties", lambda e: e["settings"]["options"]["properties"]["skip"].update(minimum=0), "settings.options properties changed"),
            ("a property added", lambda e: e["settings"]["options"]["properties"].update(header={"type": "boolean"}), "settings.options properties changed"),
            ("additionalProperties", lambda e: e["settings"]["options"].update(additionalProperties=True), "settings.options additionalProperties changed"),
            ("a rule added", lambda e: e["settings"]["owner"].update(maxLength=9), "settings.owner maxLength changed from unset"),
            ("a rule removed", lambda e: e["settings"]["owner"].pop("pattern"), "settings.owner pattern changed"),
            ("maxLength lowered", lambda e: e["settings"]["name"].update(maxLength=9), "settings.name maxLength changed from 10 to 9"),
            ("minimum raised", lambda e: e["settings"]["count"].update(minimum=6), "settings.count minimum changed from 5 to 6"),
            ("maxLength removed", lambda e: e["settings"]["name"].pop("maxLength"), "settings.name maxLength changed"),
            ("minimum removed", lambda e: e["settings"]["count"].pop("minimum"), "settings.count minimum changed"),
        ):
            with self.subTest(label):
                self.assert_break(change, named)

    def test_a_looser_maxLength_or_minimum_an_enum_reordered_and_a_new_stream_are_no_break(self):
        self.assert_allowed(lambda e: e["settings"]["name"].update(maxLength=20))
        self.assert_allowed(lambda e: e["settings"]["count"].update(minimum=0))
        self.assert_allowed(lambda e: e["settings"]["name"]["enum"].reverse())
        self.assert_allowed(lambda e: e["streams"].append({"name": "more", "mode": "replace", "key": None, "cursor": None}))

    def test_a_new_atleastone_group_or_a_key_leaving_one_is_a_break(self):
        self.assert_break(lambda e: e["atLeastOne"].append(["settings.owner", "secrets.key"]), "the atLeastOne group ['secrets.key', 'settings.owner'] is new")
        self.assert_break(lambda e: e["atLeastOne"].__setitem__(0, ["settings.name"]), "the atLeastOne group ['secrets.token', 'settings.name'] is lost, or a key left it")
        self.assert_break(lambda e: e.pop("atLeastOne"), "is lost, or a key left it")

    def test_a_key_added_to_an_atleastone_group_is_no_break(self):
        def widen(entry):
            entry["settings"]["extra"] = {"type": "string", "required": False}
            entry["atLeastOne"][0].append("settings.extra")

        self.assert_allowed(widen)

    def test_a_stream_lost_or_its_mode_key_or_cursor_changed_is_a_break(self):
        self.assert_break(lambda e: e["streams"].clear(), "the stream s is lost")
        self.assert_break(lambda e: e["streams"][0].update(mode="replace"), "the stream s's mode changed from \"merge\" to \"replace\"")
        self.assert_break(lambda e: e["streams"][0].update(key=["id", "x"]), "the stream s's key changed")
        self.assert_break(lambda e: e["streams"][0].update(key=None), "the stream s's key changed")
        self.assert_break(lambda e: e["streams"][0].update(cursor="u"), "the stream s's cursor changed")

    def test_a_new_source_a_reordered_list_and_other_code_versions_are_no_break(self):
        other = {**acme(), "name": "beta"}
        older = manifest_of(acme(), other)
        current = manifest_of({**other, "codeVersion": "1" * 64, "distribution": {"name": "d", "version": "2"}}, {**acme(), "codeVersion": "2" * 64}, {**acme(), "name": "gamma"})
        self.assertEqual(self.against(older, current)[:2], (0, ""))

    def test_every_break_is_listed_not_only_the_first(self):
        def several(entry):
            entry["settings"].pop("count")
            entry["streams"].clear()

        code, out, _ = self.against(manifest_of(acme()), self.changed(several))
        self.assertEqual((code, out.count("\n")), (1, 2))

    def test_an_older_manifest_the_runner_cannot_compare_is_exit_2_and_prints_no_break(self):
        for label, older in (
            ("an unknown schema", {"schema": 2, "builtins": [acme()]}),
            ("no schema", {"builtins": [acme()]}),
            ("not JSON", "not json"),
            ("no builtins", {"schema": 1}),
            ("a source twice", manifest_of(acme(), acme())),
            ("a boolean schema", {"schema": True, "builtins": [acme()]}),
            ("nesting past the parser's depth", "[" * 100000),
            ("an entry with no name", manifest_of({"settings": {}})),
            ("a string atLeastOne", manifest_of({**acme(), "atLeastOne": "settings.name"})),
            ("an empty group", manifest_of({**acme(), "atLeastOne": [[]]})),
            ("a group of numbers", manifest_of({**acme(), "atLeastOne": [[1, 2]]})),
            ("settings as a list", manifest_of({**acme(), "settings": []})),
            ("a key whose rule is not an object", manifest_of({**acme(), "secrets": {"key": True}})),
            ("streams as an object", manifest_of({**acme(), "streams": {}})),
            ("a stream that is not an object", manifest_of({**acme(), "streams": ["s"]})),
            ("an entry that is not an object", {"schema": 1, "builtins": ["acme"]}),
        ):
            with self.subTest(label):
                code, out, err = self.against(older, manifest_of(acme()))
                self.assertEqual((code, out), (2, ""))
                self.assertIn("cannot read the older manifest", err)

    def test_an_older_manifest_with_a_rule_value_that_cannot_be_read_is_exit_2(self):
        for label, rule in BAD_RULES.items():
            with self.subTest(label):
                code, out, err = self.against(self.changed(lambda entry: entry["settings"]["name"].update(rule)), manifest_of(acme()))
                self.assertEqual((code, out), (2, ""))
                self.assertIn("cannot read the older manifest", err)
                self.assertIn("settings.name", err)

    def test_a_missing_file_and_a_current_manifest_that_cannot_be_built_are_exit_2(self):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stderr(err):
            self.assertEqual(dlt_sync.against_command(str(self.tmp_path() / "none.json"), out), 2)
        self.assertEqual(out.getvalue(), "")
        path = self.tmp_path() / "older.json"
        path.write_text(json.dumps(manifest_of(acme())), encoding="utf-8")
        monkeypatch = self.monkeypatch()
        for fault in (dlt_sync.Refusal("a registry fault", "fix the image", dlt_sync.UNAVAILABLE), OSError("a file the build read"), ValueError("bad"), KeyError("missing")):
            with self.subTest(fault=type(fault).__name__):

                def unbuildable(fault=fault):
                    raise fault

                monkeypatch.setattr(dlt_sync, "builtin_manifest", unbuildable)
                out, err = io.StringIO(), io.StringIO()
                with redirect_stderr(err):
                    self.assertEqual(dlt_sync.against_command(str(path), out), 2)
                self.assertEqual(out.getvalue(), "")
                self.assertIn("cannot build the current manifest", err.getvalue())

    def run_script(self, *args: str, stdin: str | None = None) -> subprocess.CompletedProcess:
        return subprocess.run([sys.executable, str(SCRIPTS / "dlt_sync.py"), "manifest", *args], input=stdin, capture_output=True, text=True)

    def test_the_script_reads_the_older_manifest_from_a_file_or_stdin_and_exits_by_the_breaks(self):
        without_versions = json.loads(dlt_sync.manifest_text())
        for built in without_versions["builtins"]:
            del built["codeVersion"]
        older = json.dumps(without_versions)  # as a golden holds it: no codeVersion
        file = self.tmp_path() / "older.json"
        file.write_text(older)
        for args, stdin in (((f"--against={file}",), None), (("--against", "-"), older)):
            with self.subTest(args=args):
                done = self.run_script(*args, stdin=stdin)
                self.assertEqual((done.returncode, done.stdout), (0, ""), done.stderr)
        with_ghost = copy.deepcopy(without_versions)
        with_ghost["builtins"][0]["streams"].append({"name": "ghost", "mode": "replace", "key": None, "cursor": None})
        done = self.run_script("--against", "-", stdin=json.dumps(with_ghost))
        self.assertEqual(done.returncode, 1, done.stderr)
        self.assertEqual(done.stdout, f"{with_ghost['builtins'][0]['name']}: the stream ghost is lost\n")
        done = self.run_script("--against", "-", stdin=json.dumps({**without_versions, "schema": 2}))
        self.assertEqual((done.returncode, done.stdout), (2, ""))

    def test_the_golden_is_the_built_ins_manifest_without_the_code_version(self):
        current = json.loads(dlt_sync.manifest_text())
        for built in current["builtins"]:
            del built["codeVersion"]
        regenerate = (
            "uv run --with-requirements ../requirements.lock.txt --with pydantic==2.14.4 --with pandas==3.1.2 python dlt_sync.py manifest | python3 -c \"import json,sys; d=json.load(sys.stdin); [b.pop('codeVersion') for b in d['builtins']]; "
            "print(json.dumps(d, indent=2, sort_keys=True))\" > source_tests/manifest_golden.json"
        )
        self.assertEqual(
            GOLDEN.read_text(encoding="utf-8"),
            json.dumps(current, indent=2, sort_keys=True) + "\n",
            f"the built-ins' manifest changed: if the change is no break, regenerate the golden from skills/dlt-sync/scripts with `{regenerate}`; a break ships as a new source name",
        )
