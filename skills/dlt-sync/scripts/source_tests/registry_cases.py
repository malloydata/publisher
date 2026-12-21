"""The registry of built-in sources: the skill's `sources/*.py` and the entry points of installed distributions, and the `codeVersion` of each."""
from __future__ import annotations

import importlib
import os
import sys
import warnings
import zipfile

import dlt_sync
from dlt_builtin_testing import Support
from source_mocks.installed import SOURCE, install

EXPECTED_SKILL = ["github", "stripe", "url"]


class RegistryTests(Support):
    def site(self, *dists: tuple) -> object:
        """A directory on `sys.path` holding each `(dist, version, entries, modules, options)` as installed."""
        root = self.tmp_path()
        for dist, version, entries, modules, *options in dists:
            install(root, dist, version, entries, modules, **(options[0] if options else {}))
        return self.on_path(root)

    def on_path(self, root: object) -> object:
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(sys, "path", [str(root), *sys.path])
        importlib.invalidate_caches()
        self.addCleanup(importlib.invalidate_caches)
        self.addCleanup(dlt_sync.environment_digest.cache_clear)
        dlt_sync.environment_digest.cache_clear()
        return root

    def refused(self, call) -> str:
        with self.assertRaises(dlt_sync.Refusal) as raised:
            call()
        self.assertEqual(raised.exception.code, "source-unavailable")
        return str(raised.exception)

    def test_an_installed_source_joins_the_skills_own_in_one_registry(self):
        self.site(("acme_dlt", "1.2.3", {"acme_fixture": "acme_mod:fixture"}, {"acme_mod": SOURCE}))
        registry = dlt_sync.builtin_registry()
        self.assertEqual(sorted(registry), sorted([*EXPECTED_SKILL, "acme_fixture"]))
        origin = registry["acme_fixture"]
        self.assertEqual((origin.entry, origin.distribution, origin.path), ("acme_mod:fixture", ("acme_dlt", "1.2.3"), None))
        self.assertEqual(registry["url"].path, dlt_sync.BUILTIN_DIR / "url.py")
        self.assertEqual(dlt_sync.builtin_names(), sorted(registry))

    def test_building_the_registry_imports_nothing(self):
        self.site(("acme_dlt", "1", {"acme_fixture": "acme_mod:fixture"}, {"acme_mod": SOURCE}))
        sys.modules.pop("acme_mod", None)
        dlt_sync.builtin_registry()
        self.assertNotIn("acme_mod", sys.modules)

    def test_an_installed_source_loads_and_a_run_imports_only_the_module_it_names(self):
        self.site(("acme_dlt", "1", {"acme_fixture": "acme_mod:fixture"}, {"acme_mod": SOURCE, "other_mod": "raise SystemExit(7)"}), ("other_dlt", "1", {"other": "other_mod:fixture"}, {}))
        self.addCleanup(sys.modules.pop, "acme_mod", None)
        module, attribute = dlt_sync.load_module("builtin:acme_fixture")
        self.assertEqual((module.__name__, attribute), ("acme_mod", "fixture"))
        self.assertNotIn("other_mod", sys.modules)

    def test_a_name_the_skill_already_has_is_refused_naming_both_origins(self):
        self.site(("acme_dlt", "1", {"url": "acme_mod:fixture"}, {"acme_mod": SOURCE}))
        message = self.refused(dlt_sync.builtin_registry)
        self.assertIn("sources/url.py", message)
        self.assertIn("acme_dlt 1", message)
        self.refused(lambda: dlt_sync.resolve_builtin("builtin:stripe"))  # a clash anywhere fails the resolution of every name
        self.refused(dlt_sync.manifest_text)

    def test_a_name_two_distributions_define_is_refused_naming_both(self):
        self.site(("first_dlt", "1", {"shared": "m1:fixture"}, {"m1": SOURCE}), ("second_dlt", "2", {"shared": "m2:fixture"}, {"m2": SOURCE}))
        message = self.refused(dlt_sync.builtin_registry)
        self.assertIn("first_dlt 1", message)
        self.assertIn("second_dlt 2", message)

    def test_a_name_that_is_not_a_source_name_is_refused(self):
        for bad in ("Acme", "1acme", "acme-x", "acme.x", "_acme"):
            with self.subTest(name=bad):
                self.site(("acme_dlt", "1", {bad: "acme_mod:fixture"}, {"acme_mod": SOURCE}))
                self.assertIn(bad, self.refused(dlt_sync.builtin_registry))
                self.doCleanups()

    def test_a_value_that_is_not_module_and_function_is_refused(self):
        for bad in ("acme_mod", "acme_mod:", ":fixture", "acme-mod:fixture", "acme_mod:fix.ture"):
            with self.subTest(value=bad):
                self.site(("acme_dlt", "1", {"acme_fixture": bad}, {}))
                self.assertIn("module:function", self.refused(dlt_sync.builtin_registry))
                self.doCleanups()

    def test_an_editable_install_is_refused(self):
        self.site(("acme_dlt", "1", {"acme_fixture": "acme_mod:fixture"}, {"acme_mod": SOURCE}, {"editable": True}))
        self.assertIn("editable", self.refused(dlt_sync.builtin_registry))

    def test_a_distribution_without_a_record_is_refused(self):
        self.site(("acme_dlt", "1", {"acme_fixture": "acme_mod:fixture"}, {"acme_mod": SOURCE}, {"record": False}))
        self.assertIn("RECORD", self.refused(dlt_sync.builtin_registry))

    def test_an_unknown_name_and_a_module_that_will_not_import_are_unavailable(self):
        self.site(
            ("acme_dlt", "1", {"broken": "broken_mod:fixture", "missing": "missing_mod:fixture", "bare": "bare_mod:nothing", "exits": "exits_mod:fixture"},
             {"broken_mod": "raise RuntimeError('boom')", "bare_mod": "X = 1", "exits_mod": "raise SystemExit(3)"}),
        )
        for name in ("nope", "broken", "missing", "bare", "exits"):
            with self.subTest(name=name):
                self.addCleanup(sys.modules.pop, f"{name}_mod", None)
                self.refused(lambda: dlt_sync.load_module(f"builtin:{name}"))
        self.assertIn("boom", self.refused(lambda: dlt_sync.load_module("builtin:broken")))
        self.refused(dlt_sync.manifest_text)  # `manifest` imports every module, so one that fails fails it

    def test_one_wheel_in_two_environments_has_one_code_version_and_a_changed_entry_point_another(self):
        def version(stamp: str, value: str = "acme_mod:fixture") -> str:
            self.site(("acme_dlt", "1", {"acme_fixture": value}, {"acme_mod": SOURCE}, {"stamp": stamp}))
            result = dlt_sync.code_version(dlt_sync.builtin_registry()["acme_fixture"])
            self.doCleanups()
            return result

        first = version("/venv-a/bin/python wheel mtime 1")
        self.assertRegex(first, r"^[0-9a-f]{64}$")
        self.assertEqual(version("/venv-b/bin/python wheel mtime 2"), first, "the dist-info and a `../` script differ between installs of one wheel")
        self.assertNotEqual(version("/venv-a/bin/python wheel mtime 1", "acme_mod:other"), first)

    def test_a_changed_module_changes_its_own_code_version_and_every_sources_through_the_environment(self):
        def versions(text: str) -> dict[str, str]:
            self.site(("acme_dlt", "1", {"acme_fixture": "acme_mod:fixture"}, {"acme_mod": text}))
            registry = dlt_sync.builtin_registry()
            result = {name: dlt_sync.code_version(registry[name]) for name in ("acme_fixture", "url")}
            self.doCleanups()
            return result

        before, after = versions(SOURCE), versions(SOURCE + "\n# changed\n")
        self.assertNotEqual(before["acme_fixture"], after["acme_fixture"])
        self.assertNotEqual(before["url"], after["url"], "a distribution's rows are in the environment every source's version covers")

    def test_a_distribution_installed_twice_is_refused_naming_both_copies_when_one_declares_a_source(self):
        first = self.site(("acme_dlt", "1", {"acme_fixture": "acme_mod:fixture"}, {"acme_mod": SOURCE}))
        second = self.site(("acme_dlt", "1", {}, {"acme_mod": SOURCE}))
        message = self.refused(dlt_sync.builtin_registry)
        self.assertIn(str(first / "acme_dlt-1.dist-info"), message)
        self.assertIn(str(second / "acme_dlt-1.dist-info"), message)
        self.refused(dlt_sync.manifest_text)

    def test_a_distribution_installed_twice_without_a_source_is_no_fault_and_every_copy_is_in_the_environment_digest(self):
        def digest(shadow: str) -> bytes:
            self.site(("acme_dlt", "1", {}, {"acme_mod": shadow}))  # the copy later on sys.path, which the import system never reaches
            self.site(("acme_dlt", "1", {}, {"acme_mod": SOURCE}))
            dlt_sync.builtin_registry()
            result = dlt_sync.environment_digest()
            self.doCleanups()
            return result

        self.assertNotEqual(digest("X = 1\n"), digest("X = 2\n"))

    def test_one_directory_reached_by_two_names_on_the_path_is_one_copy(self):
        root = self.site(("acme_dlt", "1", {"acme_fixture": "acme_mod:fixture"}, {"acme_mod": SOURCE}))
        alone = dlt_sync.environment_digest()
        alias = self.tmp_path() / "lib64"
        alias.symlink_to(root, target_is_directory=True)
        self.on_path(alias)
        self.assertEqual(list(dlt_sync.builtin_registry()).count("acme_fixture"), 1)
        self.assertEqual([copy.key for copy in dlt_sync.installed_copies()].count("acme-dlt"), 1)
        self.assertEqual(dlt_sync.environment_digest(), alone)

    def test_the_environment_digest_does_not_depend_on_where_the_copies_lie(self):
        def digest(first: str, second: str) -> bytes:
            roots, parent = {}, self.tmp_path()  # one parent, so `a` sorts before `b` whatever the temp names
            for order, text in (("a", first), ("b", second)):
                roots[order] = parent / order
                install(roots[order], "acme_dlt", "1", {}, {"acme_mod": text})
            self.on_path(roots["b"])
            self.on_path(roots["a"])
            result = dlt_sync.environment_digest()
            self.doCleanups()
            return result

        self.assertEqual(digest("X = 1\n", "X = 2\n"), digest("X = 2\n", "X = 1\n"))

    def test_a_distribution_inside_a_zip_on_the_path_is_one_copy_and_no_fault(self):
        archive = self.tmp_path() / "zipped.zip"
        with zipfile.ZipFile(archive, "w") as zipped:
            zipped.writestr("zdist-1.dist-info/METADATA", "Metadata-Version: 2.1\nName: zdist\nVersion: 1\n")
            zipped.writestr("zdist-1.dist-info/RECORD", "zdist-1.dist-info/METADATA,,\n")
        self.on_path(archive)
        self.assertEqual(sorted(dlt_sync.builtin_registry()), EXPECTED_SKILL)
        self.assertEqual([copy.name for copy in dlt_sync.installed_copies() if copy.key == "zdist"], ["zdist"])
        dlt_sync.environment_digest()

    def test_a_distribution_the_runner_cannot_place_is_still_read_through_its_own_object(self):
        self.site(("acme_dlt", "1", {"acme_fixture": "acme_mod:fixture"}, {"acme_mod": SOURCE}))
        self.addCleanup(sys.modules.pop, "acme_mod", None)
        self.monkeypatch().setattr(dlt_sync, "dist_info", lambda dist: "")  # as for a distribution with no `_path`
        module, _ = dlt_sync.load_module("builtin:acme_fixture")
        self.assertEqual(module.__name__, "acme_mod")

    def test_a_load_failure_is_unavailable_whatever_code_the_module_or_the_loader_gave_it(self):
        self.site(
            ("acme_dlt", "1", {"creds": "creds_mod:fixture", "bare": "bare_mod:nothing"},
             {"creds_mod": "import dlt_sync_support\nraise dlt_sync_support.Refusal('no credentials', None, 'credential-rejected')", "bare_mod": "X = 1"}),
        )
        for name in ("creds", "bare"):
            self.addCleanup(sys.modules.pop, f"{name}_mod", None)
        self.assertIn("no credentials", self.refused(lambda: dlt_sync.load_module("builtin:creds")))
        self.refused(lambda: dlt_sync.load_module("builtin:bare"))
        file = self.tmp_path() / "nofunc.py"
        file.write_text("X = 1\n")
        self.refused(lambda: dlt_sync.load_origin(dlt_sync.Origin("nofunc", path=file)))  # a skill file whose function is missing

    def test_a_built_in_whose_name_is_not_a_function_is_unavailable_and_a_file_source_keeps_a_ready_made_source(self):
        ready = "import dlt\n\n@dlt.source(name='ready')\ndef make(a: str = 'x'):\n    return dlt.resource([{'id': 1}], name='rows')\n\nready = make()\n"
        self.site(("acme_dlt", "1", {"ready": "ready_mod:ready", "number": "number_mod:fixture"}, {"ready_mod": ready, "number_mod": "fixture = 5"}))
        for name in ("ready", "number"):
            self.addCleanup(sys.modules.pop, f"{name}_mod", None)
            self.assertIn("names no @dlt.source function", self.refused(lambda: dlt_sync.load_module(f"builtin:{name}")))
            self.assertIn("names no @dlt.source function", self.refused(dlt_sync.manifest_text))
        file = self.tmp_path() / "readyfile.py"
        file.write_text(ready.replace("ready = make()", "readyfile = make()"))
        self.refused(lambda: dlt_sync.load_origin(dlt_sync.Origin("readyfile", path=file)))
        module, attribute = dlt_sync.load_module(f"{file}:readyfile")
        self.assertEqual(dlt_sync.source_of(module, attribute, "readyfile").name, "ready")

    def test_a_built_ins_dlt_project_is_the_working_directory_and_a_file_sources_is_its_own_directory(self):
        monkeypatch = self.monkeypatch()
        monkeypatch.setenv("DLT_PROJECT_DIR", "")  # restored with the rest of the environment
        self.site(("acme_dlt", "1", {"acme_fixture": "acme_mod:fixture"}, {"acme_mod": SOURCE}))
        self.addCleanup(sys.modules.pop, "acme_mod", None)
        work, here = self.tmp_path(), os.getcwd()
        os.chdir(work)
        self.addCleanup(os.chdir, here)
        for name in ("url", "acme_fixture"):
            dlt_sync.load_module(f"builtin:{name}")
            self.assertEqual(os.environ["DLT_PROJECT_DIR"], str(work), name)
        elsewhere = self.tmp_path() / "mine"
        elsewhere.mkdir()
        (elsewhere / "mine.py").write_text("mine = 1\n")
        dlt_sync.load_module(f"{elsewhere / 'mine.py'}:mine")
        self.assertEqual(os.environ["DLT_PROJECT_DIR"], str(elsewhere))

    def test_a_malformed_entry_points_file_in_an_unrelated_distribution_is_refused_naming_where_it_is(self):
        root = self.site(("bad_dlt", "1", {}, {}, {"entry_text": "[console_scripts]\nno_equals_sign\n"}), ("acme_dlt", "1", {"acme_fixture": "acme_mod:fixture"}, {"acme_mod": SOURCE}))
        message = self.refused(dlt_sync.builtin_registry)
        self.assertIn(str(root / "bad_dlt-1.dist-info"), message)
        self.refused(dlt_sync.manifest_text)

    def test_a_distribution_with_no_name_is_refused_naming_where_it_is(self):
        root = self.site(("nameless_dlt", "1", {}, {}, {"named": False}))
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            message = self.refused(dlt_sync.builtin_registry)
        self.assertIn(str(root / "nameless_dlt-1.dist-info"), message)
        self.assertIn("no Name", message)
        self.assertEqual([w.message for w in caught if issubclass(w.category, DeprecationWarning)], [], "`metadata['Name']` warns where `get` does not")

    def test_a_distribution_whose_record_has_no_rows_is_refused_like_one_with_none(self):
        self.site(("acme_dlt", "1", {"acme_fixture": "acme_mod:fixture"}, {"acme_mod": SOURCE}, {"empty": True}))
        self.assertIn("RECORD", self.refused(dlt_sync.builtin_registry))

    def test_a_source_module_its_distributions_record_does_not_list_is_refused_before_it_is_imported(self):
        self.site(("acme_dlt", "1", {"acme_fixture": "acme_mod:fixture"}, {"acme_mod": "raise SystemExit(7)"}, {"unlisted": True}))
        self.addCleanup(sys.modules.pop, "acme_mod", None)
        message = self.refused(lambda: dlt_sync.load_module("builtin:acme_fixture"))
        self.assertIn("RECORD", message)
        self.assertNotIn("acme_mod", sys.modules)

    def test_an_import_failure_names_its_first_line_only_and_at_most_400_characters(self):
        self.site(("acme_dlt", "1", {"acme_fixture": "acme_mod:fixture"}, {"acme_mod": "raise RuntimeError('first ' + 'x' * 1000 + '\\nsecond line')"}))
        self.addCleanup(sys.modules.pop, "acme_mod", None)
        message = self.refused(lambda: dlt_sync.load_module("builtin:acme_fixture"))
        self.assertIn("first ", message)
        self.assertNotIn("second line", message)
        self.assertLess(len(message), 700)

    def test_the_record_rows_that_count_are_the_ones_inside_the_install_and_outside_the_dist_info(self):
        root = self.site(("acme_dlt", "1", {"acme_fixture": "acme_mod:fixture"}, {"acme_mod": SOURCE}))
        dist = next(copy.dist for copy in dlt_sync.installed_copies() if copy.key == "acme-dlt")
        self.assertEqual([path for path, _ in dlt_sync.record_rows(dist)], ["acme_mod.py"])
        self.assertTrue((root / "acme_dlt-1.dist-info" / "RECORD").is_file())

    def test_the_manifest_entry_of_an_installed_source_names_its_distribution(self):
        self.site(("acme_dlt", "1.2.3", {"acme_fixture": "acme_mod:fixture"}, {"acme_mod": SOURCE}))
        self.addCleanup(sys.modules.pop, "acme_mod", None)
        entries = {entry["name"]: entry for entry in dlt_sync.builtin_manifest()["builtins"]}
        self.assertEqual(entries["acme_fixture"]["distribution"], {"name": "acme_dlt", "version": "1.2.3"})
        self.assertRegex(entries["acme_fixture"]["codeVersion"], r"^[0-9a-f]{64}$")
        self.assertNotIn("distribution", entries["url"])
