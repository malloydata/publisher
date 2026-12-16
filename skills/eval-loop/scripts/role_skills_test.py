"""Each role's skills resolve without manifests/ beside the skills.

A tool that installs only skill folders (into .claude/skills/, say) ships no
manifests/ directory, and the harness read the answerer's skills from there.
role_skills.json carries the role lists with the scripts; these tests keep it
equal to the manifest it came from, and run the resolution from a copy of the
skills with no manifests/ anywhere near it.
"""
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import agent_harness  # noqa: E402


class RoleSkillsTest(unittest.TestCase):
    def test_the_shipped_lists_equal_the_manifest(self):
        manifest = agent_harness.HERE_REPO / "manifests" / "publisher-local.json"
        if not manifest.is_file():
            self.skipTest("no manifests/ in this checkout")
        self.assertEqual(agent_harness.shipped_role_skills(),
                         agent_harness.role_skills_from_manifest(agent_harness.HERE_REPO),
                         "role_skills.json is stale. Fix: python3 agent_harness.py --write-role-skills")

    def test_a_folder_only_install_resolves_each_role_and_keeps_the_answerer_blind(self):
        tmp = pathlib.Path(tempfile.mkdtemp())
        try:
            skills = tmp / "project" / ".claude" / "skills"
            shutil.copytree(agent_harness.HERE_SKILLS, skills,
                            ignore=shutil.ignore_patterns("__pycache__"))
            # A package that keeps its malloy-* skills in publisher-skills/
            # beside skills/ installs them there too (agent_harness.skills_roots).
            beside = agent_harness.HERE_SKILLS.parent / "publisher-skills"
            if beside.is_dir():
                shutil.copytree(beside, skills.parent / "publisher-skills",
                                ignore=shutil.ignore_patterns("__pycache__"))
            self.assertFalse(any(p.name == "manifests" for p in tmp.rglob("manifests")))
            probe = (
                "import json, pathlib, shutil, agent_harness as h\n"
                "out = {}\n"
                "for role in ('analysis', 'modeling'):\n"
                "    m = h.default_manifest(role, h.HERE_REPO)\n"
                "    names = h.manifest_skills(m, h.HERE_REPO)\n"
                "    work = h.build_workspace(names, h.skills_roots(), None)\n"
                "    out[role] = {'manifest': m, 'skills': names,\n"
                "                 'installed': sorted(p.name for p in (work / '.claude' / 'skills').iterdir())}\n"
                "    shutil.rmtree(work)\n"
                "print(json.dumps(out))\n")
            r = subprocess.run([sys.executable, "-B", "-c", probe],
                               cwd=skills / "eval-loop" / "scripts", capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, r.stderr)
            got = json.loads(r.stdout.strip().splitlines()[-1])
            shipped = agent_harness.shipped_role_skills()
            for role in ("analysis", "modeling"):
                self.assertEqual(got[role]["manifest"], f"publisher-local#{role}")
                self.assertEqual(got[role]["skills"], shipped[f"publisher-local#{role}"])
                self.assertTrue(set(got[role]["skills"]) <= set(got[role]["installed"]))
            # The answerer holds its role's skills and never an eval skill.
            self.assertFalse([n for n in got["analysis"]["installed"] if n.startswith("eval-")],
                             got["analysis"]["installed"])
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
