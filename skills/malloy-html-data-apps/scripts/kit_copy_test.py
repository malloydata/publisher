# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT
"""The FeederWatch example app carries this skill's kit unchanged. An older copy there fails the documented ?check=1.
To bring it up to date, from the repository root:
rm -rf examples/feederwatch/public/kit && cp -R skills/malloy-html-data-apps/assets/data-app/kit examples/feederwatch/public/kit
"""
import filecmp
import os
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
KIT = os.path.join(HERE, "..", "assets", "data-app", "kit")
COPY = os.path.join(HERE, "..", "..", "..", "examples", "feederwatch", "public", "kit")


def differences(a, b, at=""):
    """Every path that is only on one side or differs, relative to the kit."""
    cmp = filecmp.dircmp(a, b)
    out = [os.path.join(at, n) for n in cmp.left_only + cmp.right_only + cmp.common_funny + cmp.funny_files]
    _, mismatch, errors = filecmp.cmpfiles(a, b, cmp.common_files, shallow=False)
    out += [os.path.join(at, n) for n in mismatch + errors]
    for d in cmp.common_dirs:
        out += differences(os.path.join(a, d), os.path.join(b, d), os.path.join(at, d))
    return out


class KitCopyTest(unittest.TestCase):
    @unittest.skipUnless(os.path.isdir(COPY), "no examples/feederwatch in this tree")
    def test_the_feederwatch_app_carries_this_kit(self):
        self.assertEqual(differences(KIT, COPY), [], "examples/feederwatch/public/kit differs from the skill's kit: copy it again")


class DifferencesTest(unittest.TestCase):
    def test_a_file_replaced_by_a_directory_is_a_difference(self):
        with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b:
            open(os.path.join(a, "core.js"), "w").close()
            os.mkdir(os.path.join(b, "core.js"))
            self.assertEqual(differences(a, b), ["core.js"])

    def test_the_copy_command_is_one_line(self):
        line = next(l for l in __doc__.splitlines() if "cp -R" in l)
        self.assertTrue(line.rstrip().endswith("examples/feederwatch/public/kit"), line)


if __name__ == "__main__":
    unittest.main()
