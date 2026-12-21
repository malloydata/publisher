#!/usr/bin/env python3
"""The built-in sources (`sources/`: Stripe, GitHub, URL) against small mocks of their upstreams, under the script's pins.
The cases live in `source_tests/`; where the pins are not installed this file has none and says so.

    uv run --with dlt==1.33.0 --with pyarrow==26.0.1 --with stripe==15.6.2 --with requests==2.34.2 --with openpyxl==3.1.5 \\
        --with defusedxml==0.7.1 --with pendulum==3.3.0 python -m unittest dlt_builtin_sources_test
"""
import os
import unittest

from dlt_builtin_testing import AT_PINS, PIN_MODULES

if AT_PINS:
    from source_tests.conversion_cases import BuiltinConversionTests, CoercionTableTests  # noqa: F401
    from source_tests.github_cases import GithubSourceTests, GithubStallTests  # noqa: F401
    from source_tests.manifest_cases import ManifestAgainstTests, ManifestTests  # noqa: F401
    from source_tests.registry_cases import RegistryTests  # noqa: F401
    from source_tests.stripe_cases import StripeSourceTests, StripeStallTests  # noqa: F401
    from source_tests.url_cases import UrlSourceTests  # noqa: F401


@unittest.skipUnless(AT_PINS, "needs the script's pins: " + ", ".join(PIN_MODULES))
class PinsTests(unittest.TestCase):
    def test_the_pins_are_installed(self):
        self.assertTrue(AT_PINS)


@unittest.skipUnless(os.environ.get("DLT_CONTRACT_REQUIRED") == "1", "CI sets DLT_CONTRACT_REQUIRED=1, so that skipping the rest is a failure")
class RequiredTests(unittest.TestCase):
    def test_the_source_tests_can_run(self):
        self.assertTrue(AT_PINS, "the pins in the script's header must be importable")


if __name__ == "__main__":
    unittest.main()
