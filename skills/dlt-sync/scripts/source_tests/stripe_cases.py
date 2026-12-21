"""The Stripe source against a mock of Stripe's list API: the window it sends, and the streams it declares."""
from __future__ import annotations

import json
import time
import urllib.request

import dlt_sync
from dlt_builtin_testing import Support, builtin
from source_mocks import mock_stripe
from source_mocks.served import Dripping, Stalled

stripe_source = builtin("stripe")


def _stats(served) -> dict:
    with urllib.request.urlopen(f"{served.base}/__stats") as response:
        return json.loads(response.read())


class StripeSourceTests(Support):
    def stripe_at(self, **sizes):
        import stripe

        served = mock_stripe.serve(mock_stripe.stripe_args(**sizes))
        self.addCleanup(served.stop)
        monkeypatch = self.monkeypatch()
        monkeypatch.setenv("STRIPE_API_BASE", served.base)
        # configure() sets these process-wide on the SDK.
        for name in ("api_key", "api_base", "ca_bundle_path", "max_network_retries", "default_http_client"):
            monkeypatch.setattr(stripe, name, getattr(stripe, name))
        return served

    def test_every_stream_is_an_endpoint_of_the_sdk(self):
        import stripe

        for endpoint in stripe_source.ENDPOINTS.values():
            self.assertTrue(callable(getattr(stripe, endpoint).list), endpoint)

    def test_a_window_is_sent_as_created_gte_and_lt_and_the_rows_are_in_it(self):
        served = self.stripe_at()
        start, end = mock_stripe.END_TS - 100 * 86400, mock_stripe.END_TS + 1
        rows = list(stripe_source.pages("Charge", "sk_test_placeholder", start, end))
        query = _stats(served)["last_query"]
        self.assertEqual(query["created[gte]"], str(start))
        self.assertEqual(query["created[lt]"], str(end))
        self.assertTrue(rows)
        self.assertTrue(all(isinstance(row, dict) and start <= row["created"] < end for row in rows))

    def test_a_pull_pages_through_the_whole_window(self):
        served = self.stripe_at(charges=250)
        rows = list(stripe_source.pages("Charge", "sk_test_placeholder", mock_stripe.END_TS - 2 * mock_stripe.SPAN, mock_stripe.END_TS + 1))
        self.assertTrue(len(rows) == len({row["id"] for row in rows}) == 250)
        self.assertEqual(_stats(served)["by_path"]["/v1/charges"], 3)

    def test_no_start_sends_no_lower_bound_rather_than_created_zero(self):
        # dlt's first run reads the incremental's initial value, 0, as the start.
        for start in (None, 0):
            with self.subTest(start=start):
                served = self.stripe_at()
                list(stripe_source.pages("Customer", "sk_test_placeholder", start, mock_stripe.END_TS + 1))
                query = _stats(served)["last_query"]
                self.assertNotIn("created[gte]", query)
                self.assertNotIn("created", query)
                self.assertEqual(query["created[lt]"], str(mock_stripe.END_TS + 1))

    def test_the_streams_are_charges_merged_by_id_on_created_and_charges_full_replaced_whole(self):
        monkeypatch = self.monkeypatch()
        monkeypatch.setenv("SOURCES__KEY", "sk_test_placeholder")
        source = dlt_sync.load_source("builtin:stripe")
        self.assertEqual(sorted(source.resources), ["charges", "charges_full"])
        specs = {}
        for name in source.resources:
            facts = dlt_sync.introspect(source.resources[name])
            spec = dlt_sync.spec_from_hints(facts.table, dlt_sync.snake_case(), facts.cursor_path is not None)
            specs[name] = (spec.mode, spec.key, spec.cursor)
        self.assertEqual(specs, {"charges": ("merge", ("id",), "created"), "charges_full": ("replace", ("id",), None)})

    def test_charges_full_reads_every_charge_with_no_created_filter(self):
        served = self.stripe_at(charges=250)
        monkeypatch = self.monkeypatch()
        monkeypatch.setenv("SOURCES__KEY", "sk_test_placeholder")
        resource = dlt_sync.load_source("builtin:stripe").resources["charges_full"]
        rows = [row for page in resource for row in (page if isinstance(page, list) else [page])]
        self.assertEqual(len({row["id"] for row in rows}), len(rows))
        self.assertEqual(len(rows), 250)
        query = _stats(served)["last_query"]
        self.assertFalse([k for k in query if k.startswith("created")], query)

    def test_a_run_builds_one_http_client_however_many_times_it_configures(self):
        import stripe

        self.stripe_at()
        stripe_source.configure("sk_test_placeholder")
        first = stripe.default_http_client
        stripe_source.configure("sk_test_placeholder")
        self.assertIs(stripe.default_http_client, first)


class StripeStallTests(Support):
    """A server that stops answering, or answers an empty page for ever, cannot hold the child: no run has a bound but cancel."""

    def at(self, base: str) -> None:
        import stripe

        monkeypatch = self.monkeypatch()
        monkeypatch.setenv("STRIPE_API_BASE", base)
        for name in ("api_key", "api_base", "ca_bundle_path", "max_network_retries", "default_http_client"):
            monkeypatch.setattr(stripe, name, getattr(stripe, name))

    def test_an_empty_page_that_says_has_more_fails_the_pull_instead_of_asking_again(self):
        requests = []

        def respond(path, query, headers):
            requests.append(query)
            # A server that never stops saying more: it ends here only so a pager that does not stop is a count, not a hang.
            return 200, {}, json.dumps({"object": "list", "url": path, "data": [], "has_more": len(requests) < 6}).encode()

        self.at(self.serve(respond).base)
        with self.assertRaises(Exception) as raised:  # whether the listing is whole is unknown, so it must not end as a success
            list(stripe_source.pages("Charge", "sk_test_placeholder", None, None))
        self.assertEqual(dlt_sync.child_code(raised.exception), "source-error")
        self.assertEqual(len(requests), 1)

    def test_an_empty_page_that_says_nothing_more_ends_the_pull_whole(self):
        self.at(self.serve(lambda path, query, headers: (200, {}, json.dumps({"object": "list", "url": path, "data": [], "has_more": False}).encode())).base)
        self.assertEqual(list(stripe_source.pages("Charge", "sk_test_placeholder", None, None)), [])

    def test_a_server_that_stops_answering_fails_the_pull_at_the_read_timeout(self):
        stalled = Stalled()
        self.addCleanup(stalled.stop)
        self.at(stalled.base)
        monkeypatch = self.monkeypatch()
        monkeypatch.setattr(stripe_source, "TIMEOUT_SECONDS", 0.4)
        monkeypatch.setattr(stripe_source, "NETWORK_RETRIES", 0)
        import stripe

        started = time.monotonic()
        with self.assertRaises(Exception) as raised:
            list(stripe_source.pages("Charge", "sk_test_placeholder", None, None))
        self.assertLess(time.monotonic() - started, 10)
        causes = []
        cause = raised.exception
        while cause is not None:
            causes.append(cause)
            cause = cause.__cause__
        self.assertTrue(any(isinstance(cause, stripe.APIConnectionError) for cause in causes), causes)
        self.assertEqual(dlt_sync.child_code(raised.exception), "source-error")  # the range fails as the existing source error, and the host backs off

    def test_a_slow_server_that_keeps_answering_is_not_cut_off(self):
        page = json.dumps({"object": "list", "url": "/v1/charges", "data": [{"id": "ch_1", "created": 1}], "has_more": False}).encode()
        slow = Dripping(page, 0.01)
        self.addCleanup(slow.stop)
        self.at(slow.base)
        monkeypatch = self.monkeypatch()
        # The whole answer takes longer than the timeout; no gap in it does.
        monkeypatch.setattr(stripe_source, "TIMEOUT_SECONDS", 0.5)
        monkeypatch.setattr(stripe_source, "NETWORK_RETRIES", 0)
        started = time.monotonic()
        rows = list(stripe_source.pages("Charge", "sk_test_placeholder", None, None))
        self.assertEqual([row["id"] for row in rows], ["ch_1"])
        self.assertGreater(time.monotonic() - started, 0.5)
