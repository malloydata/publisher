"""Every built-in stream through the child's lossless conversion: `check` plans, stages and type-checks each stream under the types it infers for the data (what an author declares), and none may fail type-mismatch.

The upstreams are mocks: a recorded page of each GitHub stream (scrubbed), and hand-written data for Stripe, GitHub's other shapes and every url format, carrying the shapes a real API returns that a minimal mock leaves out.
"""
from __future__ import annotations

import io
import json
import re
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
from dlt.common.data_types import coerce_value, py_type_to_sc_type

import dlt_sync
from dlt_builtin_testing import SCRIPTS, Support
from dlt_check_test import DIRECT, SERVED_FILE, run_check, scratch_dirs
from source_mocks import mock_github, mock_stripe
from source_tests.url_cases import DURATIONS_THAT_ARE_REFUSED, DURATIONS_THAT_CONVERT

MISMATCH = "type-mismatch"
CHARGES = 40
STRIPE_WINDOW = ("--start", "2025-01-01T00:00:00Z", "--end", "2026-01-02T00:00:00Z")


class Checked:
    """What `check` printed: its exit code, and each stream's inferred types."""

    def __init__(self, code: int, out: str, err: str) -> None:
        self.code, self.out, self.err = code, out, err

    def types(self, stream: str) -> dict[str, str]:
        (line,) = re.findall(rf"^stream {stream}: types (.*)$", self.out, re.M)
        return {name: kind for name, kind in (pair.rsplit(" ", 1) for pair in line.split(", "))}


class BuiltinConversionTests(Support):
    def check(self, target: str, *flags: str, bootstrap: str = DIRECT, **env: str) -> Checked:
        # The upstreams are mocks on loopback, which only `--network any` reaches.
        return Checked(*run_check(scratch_dirs(self.tmp_path()), (target, "--network", "any", *flags), bootstrap, env))

    def assert_clean(self, checked: Checked) -> None:
        self.assertEqual(checked.code, 0, checked.out + checked.err)
        self.assertNotIn("error:", checked.err)
        self.assertNotIn(MISMATCH, checked.out + checked.err)

    # --- stripe

    def test_every_charge_field_converts_under_the_types_check_infers_for_both_stripe_streams(self):
        served = mock_stripe.serve(mock_stripe.stripe_args(charges=CHARGES, edits=STRIPE_EDITS))
        self.addCleanup(served.stop)
        checked = self.check("builtin:stripe", *STRIPE_WINDOW, STRIPE_API_BASE=served.base, SOURCES__KEY="sk_test_placeholder")
        self.assert_clean(checked)
        for stream in ("charges", "charges_full"):
            self.assertEqual(checked.types(stream), STRIPE_TYPES, stream)
        self.assertRegex(checked.out, rf"(?s)stream charges_full: replace.*?range 0 .*: {CHARGES} rows")

    def test_stripes_epoch_created_is_a_number_and_declaring_it_a_timestamp_is_refused(self):
        served = mock_stripe.serve(mock_stripe.stripe_args(charges=CHARGES, edits=STRIPE_EDITS))
        self.addCleanup(served.stop)
        env = {"STRIPE_API_BASE": served.base, "SOURCES__KEY": "sk_test_placeholder"}
        refused = self.check("builtin:stripe", *STRIPE_WINDOW, "--streams", "charges_full", "--type", "charges_full.created=timestamptz", **env)
        self.assertEqual(refused.code, 1)
        self.assertIn(f"stream charges_full: {MISMATCH}", refused.err)
        self.assertIn("a int is not a timestamptz", refused.out + refused.err)

    # --- github

    def test_every_github_stream_converts_nested_objects_nulls_and_zoned_timestamps(self):
        served = mock_github.serve(GITHUB_ROWS)
        self.addCleanup(served.stop)
        window = ("--start", "2023-12-01T00:00:00Z", "--end", "2024-04-01T00:00:00Z")
        checked = self.check("builtin:github", *window, GITHUB_API_BASE=served.base, SOURCES__OWNER="octo", SOURCES__REPO="cat")
        self.assert_clean(checked)
        for stream, expected in GITHUB_TYPES.items():
            self.maxDiff = None
            self.assertEqual(checked.types(stream), expected, stream)

    def test_the_ids_of_the_github_fixtures_are_past_2_pow_31_as_the_apis_are(self):
        self.assertGreater(min(r["id"] for key in ("issues", "pulls") for r in RECORDED_GITHUB[key]), 2**31)
        self.assertGreater(min(r["id"] for key in ("issues", "pulls") for r in GITHUB_ROWS[key]), 2**31)

    def test_a_recorded_page_of_each_github_stream_converts_under_the_types_check_infers(self):
        served = mock_github.serve(RECORDED_GITHUB)
        self.addCleanup(served.stop)
        window = ("--start", "2025-10-01T00:00:00Z", "--end", "2026-12-13T00:00:00Z")
        checked = self.check("builtin:github", *window, GITHUB_API_BASE=served.base, SOURCES__OWNER="octo", SOURCES__REPO="cat")
        self.assert_clean(checked)
        self.maxDiff = None
        for stream, expected in RECORDED_GITHUB_TYPES.items():
            self.assertEqual(checked.types(stream), expected, stream)

    # --- url

    def url_check(self, fmt: str, body: bytes, *flags: str, **settings: str) -> Checked:
        path = self.tmp_path() / "fixture"
        path.write_bytes(body)
        return self.check("builtin:url", *flags, bootstrap=SERVED_FILE, URL_FIXTURE=str(path), SOURCES__URL="https://example.test/data", SOURCES__FORMAT=fmt, **settings)

    def test_a_csv_converts_under_the_types_check_infers_and_an_id_a_double_cannot_hold_is_text(self):
        body = (
            b"id,name,amount,active,joined,seen,seen_zoned,account,zip,blank\n"
            b"1,ann,1.5,true,2024-01-02,2024-01-02 03:04:05,2024-01-02T03:04:05+02:00,9007199254740993,00501,\n"
            b"2,,2,false,2024-01-03,2024-01-03 04:05:06,2024-01-03T04:05:06Z,12,00601,\n"
        )
        checked = self.url_check("csv", body)
        self.assert_clean(checked)
        self.assertEqual(checked.types("file"), {"id": "number", "name": "string", "amount": "number", "active": "boolean", "joined": "date", "seen": "timestamptz", "seen_zoned": "timestamptz", "account": "string", "zip": "string"})

    def test_a_number_a_double_would_round_is_text_to_check_and_refused_when_declared_a_number(self):
        for fmt, body in (
            ("csv", b"id,amount\n1,1.5\n2,0.1000000000000000055511151231257827\n"),
            ("json", b'{"id": 1, "amount": 1.5}\n{"id": 2, "amount": 0.1000000000000000055511151231257827}\n'),
        ):
            checked = self.url_check(fmt, body)
            self.assert_clean(checked)
            self.assertEqual(checked.types("file"), {"id": "number", "amount": "string"}, fmt)
            refused = self.url_check(fmt, body, "--type", "file.amount=number")
            self.assertEqual(refused.code, 1, fmt)
            self.assertIn(f"stream file: {MISMATCH}", refused.err)
            self.assertIn("a number that a double cannot hold exactly", refused.out + refused.err)

    def test_json_converts_under_the_types_check_infers_as_an_array_and_as_lines(self):
        rows = [
            {"id": 9007199254740993, "n": 1, "x": 1.5, "name": "ann", "active": True, "day": "2024-01-02", "meta": {"k": [1, 2]}, "tags": ["a"], "none": None},
            {"id": 12, "n": 2, "x": 2, "name": None, "active": False, "day": None, "meta": None, "tags": [], "none": None},
        ]
        for label, body in (("array", json.dumps(rows)), ("lines", "\n".join(json.dumps(r) for r in rows))):
            checked = self.url_check("json", body.encode())
            self.assert_clean(checked)
            self.assertEqual(
                checked.types("file"),
                {"id": "string", "n": "number", "x": "number", "name": "string", "active": "boolean", "day": "string", "meta": "string", "tags": "string"},
                label,
            )

    def test_an_xlsx_converts_numbers_booleans_dates_times_and_blank_cells(self):
        book = openpyxl.Workbook()
        book.active.append(["id", "name", "amount", "active", "joined", "seen", "at", "blank"])
        book.active.append([1, "ann", 1.5, True, date(2024, 1, 2), datetime(2024, 1, 2, 3, 4, 5), time(1, 2, 3), None])
        book.active.append([2, None, 2, False, date(2024, 1, 3), datetime(2024, 1, 3, 4, 5, 6, 500000), time(4, 5, 6), None])
        out = io.BytesIO()
        book.save(out)
        checked = self.url_check("xlsx", out.getvalue())
        self.assert_clean(checked)
        self.assertEqual(
            checked.types("file"),
            {"id": "number", "name": "string", "amount": "number", "active": "boolean", "joined": "timestamptz", "seen": "timestamptz", "at": "string"},
        )

    def parquet(self, **columns: pa.Array) -> bytes:
        out = io.BytesIO()
        pq.write_table(pa.table(columns), out)
        return out.getvalue()

    def test_a_parquet_of_every_arrow_type_converts_under_the_types_check_infers(self):
        utc = timezone.utc
        body = self.parquet(
            i8=pa.array([1, None], pa.int8()),
            i64=pa.array([5, 6], pa.int64()),
            f32=pa.array([1.5, 2.25], pa.float32()),
            f64=pa.array([0.1, 2.0], pa.float64()),
            price=pa.array([Decimal("19.99"), Decimal("1.00")], pa.decimal128(12, 2)),
            active=pa.array([True, None]),
            name=pa.array(["a", None]),
            wide=pa.array(["a", "b"], pa.large_string()),
            day32=pa.array([date(2024, 1, 2), None], pa.date32()),
            day64=pa.array([date(2024, 1, 2), date(2024, 1, 3)], pa.date64()),
            ts_s=pa.array([datetime(2024, 1, 2, 3, 4, 5), None], pa.timestamp("s")),
            ts_ns=pa.array([datetime(2024, 1, 2, 3, 4, 5), None], pa.timestamp("ns")),
            ts_utc=pa.array([datetime(2024, 1, 2, 3, 4, 5, 123456, tzinfo=utc), None], pa.timestamp("us", "UTC")),
            ts_ny=pa.array([datetime(2024, 1, 2, 3, 4, 5, tzinfo=utc), None], pa.timestamp("ns", "America/New_York")),
            at=pa.array([time(1, 2, 3), None], pa.time32("s")),
            raw=pa.array([b"ab", None], pa.binary()),
            tags=pa.array([[1, 2], None], pa.list_(pa.int64())),
            meta=pa.array([{"a": 1}, None], pa.struct([("a", pa.int64())])),
            attrs=pa.array([[("k", 1)], None], pa.map_(pa.string(), pa.int64())),
            kind=pa.array(["x", "y"]).dictionary_encode(),
            never=pa.array([None, None], pa.null()),
        )
        checked = self.url_check("parquet", body)
        self.assert_clean(checked)
        self.assertEqual(
            checked.types("file"),
            {
                "i8": "number", "i64": "number", "f32": "number", "f64": "number", "price": "number", "active": "boolean", "name": "string", "wide": "string",
                "day32": "date", "day64": "date", "ts_s": "timestamptz", "ts_ns": "timestamptz", "ts_utc": "timestamptz", "ts_ny": "timestamptz", "at": "string",
                "raw": "string", "tags": "string", "meta": "string", "attrs": "string", "kind": "string",
            },
        )

    def test_a_duration_column_is_a_number_of_seconds_under_check_for_parquet_in_every_unit_and_for_xlsx(self):
        body = self.parquet(**{f"dur_{unit}": pa.array([1500, None], pa.duration(unit)) for unit in ("s", "ms", "us", "ns")})
        checked = self.url_check("parquet", body)
        self.assert_clean(checked)
        self.assertEqual(checked.types("file"), {f"dur_{unit}": "number" for unit in ("s", "ms", "us", "ns")})
        book = openpyxl.Workbook()
        book.active.append(["id", "took"])
        book.active.append([1, timedelta(hours=1, minutes=2, seconds=3)])
        book.active.append([2, None])
        out = io.BytesIO()
        book.save(out)
        checked = self.url_check("xlsx", out.getvalue())
        self.assert_clean(checked)
        self.assertEqual(checked.types("file"), {"id": "number", "took": "number"})

    def test_a_duration_whose_shortest_decimal_is_the_value_in_the_file_passes_check_and_any_other_is_refused_with_its_fix(self):
        for unit, ticks in DURATIONS_THAT_CONVERT:
            with self.subTest(unit=unit, ticks=ticks):
                checked = self.url_check("parquet", self.parquet(took=pa.array([ticks], pa.duration(unit))))
                self.assert_clean(checked)
                self.assertEqual(checked.types("file"), {"took": "number"})
        book = openpyxl.Workbook()
        book.active.append(["id", "took"])
        book.active.append([1, timedelta(days=3, hours=1, minutes=2, seconds=3, microseconds=5)])
        out = io.BytesIO()
        book.save(out)
        self.assert_clean(self.url_check("xlsx", out.getvalue()))
        for unit, ticks in DURATIONS_THAT_ARE_REFUSED:
            with self.subTest(unit=unit, ticks=ticks):
                refused = self.url_check("parquet", self.parquet(n=pa.array([1], pa.int8()), took=pa.array([ticks], pa.duration(unit))))
                self.assertEqual(refused.code, 1)
                self.assertIn("column 'took' holds a duration", refused.out + refused.err)
                self.assertIn("fix: store the column in the file as text, or as a whole number of seconds, milliseconds or microseconds", refused.err)
                self.assertNotIn("run again", refused.err)

    def test_a_parquet_column_a_double_cannot_hold_is_refused_and_declared_string_it_converts(self):
        body = self.parquet(
            id=pa.array([9007199254740993, 1], pa.int64()),
            wide_id=pa.array([2**63 + 5, 1], pa.uint64()),
            amount=pa.array([Decimal("12345678901234567890.12"), Decimal("1")], pa.decimal128(38, 2)),
        )
        refused = self.url_check("parquet", body)
        self.assertEqual(refused.code, 1)
        self.assertIn(MISMATCH, refused.err)
        declared = self.url_check("parquet", body, "--type", "file.id=string", "--type", "file.wide_id=string", "--type", "file.amount=string")
        self.assert_clean(declared)


def _charge(**fields) -> dict:
    """The fields of a charge the API returns (API version 2022-11-15) other than its `id` and `created`, each null unless given."""
    nulls = (
        "application application_fee application_fee_amount balance_transaction customer description destination dispute failure_balance_transaction failure_code failure_message "
        "invoice on_behalf_of order payment_intent payment_method receipt_email receipt_number review shipping source source_transfer statement_descriptor "
        "statement_descriptor_suffix transfer_data transfer_group transfer"
    ).split()
    return {
        "object": "charge", "amount": 0, "amount_captured": 0, "amount_refunded": 0, **dict.fromkeys(nulls), "billing_details": {}, "calculated_statement_descriptor": None,
        "captured": False, "currency": "usd", "disputed": False, "fraud_details": {}, "livemode": False, "metadata": {}, "outcome": None, "paid": False,
        "payment_method_details": None, "receipt_url": None, "refunded": False, "refunds": {"object": "list", "data": [], "has_more": False, "url": "/v1/charges/ch_x/refunds"},
        "status": "pending", **fields,
    }


# Charges at indexes 0 to 2 of the mock carry these instead of the generated fields.
STRIPE_EDITS = dict(enumerate([
    # Every nullable field set: ids as strings, minor-unit money as integers, epoch seconds, an expandable that came back as an object, and non-ASCII text.
    _charge(
        amount=99_999_999, amount_captured=99_999_999, amount_refunded=500, application="ca_1", application_fee="fee_1", application_fee_amount=1_234,
        balance_transaction="txn_1", customer="cus_1", description="Café ☕ \"quoted\" \\ order", destination="acct_2", dispute="dp_1", disputed=True, failure_balance_transaction="txn_2",
        failure_code="card_declined", failure_message="declined", invoice="in_1", on_behalf_of="acct_3", order="or_1", payment_intent="pi_1", payment_method="pm_1", receipt_email="a@b.c",
        receipt_number="1234-5678", review="prv_1", shipping={"address": {"city": "Zürich", "line2": None}, "name": "Ann", "phone": None}, source={"id": "card_1", "object": "card", "exp_year": 2030},
        source_transfer="tr_1", statement_descriptor="ACME", statement_descriptor_suffix="X", transfer_data={"destination": "acct_2", "amount": None}, transfer_group="grp", transfer="tr_2",
        billing_details={"address": {"city": "Austin", "country": "US"}, "email": "a@b.c", "name": "Ann", "phone": None}, calculated_statement_descriptor="ACME", captured=True,
        fraud_details={"stripe_report": "fraudulent"}, livemode=True, metadata={"order_id": "6735", "sku": "pro-1", "empty": "", "nested": {"a": [1, 2.5, None]}},
        outcome={"network_status": "approved_by_network", "reason": None, "risk_level": "normal", "risk_score": 12, "type": "authorized"}, paid=True, refunded=False,
        payment_method_details={"card": {"brand": "visa", "checks": {"cvc_check": "pass"}, "exp_month": 12, "exp_year": 2030, "last4": "4242", "wallet": None}, "type": "card"},
        receipt_url="https://pay.stripe.com/receipts/x", refunds={"object": "list", "data": [{"id": "re_1", "amount": 500, "created": 1_750_000_100}], "has_more": False, "url": "/v1/charges/ch_full/refunds"},
        status="succeeded",
    ),
    _charge(),
    _charge(amount=1, amount_captured=1, status="failed", failure_code="expired_card", paid=False),
]))
STRIPE_TYPES = {
    "id": "string", "object": "string", "amount": "number", "amount_captured": "number", "amount_refunded": "number", "application": "string", "application_fee": "string",
    "application_fee_amount": "number", "balance_transaction": "string", "billing_details": "string", "calculated_statement_descriptor": "string", "captured": "boolean", "created": "number",
    "currency": "string", "customer": "string", "description": "string", "destination": "string", "dispute": "string", "disputed": "boolean", "failure_balance_transaction": "string",
    "failure_code": "string", "failure_message": "string", "fraud_details": "string", "invoice": "string", "livemode": "boolean", "metadata": "string", "on_behalf_of": "string", "order": "string",
    "outcome": "string", "paid": "boolean", "payment_intent": "string", "payment_method": "string", "payment_method_details": "string", "receipt_email": "string", "receipt_number": "string",
    "receipt_url": "string", "refunded": "boolean", "refunds": "string", "review": "string", "shipping": "string", "source": "string", "source_transfer": "string", "statement_descriptor": "string",
    "statement_descriptor_suffix": "string", "status": "string", "transfer_data": "string", "transfer_group": "string", "transfer": "string",
}

# One page per stream read unauthenticated from a public repository through the built-in's own paging (the issues listing's first page held no issue, so it is the fifth,
# the first page that did), then scrubbed: every login, name, email, url, branch and free text is a placeholder of the same type, with types, nulls, timestamps and numbers kept.
RECORDED_GITHUB = json.loads((SCRIPTS / "source_mocks" / "recorded_github.json").read_text(encoding="utf-8"))
RECORDED_GITHUB_TYPES: dict[str, dict[str, str]] = {
    "issues": {
        "assignee": "string", "assignees": "string", "author_association": "string", "body": "string", "closed_at": "timestamptz", "closed_by": "string", "comments":
        "number", "comments_url": "string", "created_at": "timestamptz", "events_url": "string", "html_url": "string", "id": "number", "issue_dependencies_summary":
        "string", "issue_field_values": "string", "labels": "string", "labels_url": "string", "locked": "boolean", "node_id": "string", "number": "number", "reactions":
        "string", "repository_url": "string", "state": "string", "state_reason": "string", "sub_issues_summary": "string", "timeline_url": "string", "title": "string",
        "updated_at": "timestamptz", "url": "string", "user": "string",
    },
    "pull_requests": {
        "_links": "string", "assignees": "string", "author_association": "string", "base": "string", "body": "string", "closed_at": "timestamptz", "comments_url":
        "string", "commits_url": "string", "created_at": "timestamptz", "diff_url": "string", "draft": "boolean", "head": "string", "html_url": "string", "id": "number",
        "issue_url": "string", "labels": "string", "locked": "boolean", "merge_commit_sha": "string", "merged_at": "timestamptz", "node_id": "string", "number": "number",
        "patch_url": "string", "requested_reviewers": "string", "requested_teams": "string", "review_comment_url": "string", "review_comments_url": "string", "state":
        "string", "statuses_url": "string", "title": "string", "updated_at": "timestamptz", "url": "string", "user": "string",
    },
    "commits": {
        "author": "string", "comments_url": "string", "commit": "string", "committed_at": "timestamptz", "committer": "string", "html_url": "string", "node_id": "string",
        "parents": "string", "sha": "string", "url": "string",
    },
}

USER = {"login": "octocat", "id": 583_231, "node_id": "MDQ6VXNlcjU4MzIzMQ==", "type": "User", "site_admin": False}


def _stamp(day: int, hour: int = 10, zone: str = "Z") -> str:
    return f"2024-01-{day:02d}T{hour:02d}:00:00{zone}"


def _issue(i: int, **fields) -> dict:
    return {
        "id": 3_900_000_000 + i, "node_id": f"I_{i}", "number": i, "title": "2024-01-05" if i == 1 else "12345" if i == 2 else f"Bug {i} — ünïcode", "user": USER, "state": "open", "locked": False,
        "labels": [{"id": 208_045_946, "name": "bug", "color": "d73a4a", "default": True}], "assignee": None, "assignees": [], "milestone": None, "comments": i, "created_at": _stamp(i, 9, "-07:00"),
        "updated_at": _stamp(i), "closed_at": None, "author_association": "OWNER", "active_lock_reason": None, "body": None, "reactions": {"total_count": 2, "+1": 2, "-1": 0},
        "state_reason": None, "draft": False, **fields,
    }


def _pull(i: int, **fields) -> dict:
    return {
        **_issue(i, id=3_800_000_000 + i), "merged_at": None, "merge_commit_sha": None, "head": {"ref": "feature", "sha": "a" * 40, "repo": {"id": 1}}, "base": {"ref": "main"},
        "_links": {"self": {"href": "https://api.github.com/x"}}, "auto_merge": None, "requested_reviewers": [], **fields,
    }


def _commit(i: int, **fields) -> dict:
    return {
        "sha": f"{i:040x}", "node_id": f"C_{i}", "url": "https://api.github.com/x", "html_url": "https://github.com/x", "parents": [{"sha": "b" * 40}], "committer": USER,
        "author": None if i % 2 else USER,
        "commit": {"author": {"name": "Ann", "email": "a@b.c", "date": _stamp(i, 3)}, "committer": {"name": "Ann", "email": "a@b.c", "date": _stamp(i, 3, "-07:00")}, "message": "fix: ünï",
                   "tree": {"sha": "c" * 40}, "comment_count": 0, "verification": {"verified": False, "reason": "unsigned", "signature": None, "payload": None}},
        **fields,
    }


GITHUB_ROWS = {
    "issues": [
        _issue(1, state="closed", closed_at=_stamp(20, 8, "+02:00"), body="text", assignee=USER, assignees=[USER], milestone={"id": 2**53 - 1, "title": "v1", "due_on": None, "open_issues": 3}),
        _issue(2),
        _issue(3, draft=True, state_reason="completed"),
        {**_issue(4), "pull_request": {"url": "https://api.github.com/x"}},
    ],
    "pulls": [
        _pull(10, state="closed", closed_at=_stamp(20), merged_at=_stamp(20, 9, "+05:30"), merge_commit_sha="d" * 40, body="text", assignee=USER, milestone={"id": 7, "title": "v1"}, state_reason="completed"),
        _pull(11, draft=True),
        _pull(12),
    ],
    "commits": [_commit(i) for i in range(1, 6)],
}
_ISSUE_TYPES = {
    "id": "number", "node_id": "string", "number": "number", "title": "string", "user": "string", "state": "string", "locked": "boolean", "labels": "string", "assignee": "string",
    "assignees": "string", "milestone": "string", "comments": "number", "created_at": "timestamptz", "updated_at": "timestamptz", "closed_at": "timestamptz", "author_association": "string",
    "body": "string", "reactions": "string", "state_reason": "string", "draft": "boolean",
}
GITHUB_TYPES = {
    "issues": _ISSUE_TYPES,
    "pull_requests": {**_ISSUE_TYPES, "merged_at": "timestamptz", "merge_commit_sha": "string", "head": "string", "base": "string", "_links": "string", "requested_reviewers": "string"},
    "commits": {"sha": "string", "node_id": "string", "url": "string", "html_url": "string", "parents": "string", "committer": "string", "author": "string", "commit": "string", "committed_at": "timestamptz"},
}


# (name, declared type, input, what dlt's own coercion of a dict item makes of it, what the child refuses it as)
COERCIONS = [
    ("an integer is a boolean", "boolean", 5, True, "a int is not a boolean"),
    ("zero is a boolean", "boolean", 0, False, "a int is not a boolean"),
    ("a float is a boolean", "boolean", 1.5, True, "a float is not a boolean"),
    ("text is a boolean", "boolean", "yes", True, "a str is not a boolean"),
    ("a decimal is a boolean", "boolean", Decimal(1), True, "a Decimal is not a boolean"),
    ("an integer past 2**53 is rounded", "number", 2**53 + 1, 9007199254740992.0, "an integer past 2**53 has no exact double"),
    ("a numeric string past 2**53 is rounded", "number", "9007199254740993", 9007199254740992.0, "an integer past 2**53 has no exact double"),
    ("a decimal a double cannot hold is rounded", "number", Decimal("0.1000000000000000055511151231257827"), 0.1, "a number that a double cannot hold exactly"),
    ("a decimal past a double's range is infinity", "number", Decimal("1E+400"), float("inf"), "an integer past 2**53 has no exact double"),
    ("a timestamp with a time of day is a date", "date", datetime(2024, 1, 2, 5), date(2024, 1, 2), "a timestamp with a time of day is not a date"),
    ("an integer is a date", "date", 5, date(1970, 1, 1), "a int is not a date"),
    ("text is a date", "date", "2024-01-02", date(2024, 1, 2), "a str is not a date"),
    ("epoch seconds are a timestamp", "timestamp", 1_700_000_000, datetime(2023, 11, 14, 22, 13, 20, tzinfo=timezone.utc), "a int is not a timestamp"),
    ("epoch seconds are a timestamptz", "timestamptz", 1_700_000_000, datetime(2023, 11, 14, 22, 13, 20, tzinfo=timezone.utc), "a int is not a timestamptz"),
    ("text is a timestamp", "timestamp", "2024-01-02T05:00:00", datetime(2024, 1, 2, 5), "a str is not a timestamp"),
    ("a date is a timestamp", "timestamp", date(2024, 1, 2), datetime(2024, 1, 2), "a date is not a timestamp"),
]


class CoercionTableTests(Support):
    """The coercions dlt's own path allows that the child refuses: the table in the PR description, one row each."""

    def test_each_coercion_dlt_makes_is_refused_by_the_child_for_dict_items_and_arrow_columns_alike(self):
        for name, kind, value, made, refusal in COERCIONS:
            with self.subTest(name):
                dlt_type = dlt_sync.TYPE_HINTS[kind]["data_type"]
                self.assertEqual(coerce_value(dlt_type, py_type_to_sc_type(type(value)), value), made)
                with self.assertRaises(dlt_sync.Refusal) as refused:
                    dlt_sync.convert_value(value, kind)
                self.assertEqual((refused.exception.code, str(refused.exception)), ("type-mismatch", refusal))
                if value == Decimal("1E+400"):  # no Arrow decimal is that wide
                    continue
                with self.assertRaises(dlt_sync.Refusal) as refused:
                    dlt_sync.convert_column(pa.array([value]), kind, "x")
                self.assertEqual(refused.exception.code, "type-mismatch")

    def test_a_duration_is_neither_coerced_by_dlt_nor_accepted_by_the_child(self):
        value = timedelta(seconds=90)
        with self.assertRaises(TypeError):
            coerce_value("double", py_type_to_sc_type(type(value)), value)
        with self.assertRaises(dlt_sync.Refusal) as refused:
            dlt_sync.convert_value(value, "number")
        self.assertEqual((refused.exception.code, str(refused.exception)), ("type-mismatch", "a timedelta is not a number"))
        with self.assertRaises(dlt_sync.Refusal) as refused:
            dlt_sync.convert_column(pa.array([value]), "number", "x")
        self.assertEqual(refused.exception.code, "type-mismatch")
