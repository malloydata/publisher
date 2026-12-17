"""Stripe through the vendored dlt `stripe_analytics` source (patched once, in its pager; see vendor/NOTICE). Two streams read charges:

    charges       merge, keyed by `id` and windowed on `created`: new charges, each once
    charges_full  replace, keyed by `id` for the host's guard on deletes: every charge, no window, so the refunds and disputes that change a charge later are seen

An author picks one by its handle (`stripe.charges` or `stripe.charges_full`); neither is a mode the model sets.

    secrets: key          the Stripe API key, ideally a restricted read-only one
"""
from __future__ import annotations

import os
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import dlt

# The vendored package is imported by its own name, so this file's own name never hides the `stripe` SDK.
sys.path.insert(0, str(Path(__file__).resolve().parent / "vendor"))
from stripe_analytics import stripe_source  # noqa: E402

# What `dlt_sync.py manifest` publishes for this built-in; the source below is built from its streams.
MANIFEST: dict[str, Any] = {
    "settings": {},
    "secrets": {"key": {"required": True}},
    "streams": [
        {"name": "charges", "mode": "merge", "key": ["id"], "cursor": "created"},
        {"name": "charges_full", "mode": "replace", "key": ["id"], "cursor": None},
    ],
}
# Stream name to the vendored source's endpoint (a stripe-python resource class).
ENDPOINTS = {"charges": "Charge", "charges_full": "Charge"}
FULL_STREAMS = frozenset(stream["name"] for stream in MANIFEST["streams"] if stream["mode"] == "replace")
NETWORK_RETRIES = 3
# A read that gets no byte for this long fails (and is retried NETWORK_RETRIES times); a slow answer that keeps arriving does not.
TIMEOUT_SECONDS = 60


_client: tuple[float, Any] | None = None  # the run's one HTTP client (a session and a pool), by the timeout it was made with


def configure(key: str) -> None:
    import stripe

    global _client
    if _client is None or _client[0] != TIMEOUT_SECONDS:
        _client = (TIMEOUT_SECONDS, stripe.RequestsClient(timeout=TIMEOUT_SECONDS))
    stripe.api_key = key
    stripe.max_network_retries = NETWORK_RETRIES
    stripe.default_http_client = _client[1]
    # stripe-python ignores REQUESTS_CA_BUNDLE, so behind the credential proxy it needs the box's bundle.
    if os.environ.get("SSL_CERT_FILE"):
        stripe.ca_bundle_path = os.environ["SSL_CERT_FILE"]
    # Where the mock Stripe of the tests answers; nothing in the image sets it.
    if os.environ.get("STRIPE_API_BASE"):
        stripe.api_base = os.environ["STRIPE_API_BASE"]


def pages(endpoint: str, key: str, start: int | None, end: int | None) -> Iterator[dict[str, Any]]:
    """The endpoint's rows created in [start, end) unix seconds, `created[gte]` and `created[lt]` on every request, never `created=0`."""
    import pendulum

    configure(key)
    since = pendulum.from_timestamp(start) if start else None
    until = pendulum.from_timestamp(end) if end else None
    source = stripe_source(endpoints=(endpoint,), stripe_secret_key=key, start_date=since, end_date=until)
    yield from next(iter(source.resources.values()))


@dlt.source(name="stripe")
def stripe(key: str = dlt.secrets.value) -> Any:
    def stream(name: str, endpoint: str) -> Any:
        @dlt.resource(name=name, write_disposition="merge", primary_key="id")
        def rows(created: Any = dlt.sources.incremental("created", initial_value=0)) -> Iterator[dict[str, Any]]:
            yield from pages(endpoint, key, created.start_value, created.end_value)

        return rows

    def full_stream(name: str, endpoint: str) -> Any:
        @dlt.resource(name=name, write_disposition="replace", primary_key="id")
        def rows() -> Iterator[dict[str, Any]]:
            yield from pages(endpoint, key, None, None)

        return rows

    return [(full_stream if name in FULL_STREAMS else stream)(name, endpoint) for name, endpoint in ENDPOINTS.items()]
