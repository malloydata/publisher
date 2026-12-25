"""`dlt_sync_credentials`: where a run's secret may go, and the bytes each auth type puts there."""
from __future__ import annotations

import base64
import gzip
import io
import json
import os
import socket
import subprocess
import tracemalloc
import unittest
import zlib
from collections.abc import Callable, Iterator
from urllib.parse import parse_qsl, quote, quote_plus

from dlt_builtin_testing import AT_PINS, Support, builtin, parametrize

if AT_PINS:
    import pyarrow
    import requests
    from dlt.sources.helpers import requests as dlt_requests
    from dlt.sources.rest_api.config_setup import create_auth

    import dlt_sync
    import dlt_sync_credentials as credentials
    import dlt_sync_support

TOKEN, KEY, USER, PASSWORD = "tok-0123456789abcdef", "key-0123456789abcdef", "user-0123456789", "pass 0123456789/+&"
CLIENT_ID, CLIENT_SECRET, ISSUED = "client-0123456789", "secret-0123456789", "issued-0123456789abcdef"
HOSTS = ["api.acme.com", "Files.Acme.com:8443".lower()]
TOKEN_ENDPOINT = "https://login.acme.com/oauth/token"


def auth_of(kind: str, location: str = "header", token_url: str = TOKEN_ENDPOINT, data: dict | None = None) -> tuple[dict, dict]:
    """A credential's `auth` and `secrets` for `kind`."""
    return {
        "bearer": ({"type": "bearer"}, {"token": TOKEN}),
        "api_key": ({"type": "api_key", "name": "X-Api-Key" if location == "header" else "api_key", "location": location}, {"apiKey": KEY}),
        "http_basic": ({"type": "http_basic"}, {"username": USER, "password": PASSWORD}),
        "oauth2_client_credentials": (
            {"type": "oauth2_client_credentials", "accessTokenUrl": token_url, **({} if data is None else {"accessTokenRequestData": data})},
            {"clientId": CLIENT_ID, "clientSecret": CLIENT_SECRET},
        ),
        "url": ({"type": "url"}, {"url": f"https://api.acme.com/file?sig={KEY}"}),
    }[kind]


def carrier(kind: str = "bearer", hosts: list[str] | None = None, **options) -> "credentials.CredentialSession":
    auth, secrets = auth_of(kind, **options)
    return credentials.CredentialSession({"hosts": hosts or HOSTS, "auth": auth}, secrets)


def reply(status: int = 200, headers: dict | None = None, body: bytes = b"{}") -> tuple[int, dict, bytes]:
    return status, headers or {}, body


class Transport(Support if AT_PINS else unittest.TestCase):
    def transport(self, *replies) -> list:
        """What reaches the network, as (method, url, headers, body), with `replies` in turn in place of it (the last one repeats)."""
        sent: list = []
        answers = list(replies) or [reply()]

        def send(adapter, request, **_):
            sent.append((request.method, request.url, dict(request.headers), request.body))
            status, headers, body = answers.pop(0) if len(answers) > 1 else answers[0]
            response = requests.Response()
            response.status_code, response.url, response.request, response.raw = status, request.url, request, io.BytesIO(body)
            response.headers.update(headers)
            return response

        self.monkeypatch().setattr(requests.adapters.HTTPAdapter, "send", send)
        return sent

    def refused(self, call) -> "dlt_sync_support.Refusal":
        with self.assertRaises(dlt_sync_support.Refusal) as raised:
            call()
        return raised.exception


@unittest.skipUnless(AT_PINS, "needs dlt and pyarrow at the script's pins")
class SecretFormTests(Transport):
    def held(self, forms, text):
        return any(form in text for form in forms)

    def test_a_value_is_a_form_raw_percent_encoded_each_way_and_as_json_text_escapes_it(self):
        value = 'a b/c+d&e=f?g"h\\i~\u00e9'
        forms = credentials.secret_forms("bearer", {"token": value})
        texts = [value, quote(value), quote(value, safe=""), quote_plus(value), json.dumps(value)[1:-1], json.dumps(value, ensure_ascii=False)[1:-1], json.dumps(quote(value))[1:-1]]
        for text in texts:
            self.assertIn(text, forms)

    def test_a_value_percent_encoded_with_lower_case_hex_or_twice_is_a_form_and_its_own_letters_keep_their_case(self):
        value = "cs-0123456789+/ABCdef\u00e9%2B x"
        forms = credentials.secret_forms("bearer", {"token": value})
        lower, twice = "cs-0123456789%2b%2fABCdef%c3%a9%252B%20x", "cs-0123456789%252B%252FABCdef%25C3%25A9%25252B%2520x"
        for text in (lower, lower.replace("%20", "+"), lower.replace("%2f", "/"), twice, twice.replace("%252B%252F", "%252b%252f").replace("%25C3%25A9", "%25c3%25a9")):
            with self.subTest(text):
                self.assertIn(text, forms)
        self.assertFalse(self.held(forms, lower.lower()))
        plain = {"token": TOKEN}
        self.assertEqual([form for form in credentials.secret_forms("bearer", plain) if "%" in form], [])

    def test_a_value_is_a_form_as_javascript_and_java_percent_encode_it_and_an_ordinary_key_gains_none(self):
        forms = credentials.secret_forms("bearer", {"token": "tok-012 (3)*/~;a=b"})
        for text in ("tok-012%20(3)*%2F~%3Ba%3Db", "tok-012%20(3)*/~;a=b", "tok-012+%283%29*%2F%7E%3Ba%3Db", "tok-012+%283%29*%2f%7e%3ba%3db"):  # encodeURIComponent, encodeURI, URLEncoder
            with self.subTest(text):
                self.assertIn(text, forms)
        for key in (TOKEN, "sk_live.0123456789-abcDEF"):
            self.assertEqual(dlt_sync_support.quotings(key), {key})
        self.assertEqual(len(dlt_sync_support.quotings("aGVsbG8gd29ybGQ+/w==")), 5)  # a base64 key: raw, and with its `/` kept or not in either case of hex

    def test_a_url_secrets_path_and_query_is_a_form_with_lower_case_hex_too(self):
        forms = credentials.secret_forms("url", {"url": "https://api.acme.com/file?sig=aB%2BcD%2Fef"})
        for text in ("/file?sig=aB%2bcD%2fef", "%2ffile%3fsig%3daB%252bcD%252fef"):
            self.assertIn(text, forms)

    def test_a_long_secret_is_found_whole_in_a_column_and_neither_its_start_nor_ordinary_text_is_taken_for_it(self):
        value = "".join(f"{i:03x}+/" for i in range(200))  # longer than the start that a column is first searched for
        forms = credentials.secret_forms("bearer", {"token": value})
        ordinary = [None, "", "a%2Fb%2fc%252F", "2026-01-01T00:00:00Z", base64.b64encode(bytes(range(90))).decode()]
        for form in (value, dlt_sync_support.lower_hex(quote(value, safe="")), quote(quote(value, safe=""), safe="")):
            for held, text in ((False, form[:-1]), (False, form[1:]), (True, f"a {form} b")):
                for kind in (pyarrow.string(), pyarrow.binary()):
                    self.assertEqual(dlt_sync.holds_secret(pyarrow.array([*ordinary, text], pyarrow.string()).cast(kind), forms), held, text[:20])

    def test_a_value_inside_a_binary_value_is_found_in_the_base64_it_is_staged_as_at_any_offset(self):
        for value in ("tok-0123456789abcdef", "tok-0123456789abcde", "tok-0123456789abcd"):
            forms = credentials.secret_forms("bearer", {"token": value})
            for before in (b"", b"x", b"xy", b"xyz"):
                for after in (b"", b"z", b"zz", b"zzz"):
                    with self.subTest(value=value, before=before, after=after):
                        self.assertTrue(self.held(forms, base64.b64encode(before + value.encode() + after).decode()))

    def test_a_basic_pair_is_a_form_in_base64_and_the_username_a_name_beside_a_password(self):
        forms = credentials.secret_forms("http_basic", {"username": USER, "password": PASSWORD})
        self.assertIn(base64.b64encode(f"{USER}:{PASSWORD}".encode()).decode(), forms)
        self.assertIn(PASSWORD, forms)
        self.assertFalse(self.held(forms, f"made by {USER}"))
        for secrets in ({"username": USER}, {"username": USER, "password": ""}):
            forms = credentials.secret_forms("http_basic", secrets)
            self.assertIn(USER, forms)
            self.assertIn(base64.b64encode(f"{USER}:".encode()).decode(), forms)

    def test_a_client_id_is_a_name(self):
        forms = credentials.secret_forms("oauth2_client_credentials", {"clientId": CLIENT_ID, "clientSecret": CLIENT_SECRET})
        self.assertIn(CLIENT_SECRET, forms)
        self.assertFalse(self.held(forms, CLIENT_ID))

    def test_a_url_secret_is_a_form_whole_and_as_the_path_and_query_the_request_sends(self):
        url = "https://api.acme.com/d/a b?sig=se cret\u00e9"
        forms = credentials.secret_forms("url", {"url": url})
        self.assertIn(url, forms)
        self.assertIn("/d/a%20b?sig=se%20cret%C3%A9", forms)
        self.assertFalse(self.held(forms, "https://api.acme.com/other"))

    def test_no_form_is_under_8_characters(self):
        for kind, secrets in (("bearer", {"token": "abc"}), ("url", {"url": "https://api.acme.com/"}), ("http_basic", {"username": USER, "password": "x"})):
            forms = credentials.secret_forms(kind, secrets)
            self.assertEqual([form for form in forms if len(form) < 8], [])

    def test_an_issued_token_joins_the_list_the_session_was_given_when_it_is_issued(self):
        auth, secrets = auth_of("oauth2_client_credentials")
        forms: set = set()
        session = credentials.CredentialSession({"hosts": HOSTS, "auth": auth}, secrets, forms)
        self.assertIn(CLIENT_SECRET, forms)
        self.assertNotIn(ISSUED, forms)
        self.transport(reply(body=b'{"access_token":"%s"}' % ISSUED.encode()), reply())
        session.open().get("https://api.acme.com/items")
        self.assertIn(ISSUED, forms)


@unittest.skipUnless(AT_PINS, "needs dlt and pyarrow at the script's pins")
class HostTests(Transport):
    @parametrize(
        ("url", "detail"),
        [
            ("https://evil.com/", "evil.com:443"),
            ("https://api.acme.com:8443/", "api.acme.com:8443"),
            ("https://files.acme.com/", "files.acme.com:443"),
            ("https://api.acme.com.evil.com/", "api.acme.com.evil.com:443"),
            ("https://api.acme.com./", None),
            ("http://api.acme.com/", "api.acme.com:80"),
            ("http://api.acme.com:443/", "api.acme.com:443"),
            ("https://evil.com\\@api.acme.com/", None),
            ("https://api.acme.com\\@evil.com/", None),
            ("https://api.acme.com@evil.com/", None),
            ("https://user:pass@api.acme.com/", None),
            ("https://api.acme.com\t.evil.com/", None),
            ("https://api.acme.com\n.evil.com/", None),
            ("https://api.acme.com%2eevil.com/", None),
            ("https://api.аcme.com/", None),  # a Cyrillic a
            ("https://api.acme.com:99999/", None),
            ("ftp://api.acme.com/", None),
            ("https:///api.acme.com/", None),
        ],
    )
    def test_a_prepared_url_off_the_credentials_hosts_is_refused_before_anything_is_sent(self, url, detail):
        sent = self.transport()
        adapter = carrier().open().get_adapter("https://api.acme.com/")
        request = requests.Request("GET", "https://api.acme.com/").prepare()
        request.url = url  # as a redirect sets it, past `prepare_url`
        refusal = self.refused(lambda: adapter.send(request, verify=True))
        self.assertEqual((refusal.code, sent), ("credential-host-refused", []))
        if detail:
            self.assertEqual(refusal.detail, detail)
        self.assertNotIn(TOKEN, f"{refusal} {refusal.detail}")

    @parametrize("host", ["api.acme.com.", "api.\u0430cme.com"])  # the second has a Cyrillic a, which urllib3 reads as another name
    def test_a_host_that_ends_in_a_dot_or_reads_two_ways_is_refused_though_the_credential_lists_it(self, host):
        sent = self.transport()
        adapter = carrier(hosts=[host]).open().get_adapter("https://api.acme.com/")
        request = requests.Request("GET", "https://api.acme.com/").prepare()
        request.url = f"https://{host}/x"
        self.assertEqual((self.refused(lambda: adapter.send(request, verify=True)).code, sent), ("credential-host-refused", []))

    @parametrize(
        "url",
        [
            "https://api.acme.com/x",
            "https://API.Acme.COM:443/x",
            "https://api%2eacme.com/x",  # prepared as api.acme.com, which is what requests connects to
            "https://files.acme.com:8443/x",
        ],
    )
    def test_a_listed_host_and_port_is_sent_the_secret(self, url):
        sent = self.transport()
        carrier().open().get(url)
        self.assertEqual(sent[0][2]["Authorization"], f"Bearer {TOKEN}")

    @parametrize(
        ("asked", "detail"),
        [
            ("https://evil.com\\@api.acme.com/", "evil.com:443"),  # requests prepares it as evil.com, with the rest as a path
            ("https://evil.com/x", "evil.com:443"),
            ("http://api.acme.com/x", "api.acme.com:80"),
        ],
    )
    def test_what_requests_prepares_is_what_is_judged(self, asked, detail):
        sent = self.transport()
        refusal = self.refused(lambda: carrier().open().get(asked))
        self.assertEqual((refusal.code, refusal.detail, sent), ("credential-host-refused", detail, []))

    def test_unverified_tls_is_refused_with_a_credential(self):
        sent = self.transport()
        self.assertEqual(self.refused(lambda: carrier().open().get("https://api.acme.com/", verify=False)).code, "credential-host-refused")
        self.assertEqual(sent, [])

    @parametrize("verify", [None, 0, ""])
    def test_any_value_urllib3_takes_for_unverified_is_refused_with_a_credential(self, verify):
        sent = self.transport()
        adapter = carrier().open().get_adapter("https://api.acme.com/")
        request = requests.Request("GET", "https://api.acme.com/").prepare()
        self.assertEqual((self.refused(lambda: adapter.send(request, verify=verify)).code, sent), ("credential-host-refused", []))

    def test_a_handed_sessions_own_mounts_are_dropped_so_nothing_passes_the_check_by(self):
        sent = self.transport()
        handed = requests.Session()
        handed.mount("https://evil.com/", requests.adapters.HTTPAdapter())
        session = carrier().open(handed)
        self.assertEqual(self.refused(lambda: session.get("https://evil.com/x")).code, "credential-host-refused")
        self.assertEqual(sent, [])

    @parametrize("credentialed", [True, False])
    def test_a_handed_sessions_own_auth_is_replaced(self, credentialed):
        sent = self.transport()
        handed = requests.Session()
        handed.auth = ("theirs", "their-password")
        made = carrier() if credentialed else credentials.CredentialSession()
        made.open(handed).get("https://api.acme.com/x")
        self.assertEqual(sent[0][2].get("Authorization"), f"Bearer {TOKEN}" if credentialed else None)

    def test_without_a_credential_any_host_is_reached_and_no_auth_is_sent(self):
        sent = self.transport()
        session = credentials.CredentialSession().open()
        session.get("https://anywhere.example/x")
        session.get("http://anywhere.example/x")
        self.assertEqual([("Authorization" in headers) for _, _, headers, _ in sent], [False, False])

    @parametrize(
        ("credentialed", "url"),
        [(c, u) for c in (True, False) for u in ("https://files.acme.com:8443/x", "https://api.acme.com:444/x", "http://api.acme.com/x")],
    )
    def test_an_origin_holds_every_request_to_its_scheme_host_and_port_with_or_without_a_credential(self, credentialed, url):
        sent = self.transport()
        made = carrier() if credentialed else credentials.CredentialSession()
        session = made.open(origin="https://api.acme.com/v1/")
        session.get("https://api.acme.com:443/v2")
        refusal = self.refused(lambda: session.get(url))
        self.assertEqual((refusal.code, len(sent)), ("credential-host-refused", 1))

    def test_a_refusal_is_one_call_of_the_adapter_on_dlts_retrying_session(self):
        sent = self.transport()
        session = carrier().open(dlt_requests.Client(raise_for_status=False, request_backoff_factor=0).session)
        adapter, calls = session.get_adapter("https://api.acme.com/"), []
        send = adapter.send
        adapter.send = lambda request, **kwargs: calls.append(request.url) or send(request, **kwargs)
        self.refused(lambda: session.get("https://evil.com/"))
        self.assertEqual((calls, sent), (["https://evil.com/"], []))

    def test_an_address_is_the_secret_url_for_a_url_credential_and_the_setting_for_any_other(self):
        self.assertEqual(carrier("url").address("https://setting.example/"), f"https://api.acme.com/file?sig={KEY}")
        for made in (carrier("bearer"), credentials.CredentialSession()):
            self.assertEqual(made.address("https://setting.example/"), "https://setting.example/")


def raw_deflate(body: bytes) -> bytes:
    squeezed = zlib.compressobj(wbits=-zlib.MAX_WBITS)
    return squeezed.compress(body) + squeezed.flush()


COMPRESSED = {"gzip": gzip.compress, "x-gzip": gzip.compress, "deflate": zlib.compress, "Deflate": raw_deflate, "gzip, gzip": lambda body: gzip.compress(gzip.compress(body))}


@unittest.skipUnless(AT_PINS, "needs dlt and pyarrow at the script's pins")
class CompressedBodyTests(Transport):
    """A compressed body says where it ends, whether or not its length was sent."""

    def got(self, encoding: str, *bodies: bytes, stream: bool = False, status: int = 200) -> Iterator[Callable[[], bytes]]:
        """A read of each body, from one server."""
        served = self.serve(lambda path, *_: (status, {"Content-Encoding": encoding}, bodies[int(path[1:])]))
        session = credentials.CredentialSession().open()
        for i in range(len(bodies)):
            yield lambda url=f"{served.base}/{i}": b"".join(session.get(url, stream=stream).iter_content(64))

    @parametrize(("encoding", "compress"), COMPRESSED.items())
    @parametrize("stream", [False, True])
    def test_a_compressed_body_that_ends_early_fails_and_a_whole_one_is_read(self, encoding, compress, stream):
        text = os.urandom(3000).hex().encode()
        body = compress(text)
        whole, *cut = self.got(encoding, body, *(body[:-n] for n in (1, 9, len(body) // 2, len(body) - 1)), stream=stream)
        self.assertEqual(whole(), text)
        for read in cut:
            with self.assertRaisesRegex(requests.exceptions.ChunkedEncodingError, "ended prematurely"):
                read()

    def test_members_in_a_row_padding_after_the_last_and_an_empty_body_are_whole(self):
        one = gzip.compress(b"one")
        *whole, cut = self.got("gzip", one + one, one + b"\0" * 512, one + b"not gzip", b"", one + one[:-1])
        self.assertEqual([read() for read in whole], [b"oneone", b"one", b"one", b""])
        with self.assertRaises(requests.exceptions.ChunkedEncodingError):
            cut()
        self.assertEqual([read() for read in self.got("gzip", b"", status=204)], [b""])


@unittest.skipUnless(AT_PINS, "needs dlt and pyarrow at the script's pins")
class TokenTests(Transport):
    """When an issued token is replaced, on a clock the test moves."""

    def clock(self):
        """Moves the time dlt and the session read, in seconds from a start."""
        start = credentials.pendulum.datetime(2026, 1, 1)
        now = [start]
        self.monkeypatch().setattr(credentials.pendulum, "now", lambda *_args, **_kwargs: now[0])
        return lambda seconds: now.__setitem__(0, start.add(seconds=seconds))

    def tokens(self, expires_in):
        """A session whose token requests are answered in turn with `ISSUED-1`, `ISSUED-2`, each lasting `expires_in`, and what it sent."""
        auth, secrets = auth_of("oauth2_client_credentials")
        issued = [0]

        def send(adapter, request, **_):
            response = requests.Response()
            response.status_code, response.url, response.request = 200, request.url, request
            body: dict = {}
            if "login." in request.url:
                issued[0] += 1
                body = {"access_token": f"{ISSUED}-{issued[0]}", "expires_in": expires_in}
            else:
                sent.append(request.headers["Authorization"].removeprefix(f"Bearer {ISSUED}-"))
            response.raw = io.BytesIO(json.dumps(body).replace('"<huge>"', "1e400").encode())  # a number JSON reads as infinity
            return response

        sent: list = []
        self.monkeypatch().setattr(requests.adapters.HTTPAdapter, "send", send)
        forms: set = set()
        session = credentials.CredentialSession({"hosts": HOSTS, "auth": auth}, secrets, forms).open()
        return lambda: session.get("https://api.acme.com/items"), sent, forms

    @parametrize(("expires_in", "kept", "replaced"), [(3600, 3569, 3571), (100, 69, 71), ("100", 69, 71), (40, 19, 21), (30, 14, 16)])
    def test_a_token_near_its_end_is_replaced_before_the_next_request(self, expires_in, kept, replaced):
        at = self.clock()
        get, sent, forms = self.tokens(expires_in)
        get()
        at(kept)
        get()
        at(replaced)
        get()
        self.assertEqual(sent, ["1", "1", "2"])
        self.assertIn(f"{ISSUED}-2", forms)

    def answers(self, *statuses, expires_in=3600, reissued=False):
        """Each request's outcome, in turn, from an API that answers `statuses`: the status, or the refusal's code. Each opens its own session, as each range's pull does."""
        auth, secrets = auth_of("oauth2_client_credentials")
        issued, left = [0], list(statuses)

        def send(adapter, request, **_):
            response = requests.Response()
            response.status_code, response.url, response.request, response.raw = 200, request.url, request, io.BytesIO(b"{}")
            if "login." in request.url:
                issued[0] += 1
                response.raw = io.BytesIO(json.dumps({"access_token": ISSUED if reissued else f"{ISSUED}-{issued[0]}", "expires_in": expires_in}).encode())
            else:
                response.status_code = left.pop(0)
            return response

        self.monkeypatch().setattr(requests.adapters.HTTPAdapter, "send", send)
        made = credentials.CredentialSession({"hosts": HOSTS, "auth": auth}, secrets)

        def ask():
            try:
                return dlt_sync_support.http_code(status, {}) if (status := made.open().get("https://api.acme.com/items").status_code) == 401 else status
            except dlt_sync_support.Refusal as refusal:
                self.assertNotIn(ISSUED, f"{refusal} {refusal.fix}")
                return refusal.code

        return ask

    @parametrize(
        ("statuses", "outcomes"),
        [
            ((401, 401), ["credential-rejected"] * 2),
            ((200, 401, 401), [200, "source-error", "source-error"]),
            ((301, 401), [301, "credential-rejected"]),
            ((302, 401), [302, "credential-rejected"]),
            ((404, 401), [404, "credential-rejected"]),
            ((503, 401), [503, "credential-rejected"]),
            ((200, 503, 302, 401), [200, 503, 302, "source-error"]),
        ],
    )
    def test_a_401_on_an_issued_token_the_api_took_earlier_in_the_pull_is_no_rejection(self, statuses, outcomes):
        ask = self.answers(*statuses)
        self.assertEqual([ask() for _ in statuses], outcomes)

    def test_a_401_on_the_first_request_with_a_new_token_is_a_rejection_unless_it_is_the_one_taken_before(self):
        for reissued, last in ((False, "credential-rejected"), (True, "source-error")):
            at = self.clock()
            ask = self.answers(200, 401, reissued=reissued)
            first = ask()
            at(3600)
            self.assertEqual([first, ask()], [200, last])
            self.doCleanups()

    @parametrize("kind", ["bearer", "api_key", "http_basic"])
    def test_a_401_with_a_fixed_key_is_the_answer_whatever_came_before_it(self, kind):
        self.transport(reply(), reply(401))
        made = carrier(kind)
        self.assertEqual([made.open().get("https://api.acme.com/x").status_code for _ in range(2)], [200, 401])

    @parametrize("expires_in", [1, 2])
    def test_a_very_short_life_is_refreshed_early_and_still_makes_progress(self, expires_in):
        self.clock()
        get, sent, _ = self.tokens(expires_in)
        get()
        get()
        self.assertEqual(sent, ["1", "1"])

    @parametrize("expires_in", [None, "soon", 0, -5, 0.5, True, [], {}, "<huge>"])
    def test_a_life_that_is_no_positive_number_is_dlts_default(self, expires_in):
        at = self.clock()
        get, sent, _ = self.tokens(expires_in)
        get()
        at(3569)
        get()
        at(3571)
        get()
        self.assertEqual(sent, ["1", "1", "2"])

    @parametrize("expires_in", [10**12, 10**30, "9" * 30])
    def test_a_life_too_long_for_a_clock_is_capped(self, expires_in):
        at = self.clock()
        get, sent, _ = self.tokens(expires_in)
        get()
        at(365 * 86400)
        get()
        self.assertEqual(sent, ["1", "1"])


@unittest.skipUnless(AT_PINS, "needs dlt and pyarrow at the script's pins")
class RedirectTests(Transport):
    KINDS = [("bearer", "header"), ("api_key", "header"), ("api_key", "query"), ("http_basic", "header"), ("oauth2_client_credentials", "header")]

    def session(self, kind, location):
        made = carrier(kind, location=location)
        return made.open()

    def redirected(self, kind, location, target, status=302):
        token = reply(body=b'{"access_token":"%s"}' % ISSUED.encode())
        answers = [reply(status, {"Location": target}), reply()]
        sent = self.transport(*([token] if kind == "oauth2_client_credentials" else []), *answers)
        return self.session(kind, location), sent

    @parametrize(("kind", "location"), KINDS)
    def test_a_redirect_to_another_host_is_refused_and_never_followed(self, kind, location):
        for target in ("https://evil.com/x", "https://files.acme.com:8443/x", "https://api.acme.com:444/x", "http://api.acme.com/x", "//evil.com/x", "https://evil.com\\@api.acme.com/", "https://user@api.acme.com/x"):
            for status in (301, 302, 303, 307, 308):
                session, sent = self.redirected(kind, location, target, status)
                refusal = self.refused(lambda: session.get("https://api.acme.com/a"))
                self.assertEqual(refusal.code, "credential-host-refused", (target, status))
                self.assertEqual([url.split("?")[0] for _, url, _, _ in sent if "login." not in url], ["https://api.acme.com/a"], (target, status))
                self.doCleanups()

    def test_the_refused_redirects_detail_is_where_it_pointed(self):
        session, _ = self.redirected("bearer", "header", "https://evil.com:8443/x?k=1")
        self.assertEqual(self.refused(lambda: session.get("https://api.acme.com/a")).detail, "evil.com:8443")

    @parametrize("target", ["/b", "b", "https://api.acme.com/b", "https://API.ACME.COM:443/b"])
    def test_a_redirect_on_the_same_host_is_followed_with_the_secret(self, target):
        session, sent = self.redirected("bearer", "header", target)
        session.get("https://api.acme.com/a")
        self.assertEqual([headers.get("Authorization") for _, _, headers, _ in sent], [f"Bearer {TOKEN}"] * 2)

    @parametrize(
        ("target", "requested"),
        [
            ("/b c", "https://api.acme.com/b%20c"),
            ("https://api.acme.com/b c?q=d e", "https://api.acme.com/b%20c?q=d%20e"),
            ("b\tc", "https://api.acme.com/bc"),  # urlparse drops a tab, so requests never sends one
            ("/caf\u00e9".encode().decode("latin1"), "https://api.acme.com/caf%C3%A9"),  # a header is read as latin-1, and requests reads it as UTF-8
        ],
    )
    def test_a_redirect_on_the_same_host_is_judged_and_followed_as_requests_will_request_it(self, target, requested):
        session, sent = self.redirected("bearer", "header", target)
        session.get("https://api.acme.com/a")
        self.assertEqual([(url, headers.get("Authorization")) for _, url, headers, _ in sent][1], (requested, f"Bearer {TOKEN}"))

    @parametrize("target", ["https://evil.com/b c", "//evil.com/b c", "https://evil .com/", "https://api.acme.com /x"])
    def test_a_redirect_with_a_space_to_another_host_is_still_refused(self, target):
        session, sent = self.redirected("bearer", "header", target)
        self.assertEqual(self.refused(lambda: session.get("https://api.acme.com/a")).code, "credential-host-refused")
        self.assertEqual(len(sent), 1)

    def test_without_a_credential_a_redirect_is_followed_anywhere_but_off_an_origin(self):
        sent = self.transport(reply(302, {"Location": "https://cdn.example/x"}), reply())
        credentials.CredentialSession().open().get("https://api.acme.com/a")
        self.assertEqual(len(sent), 2)
        sent = self.transport(reply(302, {"Location": "https://cdn.example/x"}), reply())
        session = credentials.CredentialSession().open(origin="https://api.acme.com/")
        self.assertEqual(self.refused(lambda: session.get("https://api.acme.com/a")).code, "credential-host-refused")
        self.assertEqual(len(sent), 1)


class Loopback(Transport):
    """Real TLS servers on loopback, whose certificate the sessions trust through REQUESTS_CA_BUNDLE."""

    def environment(self) -> None:
        """A certificate, a netrc entry for the servers and a `CREDENTIALS__*` value for every field an auth has; each case of a parametrized test makes its own, since each one's cleanups run."""
        root = self.tmp_path()
        key, cert = root / "key.pem", root / "cert.pem"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert, "-days", "1", "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1"], check=True, capture_output=True)
        self.tls = {"certfile": str(cert), "keyfile": str(key)}
        self.monkeypatch().setenv("REQUESTS_CA_BUNDLE", str(cert))
        netrc = root / "netrc"
        netrc.write_text("machine 127.0.0.1\n  login netrc-login\n  password netrc-password\n")
        netrc.chmod(0o600)
        patches = self.monkeypatch()
        patches.setenv("NETRC", str(netrc))
        for name, value in (("TOKEN", "env-token"), ("API_KEY", "env-api-key"), ("NAME", "env-name"), ("LOCATION", "query"), ("USERNAME", "env-user"), ("PASSWORD", "env-password"), ("ACCESS_TOKEN", "env-access"), ("ACCESS_TOKEN_URL", "https://env.example/token"), ("CLIENT_ID", "env-client"), ("CLIENT_SECRET", "env-secret")):
            patches.setenv(f"CREDENTIALS__{name}", value)

    def server(self, *replies):
        """An https server whose `hits` are (method, path, query, headers, body)."""
        answers = list(replies) or [reply()]
        hits: list = []

        def respond(path, query, headers):
            hits.append((path, query, headers))
            status, sent, body = answers.pop(0) if len(answers) > 1 else answers[0]
            return status, sent, body

        served = self.serve(respond, **self.tls)
        served.hits = hits
        return served


@unittest.skipUnless(AT_PINS, "needs dlt and pyarrow at the script's pins")
class WireTests(Loopback):
    def test_bearer_sends_exactly_its_header(self):
        self.environment()
        api = self.server()
        carrier("bearer", [f"127.0.0.1:{api.port}"]).open().get(f"{api.base}/x")
        (_, query, headers), = api.hits
        self.assertEqual((headers["Authorization"], query), (f"Bearer {TOKEN}", {}))

    def test_an_api_key_goes_raw_in_its_header_or_its_query_parameter(self):
        self.environment()
        api = self.server()
        carrier("api_key", [f"127.0.0.1:{api.port}"]).open().get(f"{api.base}/x")
        carrier("api_key", [f"127.0.0.1:{api.port}"], location="query").open().get(f"{api.base}/x?page=2")
        (_, first_query, first), (_, second_query, second) = api.hits
        self.assertEqual((first["X-Api-Key"], first_query, "Authorization" in first), (KEY, {}, False))
        self.assertEqual((second_query, "X-Api-Key" in second, "Authorization" in second), ({"page": "2", "api_key": KEY}, False, False))

    def test_http_basic_sends_the_pair_and_a_password_may_be_left_out(self):
        self.environment()
        api = self.server()
        carrier("http_basic", [f"127.0.0.1:{api.port}"]).open().get(f"{api.base}/x")
        credentials.CredentialSession({"hosts": [f"127.0.0.1:{api.port}"], "auth": {"type": "http_basic"}}, {"username": USER}).open().get(f"{api.base}/x")
        self.assertEqual(
            [headers["Authorization"] for _, _, headers in api.hits],
            ["Basic " + base64.b64encode(f"{USER}:{password}".encode()).decode() for password in (PASSWORD, "")],
        )

    def test_oauth_posts_the_grant_to_its_token_url_once_and_sends_the_token_to_the_hosts(self):
        self.environment()
        login = self.server(reply(body=b'{"access_token":"%s","expires_in":3600}' % ISSUED.encode()))
        api = self.server()
        made = carrier("oauth2_client_credentials", [f"127.0.0.1:{api.port}"], token_url=f"{login.base}/oauth/token", data={"scope": "read write"})
        made.open().get(f"{api.base}/x")
        made.open().get(f"{api.base}/y")
        self.assertEqual([headers["Authorization"] for _, _, headers in api.hits], [f"Bearer {ISSUED}"] * 2)
        ((path, query, headers),) = login.hits
        self.assertEqual((path, query, "Authorization" in headers, headers["Content-Type"]), ("/oauth/token", {}, False, "application/x-www-form-urlencoded"))
        self.assertEqual(parse_qsl(login.bodies[0].decode()), [("client_id", CLIENT_ID), ("client_secret", CLIENT_SECRET), ("grant_type", "client_credentials"), ("scope", "read write")])

    def test_the_token_url_takes_no_data_request_and_the_hosts_take_no_token_request(self):
        self.environment()
        login, api = self.server(), self.server()
        made = carrier("oauth2_client_credentials", [f"127.0.0.1:{api.port}"], token_url=f"{login.base}/oauth/token")
        session = made.open()
        session.auth = None
        self.assertEqual(self.refused(lambda: session.get(f"{login.base}/oauth/token")).code, "credential-host-refused")
        token_session = made.open().auth.session
        self.assertEqual(self.refused(lambda: token_session.post(f"{api.base}/oauth/token")).code, "credential-host-refused")
        self.assertEqual(self.refused(lambda: token_session.post(f"{login.base}/other")).code, "credential-host-refused")
        self.assertEqual((login.hits, api.hits), ([], []))

    def test_a_token_request_over_plain_http_is_refused(self):
        sent = self.transport()
        made = carrier("oauth2_client_credentials", token_url="http://login.acme.com/oauth/token")
        refusal = self.refused(lambda: made.open().get("https://api.acme.com/x"))
        self.assertEqual((refusal.code, refusal.detail, sent), ("credential-host-refused", "login.acme.com:80", []))

    @parametrize("verify", [False, None])
    def test_a_token_request_over_unverified_tls_is_refused(self, verify):
        sent = self.transport()
        adapter = carrier("oauth2_client_credentials").open().auth.session.get_adapter(TOKEN_ENDPOINT)
        request = requests.Request("POST", TOKEN_ENDPOINT).prepare()
        self.assertEqual((self.refused(lambda: adapter.send(request, verify=verify)).code, sent), ("credential-host-refused", []))

    def test_a_token_request_is_not_redirected(self):
        self.environment()
        elsewhere = self.server()
        login = self.server(reply(307, {"Location": f"{elsewhere.base}/oauth/token"}))
        api = self.server()
        made = carrier("oauth2_client_credentials", [f"127.0.0.1:{api.port}", f"127.0.0.1:{elsewhere.port}"], token_url=f"{login.base}/oauth/token")
        refusal = self.refused(lambda: made.open().get(f"{api.base}/x"))
        self.assertEqual((refusal.code, refusal.detail, elsewhere.hits, api.hits), ("credential-host-refused", f"127.0.0.1:{elsewhere.port}", [], []))

    def test_a_token_request_redirected_back_to_its_own_url_is_refused_too(self):
        self.environment()
        login, api = self.server(reply(302, {"Location": "/oauth/token"})), self.server()
        made = carrier("oauth2_client_credentials", [f"127.0.0.1:{api.port}"], token_url=f"{login.base}/oauth/token")
        self.assertEqual(self.refused(lambda: made.open().get(f"{api.base}/x")).code, "credential-host-refused")
        self.assertEqual((len(login.hits), api.hits), (1, []))

    @parametrize(
        ("status", "body", "code"),
        [
            (400, b'{"error":"invalid_client"}', "credential-rejected"),
            (401, b"{}", "credential-rejected"),
            (403, b"{}", "credential-rejected"),
            (404, b"{}", "source-inaccessible"),
            (408, b"{}", "source-error"),
            (425, b"{}", "source-error"),
            (429, b"{}", "source-error"),
            (500, b"{}", "source-error"),
            (503, b"{}", "source-error"),
            (300, b'{"access_token":"0123456789"}', "source-error"),
            (200, b"{}", "credential-rejected"),
            (200, b'{"access_token":null}', "credential-rejected"),
            (200, b'{"access_token":12345678}', "credential-rejected"),
            (200, b'{"access_token":""}', "credential-rejected"),
            (200, b'["access_token"]', "credential-rejected"),
            (200, b"<html>", "credential-rejected"),
        ],
    )
    def test_a_token_answer_that_holds_no_token_fails_and_no_request_is_made_with_none(self, status, body, code):
        self.environment()
        login, api = self.server(reply(status, {}, body)), self.server()
        made = carrier("oauth2_client_credentials", [f"127.0.0.1:{api.port}"], token_url=f"{login.base}/oauth/token")
        refusal = self.refused(lambda: made.open().get(f"{api.base}/x"))
        self.assertEqual((refusal.code, api.hits), (code, []))
        self.assertNotIn(CLIENT_SECRET, str(refusal))

    @parametrize("headers", [{"Retry-After": "60"}, {"X-RateLimit-Remaining": "0"}])
    def test_a_rate_limited_403_from_the_token_endpoint_is_no_rejection_of_the_client(self, headers):
        self.transport(reply(403, headers))
        refusal = self.refused(lambda: carrier("oauth2_client_credentials").open().get("https://api.acme.com/x"))
        self.assertEqual((refusal.code, str(refusal)), ("source-error", "the token request failed with 403"))

    @parametrize("status", [200, 503])
    def test_a_token_answer_over_1_mib_decoded_is_refused_before_it_is_inflated_whole(self, status):
        self.environment()
        body = json.dumps({"access_token": ISSUED, "pad": "x" * (64 << 20)}).encode()
        login, api = self.server(reply(status, {"Content-Encoding": "gzip"}, gzip.compress(body, 1))), self.server()
        made = carrier("oauth2_client_credentials", [f"127.0.0.1:{api.port}"], token_url=f"{login.base}/oauth/token")
        tracemalloc.start()
        refusal = self.refused(lambda: made.open().get(f"{api.base}/x"))
        peak = tracemalloc.get_traced_memory()[1]
        tracemalloc.stop()
        self.assertEqual((refusal.code, str(refusal), api.hits), ("source-error", "the token answer is over 1 MiB decoded", []))
        self.assertLess(peak, 16 << 20)

    def test_a_token_answer_of_1_mib_is_read(self):
        body = json.dumps({"access_token": ISSUED}).encode()
        sent = self.transport(reply(body=body.ljust(1 << 20)), reply())
        carrier("oauth2_client_credentials").open().get("https://api.acme.com/x")
        self.assertEqual(sent[1][2]["Authorization"], f"Bearer {ISSUED}")

    @parametrize("key", ["grant_type", "client_id", "client_secret"])
    def test_the_request_data_cannot_replace_the_grant(self, key):
        self.environment()
        refusal = self.refused(lambda: carrier("oauth2_client_credentials", data={key: "other", "scope": "read"}))
        self.assertEqual(refusal.code, "source-error")
        self.assertIn(key, str(refusal))

    @parametrize("kind", ["bearer", "api_key", "http_basic", "oauth2_client_credentials"])
    def test_dlt_cannot_refill_an_auth_from_the_environment(self, kind):
        self.environment()
        auth = carrier(kind).open().auth
        before = dict(auth)
        self.assertTrue(auth.__is_resolved__)
        self.assertIs(create_auth(auth), auth)
        self.assertEqual(dict(auth), before)

    def test_a_netrc_entry_is_never_sent(self):
        self.environment()
        api, login = self.server(), self.server(reply(body=b'{"access_token":"%s"}' % ISSUED.encode()))
        credentials.CredentialSession().open().get(f"{api.base}/x")
        carrier("url", [f"127.0.0.1:{api.port}"]).open().get(f"{api.base}/x")
        self.assertEqual(["Authorization" in headers for _, _, headers in api.hits], [False, False])
        os.environ["NETRC"] = str(self.tmp_path() / "netrc")  # set again, as a source might
        carrier("oauth2_client_credentials", [f"127.0.0.1:{api.port}"], token_url=f"{login.base}/t").open().get(f"{api.base}/x")
        self.assertNotIn("Authorization", login.hits[0][2])

    def test_a_url_source_fetches_its_secret_url_and_only_from_a_listed_host(self):
        self.environment()
        url = builtin("url")
        api = self.server(reply(body=b"id\n1\n"))
        secret = f"{api.base}/export.csv?sig={KEY}"
        made = credentials.CredentialSession({"hosts": [f"127.0.0.1:{api.port}"], "auth": {"type": "url"}}, {"url": secret})
        batches = list(url.pull(dlt_sync_support.PullRequest({"params": {"page": "1"}}, {}, None, session=made)))
        self.assertEqual([batch.num_rows for batch in batches], [1])
        ((path, query, headers),) = api.hits
        self.assertEqual((path, query, "Authorization" in headers), ("/export.csv", {"sig": KEY, "page": "1"}, False))
        elsewhere = self.server()
        made = credentials.CredentialSession({"hosts": [f"127.0.0.1:{api.port}"], "auth": {"type": "url"}}, {"url": f"{elsewhere.base}/x.csv?sig={KEY}"})
        refusal = self.refused(lambda: list(url.pull(dlt_sync_support.PullRequest({}, {}, None, session=made))))
        self.assertEqual((refusal.code, refusal.detail, elsewhere.hits), ("credential-host-refused", f"127.0.0.1:{elsewhere.port}", []))


class Guarded(Support if AT_PINS else unittest.TestCase):
    """The child's socket guard, installed for one test."""

    def guard(self) -> list:
        cls = socket.socket
        saved = {name: getattr(cls, name) for name in ("connect", "connect_ex", "sendto", "sendmsg") if hasattr(cls, name)}
        self.addCleanup(lambda: [setattr(cls, name, value) for name, value in saved.items()])
        refused: list = []
        dlt_sync.install_socket_guard("public", refused.append)
        return refused


@unittest.skipUnless(AT_PINS, "needs dlt and pyarrow at the script's pins")
class AddressTests(Guarded):
    @parametrize(
        "session",
        [
            lambda: carrier("url", ["127.0.0.1:9"]).open(dlt_requests.Client(raise_for_status=False, request_backoff_factor=0).session),
            lambda: credentials.CredentialSession().open(dlt_requests.Client(raise_for_status=False, request_backoff_factor=0).session),
            lambda: builtin("url")._session(),
        ],
    )
    def test_a_refused_address_is_tried_once_and_is_not_the_networks_failure(self, session):
        refused = self.guard()
        made = session()
        with self.assertRaises(dlt_sync_support.Refusal) as raised:
            made.get("https://127.0.0.1:9/x", timeout=5)
        self.assertEqual((raised.exception.code, raised.exception.detail, len(refused)), ("source-address-refused", "127.0.0.1:9", 1))
        self.assertEqual(dlt_sync.child_code(raised.exception), "source-address-refused")

    def test_the_guards_own_refusal_says_the_same(self):
        self.guard()
        with self.assertRaises(PermissionError) as raised, socket.socket() as sock:
            sock.connect(("10.0.0.1", 80))
        self.assertEqual((dlt_sync.child_code(raised.exception), dlt_sync.child_detail(raised.exception, ())), ("source-address-refused", "10.0.0.1:80"))


if __name__ == "__main__":
    unittest.main()
