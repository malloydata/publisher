"""A credential's secret, in what a run of the real child stages and in what it says."""
import hashlib
import json
import socket
import unittest

from dlt_child_contract_test import DLT_AT_PINS, TOKEN, ChildCase, setUpModule, tearDownModule  # noqa: F401

try:
    import pyarrow.parquet as pq
except ImportError:
    pass  # every test skips


@unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at the script's pins")
class SecretContractTests(ChildCase):
    def test_each_auth_types_secret_echoed_in_a_row_fails_the_stream_and_stages_nothing(self):
        mock = self.echo_server()
        for kind, secrets, echo, location in self.echoed_credentials(mock):
            with self.subTest(kind=kind, echo=echo, secrets=sorted(secrets)):
                events, stderr = self.leaky(mock, kind, secrets, echo=echo, location=location)
                self.assert_secret_in_rows(events, stderr, secrets)

    def test_a_secret_anywhere_a_row_holds_text_fails_the_stream(self):
        mock = self.echo_server()
        for shape in ("nested", "nested_key", "page", "large_string", "string_view", "dictionary", "binary", "json", "struct"):
            with self.subTest(shape=shape):
                events, stderr = self.leaky(mock, "bearer", {"token": TOKEN}, echo="auth", shape=shape)
                self.assert_secret_in_rows(events, stderr, {"token": TOKEN})
        with self.subTest("a secret that JSON text escapes"):
            secrets = {"token": 'tok"en\\0123456789'}
            events, stderr = self.leaky(mock, "bearer", secrets, echo="auth", shape="nested")
            self.assert_secret_in_rows(events, stderr, secrets)

    def test_an_undeclared_field_whose_name_holds_the_secret_is_dropped_and_the_row_stages(self):
        mock = self.echo_server()
        for shape in ("field", "arrow_field"):
            with self.subTest(shape=shape):
                events, stderr = self.leaky(mock, "bearer", {"token": TOKEN}, echo="auth", shape=shape)
                self.assert_clean(events, stderr)
                self.assertEqual(self.rows_by_stream(events), {"rows": [{"id": 1.0, "note": "n"}]})
                for staged in self.out.iterdir():
                    self.assertNotIn(TOKEN, str(pq.read_table(staged).schema))
                    staged.unlink()

    def test_a_row_without_the_secret_and_a_next_link_that_echoes_it_are_staged(self):
        mock = self.echo_server()
        events, stderr = self.leaky(mock, "bearer", {"token": TOKEN})
        self.assert_clean(events, stderr)
        self.assertEqual(self.rows_by_stream(events), {"rows": [{"id": 1.0, "note": "n"}]})
        del mock.hits[:]
        events, stderr = self.leaky(mock, "api_key", {"apiKey": TOKEN}, shape="next")
        self.assert_clean(events, stderr)
        self.assertEqual(mock.hits, ["/data", "/page2"])
        self.assertEqual(self.rows_by_stream(events), {"rows": [{"id": 2.0, "note": "n"}]})

    def test_no_form_of_a_secret_reaches_stderr_through_an_error(self):
        mock = self.echo_server()
        with socket.socket() as closed:  # bound and never listening: a connect is refused
            closed.bind(("127.0.0.1", 0))
            port = closed.getsockname()[1]
            cases = {f"paginator {kind} {location}": (kind, secrets, {"shape": "quote", "location": location}) for kind, secrets, _, location in self.echoed_credentials(mock)}
            for name, path, extra in (("status", "/fail", {"shape": "status"}), ("refused connect", "/data", {"port": port})):
                url = f"{mock.base if name == 'status' else f'https://127.0.0.1:{port}'}{'/fail' if name == 'status' else '/hook'}?sig=s3cret%20{TOKEN}"
                cases[f"{name} api_key"] = ("api_key", {"apiKey": "k3y 0123/+&=abc"}, {"path": path, **extra})
                cases[f"{name} url"] = ("url", {"url": url}, extra)
            for name, (kind, secrets, options) in cases.items():
                with self.subTest(name):
                    events, stderr = self.leaky(mock, kind, secrets, **options)
                    self.assertEqual([e.get("code") for e in events if e["type"] == "stream_failed"], ["source-error"], stderr)
                    self.assertIn("***", stderr, "the error did not quote the secret, so this proves nothing")
                    self.assert_not_said(stderr, secrets)

    def test_a_sources_own_code_over_a_refusal_it_wraps_is_the_streams(self):
        events, stderr = self.leaky(self.echo_server(), "bearer", {"token": TOKEN}, shape="coded")
        self.assertEqual([e.get("code") for e in events if e["type"] == "stream_failed"], ["stream-too-large"], stderr)
        self.assertIn("the source's reason (fix: the source's fix)", stderr)

    def test_a_secret_is_masked_whole_before_its_line_is_cut(self):
        mock = self.echo_server()
        oauth = {"clientId": "client-0123456789", "clientSecret": "secret-0123456789"}
        with socket.socket() as closed:  # bound and never listening: a connect is refused
            closed.bind(("127.0.0.1", 0))
            port = closed.getsockname()[1]
            # Hex that no other text holds 8 characters of; 350 of them straddle a cut at 400, and 3000 outrun any cut.
            for length in (350, 3000):
                secret = "".join(hashlib.sha256(f"{length} {i}".encode()).hexdigest() for i in range(length // 64 + 1))[:length]
                url = f"https://127.0.0.1:{port}/hook?sig={secret}"
                cases = {
                    "source error": ("bearer", {"token": secret}, {"shape": "quote"}, "source-error"),
                    "number column": ("bearer", {"token": secret}, {"echo": "auth", "note": "number"}, "type-mismatch"),
                    "refused connect": ("url", {"url": url}, {"port": port}, "source-error"),
                    "4xx": ("url", {"url": f"{mock.base}/fail?sig={secret}"}, {"shape": "status"}, "source-error"),
                    "issued, source error": ("oauth2_client_credentials", oauth, {"shape": "quote"}, "source-error"),
                    "issued, number column": ("oauth2_client_credentials", oauth, {"echo": "auth", "note": "number"}, "type-mismatch"),
                }
                for name, (kind, secrets, options, code) in cases.items():
                    with self.subTest(name, length=length):
                        mock.issued = secret
                        events, stderr = self.leaky(mock, kind, secrets, **options)
                        self.assertEqual([e.get("code") for e in events if e["type"] == "stream_failed"], [code], stderr)
                        unquoted = length > 2000 and code == "type-mismatch"  # too long to print, so its length stands for it
                        self.assertIn("a text of " if unquoted else "***", stderr, "the error did not quote the secret, so this proves nothing")
                        self.assert_no_piece(stderr, secret)

    def test_a_refused_hosts_detail_that_holds_a_secret_in_any_case_is_not_sent(self):
        mock = self.echo_server()
        secret = "TOK-0123456789ABCDEF"  # requests lower-cases a host
        oauth = {"clientId": "client-0123456789", "clientSecret": "secret-0123456789"}
        for kind, secrets in (("bearer", {"token": secret}), ("oauth2_client_credentials", oauth)):
            with self.subTest(kind):
                mock.issued, mock.next = secret, f"https://{secret}.evil.example/x"
                events, stderr = self.leaky(mock, kind, secrets, shape="next")
                failed = [e for e in events if e["type"] == "stream_failed"]
                self.assertEqual(failed, [{"type": "stream_failed", "stream": "rows", "range": 0, "code": "credential-host-refused"}], stderr)
                self.assertNotIn(secret.lower(), (json.dumps(events) + stderr).lower())
        mock.next = "https://evil.example/x"
        events, stderr = self.leaky(mock, "bearer", {"token": secret}, shape="next")
        self.assertEqual([e.get("detail") for e in events if e["type"] == "stream_failed"], ["evil.example:443"], stderr)
        self.assertNotIn("(fix:", stderr, "a refused host is not a value to declare a type for")

    def test_a_refused_token_request_says_its_own_fix(self):
        mock = self.echo_server()
        mock.token_status = 401
        events, stderr = self.leaky(mock, "oauth2_client_credentials", {"clientId": "client-0123456789", "clientSecret": "secret-0123456789"})
        self.assertEqual([e.get("code") for e in events if e["type"] == "stream_failed"], ["credential-rejected"], stderr)
        self.assertIn("(fix: check the credential's client id, secret and accessTokenUrl)", stderr)
        self.assertNotIn("declare a type", stderr)

    def test_a_built_in_whose_setting_the_manifest_refuses_fails_the_run_source_error_naming_the_key_and_never_the_value(self):
        https = "https://127.0.0.1/data"
        bad = "LEAKYVALUE bad"
        cases = {
            # Each rule kind url's manifest declares: type, pattern, enum, maxLength, minimum, additionalProperties and atLeastOne.
            "a null is unset": ({"url": None, "format": "csv"}, "secrets.url"),
            "type of a string": ({"url": https, "format": 7}, "format"),
            "url pattern": ({"url": "http://127.0.0.1/data"}, "settings.url"),
            "a query in the url": ({"url": https + "?token=LEAKYVALUE"}, "settings.url"),
            "pattern anchored to the whole value": ({"url": https + "\n"}, "settings.url"),
            "enum": ({"url": https, "format": bad}, "format"),
            "maxLength": ({"url": "https://127.0.0.1/" + "a" * 2048}, "settings.url"),
            "a key in another case": ({"url": https, "URL": https + "?token=LEAKYVALUE"}, "settings.URL"),
            "type of an object": ({"url": https, "options": [bad]}, "options"),
            "type of a boolean": ({"url": https, "options": {"header": bad}}, "options.header"),
            "type of an integer": ({"url": https, "options": {"skip": True}}, "options.skip"),
            "minimum": ({"url": https, "options": {"skip": -1}}, "options.skip"),
            "pattern of an option": ({"url": https, "options": {"delimiter": ";;"}}, "options.delimiter"),
            "pattern excluding the quote": ({"url": https, "options": {"delimiter": '"'}}, "options.delimiter"),
            "additionalProperties": ({"url": https, "options": {bad: 1}}, "options"),
            "additionalProperties as a type": ({"url": https, "params": {"page": 7}}, "params"),
            "atLeastOne": ({"format": "csv"}, "secrets.url"),
        }
        for label, (settings, key) in cases.items():
            with self.subTest(label):
                code, stderr = self.refused_run(self.run_input("url", settings=settings, streams=[self.stream("file")]))
                self.assertEqual(code, "source-error")
                self.assertIn(key, stderr)
                self.assertNotIn("LEAKYVALUE", stderr)

    def test_a_redirect_a_built_in_parses_while_it_reads_keeps_its_source_error(self):
        body, columns, _ = self.url_files()["csv"]
        mock = self.tls_mock(body)
        run = self.url_input(mock, "csv", columns)
        mock.redirect = "http://127.0.0.1/plain"  # `_parse` refuses it, but after the file is read from
        events, _ = self.run_to_end(run)
        self.assertEqual([(e["type"], e.get("code")) for e in events[1:]], [("planned", None), ("stream_failed", "source-error"), ("finished", None)])
        self.assertEqual(mock.hits, ["/data"])

    def test_a_built_in_that_raises_while_it_reads_is_source_error(self):
        events, _ = self.run_to_end(self.run_input("midway", streams=[self.column_stream("rows", [("id", "number")])]))
        self.assertEqual([(e["type"], e.get("code")) for e in events[1:]], [("planned", None), ("stream_failed", "source-error"), ("finished", None)])

    def test_a_sources_temporary_files_are_in_the_dlt_directory_the_host_counts_and_removes(self):
        events, _ = self.run_to_end(self.run_input("tempdir", streams=[self.column_stream("where", [("path", "string"), ("mode", "string"), ("installers", "string")])]))
        self.assert_clean(events)
        # Group-writable, so the host can remove a 0600 file in it; and the child sees UV_OFFLINE and PIP_NO_INDEX, so a source's installer stays off the network.
        self.assertEqual(self.rows_by_stream(events)["where"], [{"path": str(self.staging / "dlt" / "tmp"), "mode": "0o775", "installers": "11"}])
        self.assertEqual(self.leftovers(), [])


if __name__ == "__main__":
    unittest.main()
