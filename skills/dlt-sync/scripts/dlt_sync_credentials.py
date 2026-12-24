"""A run's credential: the sessions a built-in makes its requests with, and the places its secret may go.

A built-in never reads a secret. It asks its `PullRequest.session`, a `CredentialSession`, for a `requests` session that carries the credential (`open`) and for
the address to fetch (`address`), and `CheckedAdapter` judges every request such a session sends. `secret_forms` lists what the runner keeps out of rows and output.

Loaded by path as `dlt_sync_support.py` is, and kept apart from it because it imports `requests` and dlt, which support cannot.
"""
from __future__ import annotations

import contextlib
import os
from base64 import b64encode
from collections.abc import Iterator, Mapping
from typing import Any
from urllib.parse import urljoin, urlsplit

import pendulum
import requests
from dlt.sources.helpers.rest_client.auth import APIKeyAuth, BearerTokenAuth, HttpBasicAuth, OAuth2ClientCredentials
from requests.adapters import HTTPAdapter
from requests.sessions import SessionRedirectMixin
from requests.utils import requote_uri
from urllib3 import HTTPResponse
from urllib3.exceptions import LocationParseError, ProtocolError
from urllib3.response import GzipDecoderState
from urllib3.util import parse_url
from urllib3.util.retry import Retry

import dlt_sync_support

Refusal = dlt_sync_support.Refusal
TOKEN_TIMEOUT = (10, 60)
TOKEN_MAX_BYTES = 1 << 20
MAX_TOKEN_LIFE = 10**9
DEFAULT_PORTS = {"http": 80, "https": 443}
# What `accessTokenRequestData` may not set: dlt spreads it over the grant.
GRANT_KEYS = frozenset({"grant_type", "client_id", "client_secret"})


def secret_forms(kind: str | None, secrets: Mapping[str, str]) -> set[str]:
    """Every form the secrets of a `kind` credential take, but for a token issued mid-run: the only list.

    A `clientId`, and a `username` beside a `password`, are names that rows may hold, not secrets."""
    if kind == "http_basic":
        username, password = secrets["username"], secrets.get("password", "")
        values = [password or username, b64encode(f"{username}:{password}".encode()).decode()]
    elif kind == "oauth2_client_credentials":
        values = [secrets["clientSecret"]]
    else:
        values = list(secrets.values())
        if kind == "url":  # as the request sends it, which is all a connection error prints
            with contextlib.suppress(requests.RequestException, ValueError):
                sent = requests.Request("GET", secrets["url"]).prepare().path_url
                values += [sent, dlt_sync_support.lower_hex(sent)]
    return {form for value in values for form in dlt_sync_support.encodings(value)}


def parse_address(url: str, schemes: tuple[str, ...] = ("https",)) -> Any:
    """The url as urllib3, and so requests, reads it; a `\\` or `@` in the authority, which parsers read differently, is refused."""
    if any(ord(c) <= 0x20 or ord(c) == 0x7F for c in url):
        raise ValueError("a url holds no whitespace or control character")
    authority = url.partition("://")[2]
    for end in "/?#":
        authority = authority.split(end, 1)[0]
    if "\\" in authority or "@" in authority:
        raise ValueError("a url holds no userinfo or backslash in its authority")
    try:
        parsed = parse_url(url)
    except LocationParseError:
        raise ValueError("a url must parse") from None
    if parsed.scheme not in schemes or not parsed.host:
        raise ValueError(f"a url needs a host and one of the schemes {', '.join(schemes)}")
    return parsed


def origin_of(url: str) -> tuple[str, str, int]:
    """(scheme, host, port) `requests` connects to; ValueError where its parser and urllib3's may differ."""
    parsed = parse_address(url, tuple(DEFAULT_PORTS))
    split = urlsplit(url)  # what `HTTPAdapter` takes the host and port of
    host = split.hostname or ""
    if host != parsed.host.strip("[]").lower() or split.port != parsed.port:
        raise ValueError("a url's host must read one way")
    return split.scheme, host, split.port or DEFAULT_PORTS[split.scheme]


def _listed(entry: str) -> tuple[str, int]:
    """A credential's `hosts` entry as (host, port)."""
    host, colon, port = entry.partition(":")
    return host, int(port) if colon else 443


def _not_allowed(what: str, where: tuple[str, str, int] | None) -> Exception:
    return Refusal(what, None, "credential-host-refused", dlt_sync_support.host_port(*where[1:]) if where else None)


def _redirect_target(url: str, response: requests.Response) -> tuple[str, str, int] | None:
    """Where `requests` follows this redirect of `url`, rewritten as its `resolve_redirects` rewrites it; None where that is not one place."""
    try:
        location = SessionRedirectMixin().get_redirect_target(response)  # reads the latin-1 header as UTF-8
        return origin_of(urljoin(url, requote_uri(urlsplit(location).geturl())))
    except ValueError:
        return None


def _guard_refusal(error: BaseException | None) -> BaseException | None:
    """The child's socket guard's refusal in `error`'s cause chain: its `NonPublicAddress`, which this module cannot import."""
    return next((cause for cause in dlt_sync_support.causes(error) if getattr(cause, "child_code", None) == "source-address-refused"), None)


class _Retry(Retry):
    """A connect the socket guard refuses is not tried again: the refusal leaves urllib3 as itself."""

    def increment(self, method: Any = None, url: Any = None, response: Any = None, error: Any = None, _pool: Any = None, _stacktrace: Any = None) -> Retry:
        if refused := _guard_refusal(error):
            raise refused
        return super().increment(method, url, response, error, _pool, _stacktrace)


class CheckedAdapter(HTTPAdapter):
    """The one place every request passes, url.py's own calls of the adapter included: it judges the prepared url and raises `Refusal`, which nothing retries.

    `hosts` are the credential's (host, port) pairs, None without one; `origin` the only (scheme, host, port) a source allows; `only` the one prepared url a token request goes to;
    `page_max` the most a response may hold once decoded, for one that is parsed whole; `issued` the auth whose issued token the requests carry."""

    def __init__(self, hosts: frozenset[tuple[str, int]] | None = None, origin: tuple[str, str, int] | None = None, only: str | None = None, retries: Mapping[str, Any] | None = None, page_max: int | None = None, issued: _ClientCredentials | None = None) -> None:
        super().__init__(max_retries=_Retry(**(retries or {"total": 0, "read": False})))
        self.hosts, self.origin, self.only, self.page_max, self.issued = hosts, origin, only, page_max, issued

    def send(self, request: requests.PreparedRequest, stream: bool = False, timeout: Any = None, verify: Any = True, cert: Any = None, proxies: Any = None) -> requests.Response:
        try:
            where = origin_of(request.url)
        except ValueError:
            raise _not_allowed("a url whose host does not read one way is refused", None) from None
        secret = self.hosts is not None or self.only is not None
        if (secret or self.origin is not None) and where[1].endswith("."):  # a `hosts` entry may end in one, and it names the same host as without
            raise _not_allowed("a host with a trailing dot is refused", where)
        if secret and (where[0] != "https" or not verify):  # urllib3 verifies nothing for None, 0 or "" either
            raise _not_allowed("a credential goes over verified TLS only", where)
        if self.hosts is not None and where[1:] not in self.hosts:
            raise _not_allowed("a request to a host the credential does not list is refused", where)
        if self.only is not None and request.url != self.only:
            raise _not_allowed("a token request goes to the accessTokenUrl only", where)
        if self.origin is not None and where != self.origin:
            raise _not_allowed("a request off the source's base_url is refused", where)
        try:
            response = super().send(request, stream=stream, timeout=timeout, verify=verify, cert=cert, proxies=proxies)
        except requests.ConnectionError as error:
            if not _guard_refusal(error):
                raise
            raise Refusal("the address is not one the child connects to", None, "source-address-refused", dlt_sync_support.host_port(*where[1:])) from None
        if isinstance(response.raw, HTTPResponse):
            _require_the_end(response.raw)
        if secret and response.is_redirect:
            target = _redirect_target(request.url, response)
            if target != where or self.only is not None:  # to another host, listed or not; a token request is never redirected
                response.close()
                raise _not_allowed("a redirect of a request that carries a credential to another host is refused", target)
        if self.issued is not None:
            self.issued.judge(response, request.headers.get("Authorization"))
        if self.page_max is not None:
            over = f"is over {self.page_max >> 20} MiB decoded"
            page = Refusal(f"a page {over}", "ask for fewer rows a page, or read a file that large with url", "stream-too-large")
            _read_capped(response, self.page_max, page if self.only is None else Refusal(f"the token answer {over}"))  # here, as dlt decodes a whole body before its first response hook
        return response


def _require_the_end(raw: HTTPResponse) -> None:
    """A compressed body that stops before its own end fails as a chunked one does: urllib3 hands over what it has decoded and says nothing."""
    stream = raw.stream

    def whole(*args: Any, **kwargs: Any) -> Iterator[bytes]:
        yield from stream(*args, **kwargs)
        if not raw._has_decoded_content and (raw.chunked or raw.length_remaining == 0):
            return  # no body, as its framing says
        for decoder in getattr(raw._decoder, "_decoders", [raw._decoder]):
            swallows = getattr(decoder, "_state", None) == GzipDecoderState.SWALLOW_DATA  # past the last member, where gzip allows padding
            if not swallows and not getattr(getattr(decoder, "_obj", None), "eof", True):
                raise ProtocolError("Response ended prematurely")

    raw.stream = whole


def _read_capped(response: requests.Response, most: int, over: Refusal) -> None:
    """The body, failed as `over` past `most` bytes as it is decoded, so a compressed one is never inflated whole."""
    chunks, size = [], 0
    for chunk in response.iter_content(1 << 20):
        size += len(chunk)
        if size > most:
            response.close()
            raise over
        chunks.append(chunk)
    response._content = b"".join(chunks)


def _mounted(session: requests.Session, auth: Any, adapter: CheckedAdapter) -> requests.Session:
    os.environ["NETRC"] = os.devnull  # else requests adds a netrc entry's auth where the session has none, and after a redirect
    session.adapters.clear()  # a longer prefix of the handed session's would pass the adapter by
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.auth = auth
    return session


class _ClientCredentials(OAuth2ClientCredentials):
    """dlt's client credentials grant, with a failed or tokenless answer refused: dlt would send the token "None"."""

    accepted = None  # the Authorization header last answered with a 2xx: a redirect or a 5xx may come before the token is read

    def judge(self, response: requests.Response, sent: str | None) -> None:
        """Fails a 401 on a token the API took earlier in this run: the token ended early, and the client that asked for it was not refused."""
        if 200 <= response.status_code < 300:
            self.accepted = sent
        elif response.status_code == 401 and sent == self.accepted:
            response.close()
            raise Refusal("the source answered 401 to a token it accepted earlier in this pull", "run again: the next pull asks for a new token")

    def obtain_token(self) -> None:
        response = self.session.post(self.access_token_url, timeout=TOKEN_TIMEOUT, **self.build_access_token_request())
        rejected = Refusal("the token request did not give an access token", "check the credential's client id, secret and accessTokenUrl", "credential-rejected")
        status = response.status_code
        if not 200 <= status < 300:
            code = dlt_sync_support.http_code(status, response.headers)
            if code == "credential-rejected" or status == 400 or (status == 403 and code == "source-inaccessible"):  # a token endpoint refuses the client itself with a 400 or 403 too
                raise rejected
            raise Refusal(f"the token request failed with {status}", "check the credential's accessTokenUrl" if status == 404 else None, code)
        try:
            body = response.json()
            token = body["access_token"]
        except (ValueError, KeyError, TypeError):
            raise rejected from None
        if not isinstance(token, str) or not token:
            raise rejected
        self.forms.update(dlt_sync_support.encodings(token))  # before any request carries it
        self.access_token = token
        self.token_expiry = pendulum.now().add(seconds=self.parse_expiration_in_seconds(body))

    def parse_expiration_in_seconds(self, response_json: Any) -> int:
        """How long to hold the token: its life, or dlt's default where `expires_in` is no positive number, less a margin so none lapses on its way."""
        given = response_json.get("expires_in")
        try:
            life = 0 if isinstance(given, bool) else int(given)
        except (TypeError, ValueError, OverflowError):
            life = 0
        if life <= 0:
            life = int(self.default_token_expiration)
        life = min(life, MAX_TOKEN_LIFE)  # a longer one overflows the clock
        return life - min(30, life // 2)


def _auth_of(kind: str, auth: Mapping[str, Any], secrets: Mapping[str, str], forms: set[str]) -> Any:
    """The credential as dlt's auth, marked resolved so dlt never refills a field from a `CREDENTIALS__*` variable; None for a `url` credential, whose secret is the address."""
    if kind == "url":
        return None
    if kind == "bearer":
        made: Any = BearerTokenAuth(token=secrets["token"])
    elif kind == "api_key":
        made = APIKeyAuth(name=auth["name"], api_key=secrets["apiKey"], location=auth["location"])
    elif kind == "http_basic":
        made = HttpBasicAuth(username=secrets["username"], password=secrets.get("password", ""))
    else:
        data = dict(auth.get("accessTokenRequestData", {}))
        if overridden := sorted(GRANT_KEYS & data.keys()):
            raise Refusal(f"the credential's accessTokenRequestData may not set {', '.join(overridden)}")
        url = auth["accessTokenUrl"]
        session = _mounted(requests.Session(), None, CheckedAdapter(only=requests.Request("POST", url).prepare().url, page_max=TOKEN_MAX_BYTES))
        made = _ClientCredentials(access_token_url=url, client_id=secrets["clientId"], client_secret=secrets["clientSecret"], access_token_request_data=data, session=session)
        made.forms = forms
    return made.resolve()


class CredentialSession:
    """What a built-in makes its requests with: the run's credential, and the hosts its secret may go to.

    There with or without a credential; without one a session carries no auth, and only its `origin` and the child's socket guard hold it."""

    def __init__(self, credential: Mapping[str, Any] | None = None, secrets: Mapping[str, str] | None = None, forms: set[str] | None = None) -> None:
        """`forms` is the run's live set of secret forms, which this session fills: the credential's now, and each issued token's when it is issued."""
        secrets = secrets or {}
        forms = set() if forms is None else forms
        auth = credential.get("auth", {}) if credential else {}
        self.kind = auth.get("type", "bearer") if credential else None
        forms.update(secret_forms(self.kind, secrets))
        self.forms = forms
        self._hosts = frozenset(_listed(host) for host in credential["hosts"]) if credential else None
        self._auth = _auth_of(self.kind, auth, secrets, forms) if credential else None
        #: (header or query, name) of what the auth adds to a request, so a source refuses a setting of the same name; None with no auth
        self.sends = None if self._auth is None else (auth["location"], auth["name"]) if self.kind == "api_key" else ("header", "Authorization")
        self._url = secrets.get("url")

    def address(self, setting: str | None) -> str | None:
        """Where a `url` source fetches from: a `url` credential's secret address, else `setting`."""
        return self._url if self.kind == "url" else setting

    def open(self, session: requests.Session | None = None, *, origin: str | None = None, retries: Mapping[str, Any] | None = None, page_max: int | None = None) -> requests.Session:
        """`session`, or a new one, with the credential's auth and a `CheckedAdapter` on it.

        `origin` is a url whose scheme, host and port are then the only ones reached; `retries` are urllib3 `Retry` arguments, none by default; `page_max` is `CheckedAdapter`'s."""
        adapter = CheckedAdapter(self._hosts, origin_of(origin) if origin else None, retries=retries, page_max=page_max, issued=self._auth if self.kind == "oauth2_client_credentials" else None)
        return _mounted(session or requests.Session(), self._auth, adapter)
