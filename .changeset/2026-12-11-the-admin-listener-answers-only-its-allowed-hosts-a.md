---
"@malloy-publisher/server": minor
---

The admin listener answers only its allowed hosts and same-origin browsers

**[breaking] A `Host` the admin listener does not allow, and a cross-origin browser request, are refused with 403.** The admin API (`PUBLISHER_ADMIN_PORT`) answers a `Host` of `localhost`, an address in `127.0.0.0/8`, `[::1]` or a name in the new `admin.allowedHosts` setting (`PUBLISHER_ADMIN_ALLOWED_HOSTS`, `--admin-allowed-hosts`, comma-separated; compared by name alone, in any case and with or without one trailing dot), and refuses any other, an empty one (HTTP/1.1 with no `Host` at all is answered `400` by the HTTP parser), and `0.0.0.0`, with `403 HOST_NOT_ALLOWED`. A request carrying an `Origin` other than the listener's own, or a `Sec-Fetch-Site` other than `same-origin` or `none`, is refused with `403 CROSS_ORIGIN_REFUSED`. A request with neither header, as `curl`, a script or the control plane sends, passes. A request to `/health*`, or to `/metrics` on an admin-only process, with neither header answers an IP-literal `Host` (a probe or scrape by pod IP); otherwise the listener's checks apply there too, so a DNS name that is not loopback or listed is refused on them as on any route. Every response carries `Content-Security-Policy: frame-ancestors 'none'`, and none carries CORS headers. A page that reaches the listener through a DNS name it controls (DNS rebinding), or from another origin, can no longer drive it.

**What to do.**

- A deployment that reaches the admin port by a name other than loopback sets `admin.allowedHosts` to every name its callers use: the Kubernetes service name, or `host.docker.internal` when a container calls the host's listener (`PUBLISHER_ADMIN_ALLOWED_HOSTS=host.docker.internal`). An entry is a hostname, an IPv4 address or a bracketed IPv6 address, with no scheme, port or path and no leading `.` or `*`; any other value fails startup. Startup logs a warning when `PUBLISHER_ADMIN_HOST` is off loopback and the list is empty.
- A client must not send a foreign `Origin`. A browser page served from another origin, such as a dev server on `localhost:3000`, is now refused.
- A proxy that rewrites `Host` owns the host check, and a browser behind a TLS-terminating proxy is refused, because its `Origin` is `https` and the listener's is `http`. There is no setting to allow either.

See [docs/ducklake.md](https://github.com/malloydata/publisher/blob/main/docs/ducklake.md#managing-ducklake-catalogs-the-admin-api) and [docs/security-posture.md](https://github.com/malloydata/publisher/blob/main/docs/security-posture.md).
