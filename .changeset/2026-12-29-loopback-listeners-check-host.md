---
"@malloy-publisher/server": patch
---

A listener bound to loopback answers only a loopback or IP-address Host

**[breaking] While the MCP listener or the main API is bound to loopback, a request whose `Host` is any other name is answered `403`, `reason: HOST_NOT_ALLOWED`.** MCP binds loopback by default; the main API does with `--host 127.0.0.1`, as a scaffolded workspace's `npm start` runs it. `localhost`, any address in `127.0.0.0/8`, `[::1]` and any other IP address are answered as before. A listener bound to any other address, `0.0.0.0` included, is unchanged, and so is one with `auth.bearerTokens` set.

**What to do.** Nothing, for a client that connects to `localhost` or `127.0.0.1`. Otherwise:

- A reverse proxy or tunnel on the same machine that passes its caller's `Host` through sends `Host: localhost` instead, or set `auth.bearerTokens`.
- A container that reaches the host's listener as `host.docker.internal` uses the host's IP address instead.
- A name of your own for this machine in the hosts file: use `localhost`.

See [docs/security-posture.md](https://github.com/malloydata/publisher/blob/main/docs/security-posture.md#the-trust-boundary).
