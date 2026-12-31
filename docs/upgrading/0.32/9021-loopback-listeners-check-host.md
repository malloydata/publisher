---
section: operators
breaking: yes
situation: (0.32.6) A request to the MCP listener or the main API, while that listener is bound to loopback (MCP by default, the main API with `--host 127.0.0.1`) and no bearer token is set, whose `Host` is a name other than `localhost`
before: it is answered
after: it is answered `403` with `reason: HOST_NOT_ALLOWED`. `localhost`, any address in `127.0.0.0/8`, `[::1]` and any other IP address are answered as before, and so is a listener bound to any other address, `0.0.0.0` included ([the trust boundary](../../security-posture.md#the-trust-boundary))
action: nothing for a client that connects to `localhost` or `127.0.0.1`. A proxy or tunnel on the same machine that passes its caller's `Host` through sends `Host: localhost` instead, or set `auth.bearerTokens`. From a container, use the host's IP address in place of `host.docker.internal`. In place of a name of your own for this machine in the hosts file, or a name that ends in `.localhost`, use `localhost`
check: Find proxies, tunnels, containers and hosts-file names that reach a loopback-bound Publisher under a name other than `localhost`.
---
