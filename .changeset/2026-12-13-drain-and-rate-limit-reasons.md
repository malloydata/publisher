---
"@malloy-publisher/server": patch
---

The drain 503 and the rate limiter's 429 name a reason, and /api/v0/status is never rate-limited

After SIGTERM's drain window, the 503 every route but the probes answers now carries `code: 503` and `reason: SERVER_DRAINING`; the opt-in rate limiter's 429 carries `reason: RATE_LIMITED`. `/api/v0/status` is exempt from the rate limiter, as `/health*` and `/metrics` are, so user traffic cannot throttle the control plane's poll. See [docs/api-overview.md](docs/api-overview.md).
