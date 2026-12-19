---
"@malloy-publisher/server": patch
---

The authorize-bypass secret can rotate without a window where callers and servers disagree

**[feat] A previous authorize-bypass secret, `authorize.bypassSecretPrevious` (`PUBLISHER_AUTHORIZE_BYPASS_SECRET_PREVIOUS`).** The `x-publisher-bypass-authorize` header is accepted with it as well as with `authorize.bypassSecret`, compared the same way: exactly and in constant time. It is ignored while `authorize.bypassSecret` is unset. Each request it admits counts in `publisher_authorize_bypass_previous_secret_total`. Rotating the secret no longer has to change callers and servers at the same moment: set the previous secret to the old value and the current one to the new, move every caller, then unset the previous secret once the counter has stopped increasing on every server for a full caller cycle ([authorize-bypass-deployment.md § Rotating the secret](docs/authorize-bypass-deployment.md#rotating-the-secret)). **What to do:** nothing unless you rotate; leave it unset otherwise, since it turns gates off exactly as the current secret does.

Covers #2204
