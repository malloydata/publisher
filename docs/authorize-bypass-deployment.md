<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Deploying with the authorize bypass

Publisher accepts a request header that **skips gate evaluation on both routes** — the
`#(authorize)` lock as well as the `#(access_filter)` row filter:

```
x-publisher-bypass-authorize: <the configured secret>
```

The header is honoured only when `PUBLISHER_AUTHORIZE_BYPASS_SECRET` is set on the server and
the header carries exactly that value. With the variable unset the bypass is refused outright,
whatever the header says, and gates are enforced.

It exists so a data-management caller can scan a gated source — an indexer is a machine identity
with no givens, so a gated source returns 403 and is never indexed, which turns an author's
`#(index)` tag into an empty index. [docs/authorize.md § Authorize
bypass](authorize.md#authorize-bypass-for-trusted-data-management-callers) covers the semantics
(only gates are skipped; `where:`, caps, and restricted mode are untouched).

This page is for whoever operates the deployment. There is exactly one thing you must do.

## Strip it at the edge

**Publisher does not authenticate anything and does not bound who may send this header.** The name
and value are documented — here and in every copy of these docs — so treat them as known to
everyone. Whether a gate holds is therefore a property of your edge, not of Publisher.

If untrusted callers can reach Publisher through a proxy that forwards unrecognized request
headers — which many do by default — then an end user can set this header on their own request, it
rides through, and the gate is off. No guessing involved.

So: **clear it on every inbound request at your gateway**, and let it be set only by the internal
caller that needs it, on the internal hop.

### Prefer an allowlist over a blocklist

Clearing this one header is the minimum. It is also one forgotten header away from a hole the next
time Publisher (or anything else behind the same gateway) grows a control of this shape.

The durable posture is to **forward only the headers you recognize** and drop the rest. If your
gateway already does that, this is close to a non-issue for you — but confirm it rather than assume
it, because nothing in Publisher will tell you when it is wrong.

If you can only blocklist, clear **both** spellings. Gateways that accept underscores in header
names treat `x_publisher_bypass_authorize` as a distinct header, and directives generally match
case-insensitively but not across `-`/`_`:

```nginx
# ingress-nginx / nginx with the headers-more module, in the server context
more_clear_input_headers "X-Publisher-Bypass-Authorize" "X_Publisher_Bypass_Authorize";
```

`proxy_set_header ... ""` is **not** a substitute in nginx: directives set inside a `location`
block override inherited ones, so a server-level `proxy_set_header` silently does nothing once any
lower level defines its own. Verify whatever you write actually takes effect — a snippet that
no-ops is worse than not claiming the control, because it reads as protection.

### What this does and does not protect

Publisher has no tenant boundary of its own, so your application's authorization still decides
which packages a caller reaches. What the header removes is the **in-model** gating: role- or
row-level policy _within_ data the caller is otherwise entitled to reach. That is the residual
case to reason about if the strip is missing — not cross-tenant access.

## Tell whether a bypass happened

Two signals, emitted together on every skipped gate.

**Counter** — `publisher_authorize_bypass_total`, labelled `entry_point` (`source` | `runnable`).
This is the alertable one. Any nonzero rate from a path that should not be using the bypass is a
finding. Two cautions:

- Alert on the **sum**, not on a ratio. `runnable` fires once per bypassed query; `source` fires
  once for the run target resolved before compile, locked or not, plus once for each additional
  locked name, so one query can tick `source` more than once.
- The counter has no org / package / source labels, deliberately — they are unbounded cardinality.
  They are on the log line.

**Log line** — `authorize bypass`, at info, with `entryPoint`, `sourceName`, `modelPath`, and
`packageName`. This is what an investigation reads once the counter moves. `sourceName` is
`"(query)"` when the target could not be resolved.

Neither signal records _who_ sent the header — Publisher does not know. If you need caller
attribution, log it at the hop that sets the header, and join on package + model.

Four other counters are not bypass signals — they cover gate outcomes on requests that did _not_
bypass, and one that fires at load — but are worth knowing apart from
`publisher_authorize_bypass_total` when reading a dashboard:
`publisher_authorize_row_level_total` (labelled `decision`: `denied_by_gate` |
`empty_after_filter`) and `publisher_authorize_row_level_rejected_total` (labelled `cause`) cover
row-level gates; `publisher_authorize_guard_rejected_total` (labelled `field` and `match`, the latter `lexed` or
`whole_text`) counts 400s for a
caller-declared `#(access_filter)` annotation; and `publisher_authorize_admit_all_total` (labelled
`route`) counts the sources that declare an unconditional `true` admit-all, at package load. That
last one is the other side of this page's concern — the bypass header turns every gate off for one
request, an admit-all turns one gate off for every request — so read the two together. See
[authorize.md § Gate metrics](authorize.md#gate-metrics) for the full label
values.

## Rotating the secret

Callers and servers rarely restart at the same moment, so changing the secret in one step leaves a
window where some callers present a value some servers no longer accept, and their bypassed requests
are refused. To rotate without that window, the server accepts a second, previous secret for as long
as `PUBLISHER_AUTHORIZE_BYPASS_SECRET_PREVIOUS` is set:

1. On every server, set `PUBLISHER_AUTHORIZE_BYPASS_SECRET_PREVIOUS` to the current secret and
   `PUBLISHER_AUTHORIZE_BYPASS_SECRET` to the new one, and restart. Callers still sending the old
   secret are admitted.
2. Move every caller to the new secret.
3. When `publisher_authorize_bypass_previous_secret_total` has stopped increasing on every server
   for longer than your least frequent caller runs (a full indexing cycle, say), unset
   `PUBLISHER_AUTHORIZE_BYPASS_SECRET_PREVIOUS` and restart. The counter is cumulative per process,
   so it stays above zero until a restart: watch its increase, not its value.

The previous secret is compared the same way as the current one, exactly and in constant time, and it
is ignored while `PUBLISHER_AUTHORIZE_BYPASS_SECRET` is unset. Leave it set only for the rotation: until
it is unset, the old secret still turns the gates off.

## If you do not need it

There is no flag to disable it, and adding one would be a false comfort: a flag lives in the same
process a compromised caller is already talking to, whereas the edge strip is a different trust
domain. If no caller in your deployment needs a bypass, strip the header inbound and nothing will
ever set it.

## Where this is going

The bypass is an interim answer. The shape that keeps the decision with the model author is
identity-bound givens ([docs/authorize.md § Security
model](authorize.md#security-model)) — a reserved system given the caller cannot set, so an author
writes `#(access_filter) $ROLE = 'analyst' or $SYSTEM_CALLER = 'indexer'` and a source they never opted
in stays gated. This header instead removes gating globally for callers you trust wholesale.
When identity-bound givens land, expect this to narrow or be withdrawn.
