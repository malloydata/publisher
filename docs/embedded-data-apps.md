<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# React SDK (internal / advanced)

> **Heads up:** `@malloy-publisher/sdk` is the React component library the **Publisher Console is
> built from** — it's an internal building block, not a supported path for external integration, and its
> component API can change between releases without notice. For putting analytics in front of users,
> prefer the two supported paths below. This page is kept for the curious and for advanced users
> who accept that tradeoff.

## Ways to surface analytics (start here)

| Path | Use it when | Doc |
| --- | --- | --- |
| **Publisher Console** | You want zero-code exploration and sharing — the no-code Explorer, notebooks, and dashboards, out of the box. | [console.md](console.md) |
| **HTML data apps** | You want a page of your own design with no build step, shipped inside a package and served by Publisher. | [html-data-apps.md](html-data-apps.md) |
| **REST / MCP APIs** | You're building your own application or agent against the data programmatically. | [api-overview.md](api-overview.md) · [ai-agents.md](ai-agents.md) |
| _React SDK (this page)_ | _You specifically need React components and accept the internal/unstable-API tradeoff._ | — |

## What the SDK is

A React component library (`ServerProvider`, `QueryResult`, `Report`, `Model`, page components, filter
widgets) that talks to Publisher's REST API and renders results with Malloy Render. The
[`Publisher Console`](../packages/app) is composed entirely from it. Because it's the Console's
internal toolkit, breaking changes ride along with Console redesigns.

## Hosting an HTML data app from React

A React host that renders an [HTML data app](html-data-apps.md) in its own `<iframe>` (rather than
through `Publisher.embed`) uses `createDataAppBridge` from the SDK, the host side of the
[data-app event bus](html-data-apps.md#talking-to-the-host).

The page proves the nonce that is in the URL it loaded, so the nonce has to exist before the
iframe's `src` does, and the bridge has to be given that same nonce. In React, make it once per
mount, put it in `src`, and create the bridge in an effect once the element is there. Read
`getToken` through a ref: the bridge calls it again each time a token is needed, so the effect
should not depend on it, and a new function must not rebuild the bridge:

```tsx
import { useEffect, useMemo, useRef, useState } from "react";
import {
   createDataAppBridge,
   createDataAppNonce,
   withDataAppNonce,
   type DataAppBridge,
} from "@malloy-publisher/sdk";

function DataApp({ src, mintToken }: { src: string; mintToken: () => Promise<string> }) {
   const iframeRef = useRef<HTMLIFrameElement>(null);
   const [bridge, setBridge] = useState<DataAppBridge>();
   // The bridge calls getToken each time a token is needed; the ref keeps the effect from re-running when mintToken changes.
   const tokenRef = useRef(mintToken);
   useEffect(() => {
      tokenRef.current = mintToken;
   }, [mintToken]);
   // One nonce per mounted frame. A new src gets a new frame (the key below), so a new nonce.
   const nonce = useMemo(() => createDataAppNonce(), [src]);
   const frameSrc = useMemo(() => withDataAppNonce(src, nonce), [src, nonce]);

   useEffect(() => {
      const b = createDataAppBridge(iframeRef.current!, {
         src,
         nonce, // the one frameSrc carries; a fresh random nonce would never match the page
         getToken: () => tokenRef.current(),
      });
      setBridge(b);
      return () => b.destroy();
   }, [src, nonce]);

   return (
      <iframe
         key={frameSrc}
         ref={iframeRef}
         src={frameSrc}
         sandbox="allow-scripts allow-same-origin allow-forms"
      />
   );
}
// `bridge` is the state set above (undefined until the effect has run). From a handler in this component:
//   await bridge?.send("givens.set", { givens: { region: "EMEA" } });
//   const off = bridge?.on("query.ran", (ran) => log(ran.modelPath, ran.rowCount));
```

Options are `src` (a string or a `URL`, or `origin` instead; it must have an http(s) origin, since every post names that exact
origin, and a blank one is refused), `getToken` and `nonce` (a blank or non-string one throws a
`TypeError`, since a same-origin document in the frame could match it without ever seeing the real one).

`getToken` returns the page's bearer token, or a promise of it. It goes to the page in the reply
that binds it and in the reply to the page's `auth.token.request`, in place of an `embed_token` in
the URL; without it that request is answered `unhandled` and the page's 401 fails at once. A
`getToken` that has not settled in 10 s is dropped: the bind goes without a token (the page's first
query runs without one, and a 401 then asks for one), and a late result is ignored. A `getToken`
that throws or rejects answers the page's token request with `handler_error` and the message
`getToken failed`: the cause is logged on the host with `console.error` and never sent. One that fails
or does not settle in 10 s at the bind is logged the same way, and the bind goes without a token.
A `getToken` that resolves to an empty string or to anything but a string counts as failed too. **The
host never pushes a fresh token**, so a long-lived page pays one 401 plus one token request each
time its token expires. Size token lifetimes for that.

The page's first query waits for the bind at most 5 s. A `getToken` slower than that lets the
query leave without the token or the host's givens, and the 401 retry then adds both. Mint or
cache the token before the frame mounts.

The bridge answers only a port it transferred to that iframe, and a proof that carries the nonce.
Pass `nonce` whenever the bridge is created again for an iframe that has already loaded: the page
reads its nonce once at load, so a bridge with a new random one could never match it. Keep one
bridge per iframe at a time, and `destroy()` the old one before creating the next. A bridge says
hello when it is created, which covers an iframe that has already loaded, and again on each offer
from the page and each `load`. Each bridge has its own random `host` id: the page links to one host,
so a new bridge's hello replaces the link and the page proves to it afresh; the events the page emits
meanwhile queue, and post to the new bridge at its bind. It returns `{ nonce, send, on, ready, handles, destroy }` and the SDK
exports `withDataAppNonce(src, nonce)` and the envelope and payload types (`PublisherEnvelope`,
`PublisherPayloads`, `PublisherReplyPayloads`, `PublisherQueryRan`). A host `on` takes `app.*`, `query.ran`,
`givens.changed`, `version.unavailable` and `handles.changed`, and `send` takes `app.*` and
`givens.set`; any other type throws a `TypeError`. A `givens.set`'s `givens` is an object carrying only strings, finite numbers, booleans, `null`, and dense arrays and plain
objects of them; `undefined` (where the page's own `setGivens` would drop the key), a `Date`, `Map` or class instance, a sparse
array, `NaN`, a bigint, a function, a cycle, `givens` as an array, a scalar or missing, or a `toJSON` at any level of the patch rejects with a `TypeError` at once and the
bridge holds nothing of it. The patch is copied at the `send`. The bridge holds what the page last reported, plus its own `givens.set` sends still pending over it, in send order; until the page first reports on a link, the givens that link's bind carried stand in for its report, and sends merged before that bind are part of them. The host rebuilds this when the page reports, when it answers a `givens.set` successfully, and when the link starts taking `givens.set` (until then only the host's own sends change it); a `givens.set` that fails (an error, `unhandled`) or times out stays held until the next rebuild. A given the host removes returns to the page's default after a reload. `query.ran`
carries each query's text and givens to the host. Call `destroy()` when the iframe unmounts. A `send` waits until the page's link has seen
the bridge's newest hello, so a send made after the iframe's load goes to the document that load
made: queued sends flush once the link has seen that hello, at the proof when the proof names it,
ahead of the bind, and otherwise at the page's `hello.seen` for it, which may follow the bind; a send
with no reply 5 s after it was made rejects.

## Advanced reference: `examples/data-app`

[`examples/data-app`](../examples/data-app) is a Vite + React app that reads from the bundled
`storefront` package. It's kept as an advanced reference — each sidebar view maps to a component
showing one SDK pattern:

| Component | Pattern |
| --- | --- |
| [`SingleEmbedDashboard.tsx`](../examples/data-app/src/components/SingleEmbedDashboard.tsx) | Embed one saved analysis with `<EmbeddedQueryResult>`. |
| [`StorefrontDashboard.tsx`](../examples/data-app/src/components/StorefrontDashboard.tsx) | A fixed grid of `<EmbeddedQueryResult>` tiles. |
| [`DynamicDashboard.tsx`](../examples/data-app/src/components/DynamicDashboard.tsx) | Add/remove tiles at runtime. |
| [`InteractiveDashboard.tsx`](../examples/data-app/src/components/InteractiveDashboard.tsx) | Drive queries from React state via the `useRawQueryData` hook. |

Entry point: [`src/main.tsx`](../examples/data-app/src/main.tsx) wraps everything in one
`<ServerProvider>` and renders [`AppShell.tsx`](../examples/data-app/src/AppShell.tsx).
