// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Publisher runtime helper for in-package HTML dashboards.
// Served by the Publisher server at /sdk/publisher.js. Hand-authored vanilla
// JS — no bundler. Loaded via <script src="/sdk/publisher.js">.
//
// Exposes window.Publisher with:
//   - Publisher.query(model, malloy, opts?)     → Promise<rows[]>
//   - Publisher.queryFull(model, malloy, opts?) → Promise<MalloyResult>  (envelope for <malloy-render>)
//       opts: { environment?, package?, sourceName?, queryName?, filterParams?,
//               bypassFilters?, givens?, versionId?, meta? }. meta, an object, is filled
//               with { servedFrom, path, executionTimeMs } from the response (path is
//               the path report: the table that served it and the ones considered)
//               and versionId, the version the query was pinned to, or null. opts.versionId names a published
//               version; a page opened with `?versionId=` queries its own
//               package at that version by default. givens is a name→value map bound as
//               Malloy given: runtime parameters for this query (safe parameterization,
//               not string interpolation) — see the malloy-html-data-apps skill (reference/runtime.md).
//   - Publisher.model(modelPath, opts?)          → Promise<Model> (its sources, their docs)
//   - Publisher.packageResource(name, opts?)     → Promise<JSON>, name "build-plan" or
//       "materializations": what Publisher builds for the package and its runs,
//       newest first (opts.limit reads the newest runs only).
//       Both read the page's own version when it is pinned, as queries do.
//   - Publisher.colorScheme, Publisher.onColorScheme(fn), Publisher.colorSchemeApplied(mode):
//       the reader's light or dark mode from the host ("publisher:color-scheme"),
//       and the page's answer that it drew it ("publisher:color-scheme-applied").
//   - Publisher.embed(selector, { src, height?, token?, getToken? })
//       → { iframe, destroy(), send(type, payload) → Promise, on(type, fn) → unsubscribe }.
//       getToken() (a string or a Promise) feeds the page its bearer token in the bind, and
//       again whenever the page asks. `token` appends ?embed_token= to the URL instead and is
//       deprecated. Every embed adds a random #publisher-nonce=<n> to src, which only the page
//       it loads can prove. send takes app.* and givens.set; on takes app.*, query.ran,
//       givens.changed, version.unavailable and handles.changed; any other type throws a TypeError.
//   - Publisher.context  ({ environment, package } inferred from the URL, else from the injected page context)
//   - Publisher.setToken(token)  (override Bearer token; default uses cookies)
//   - Publisher.on(type, fn) → unsubscribe  (host → page: app.* and givens.set; fn(payload, meta)
//       may return a value or promise, which answers a request)
//   - Publisher.emit(type, payload) → boolean  (page → host event, app.* only; true when posted or held
//       for a host's reply, false when the bus is off, no host is expected to answer, or the payload cannot be cloned)
//   - Publisher.givens (a copy), setGivens(g), onGivensChange(fn) → unsubscribe
//       A page-held name→value map, merged under opts.givens of every query on the page's own
//       package once non-empty (never on a query aimed at another package). A null value removes
//       its key; setting what is already held does nothing.
//
// Server-injected context: Publisher serves every data-app HTML page with
// <script type="application/json" id="publisher-context"> carrying
// { v, environment, package, versionId|null, apiBase, hostOrigins }. Names parsed from
// the page's own URL win (a gateway may rename paths, so the context's names are the
// ones behind it); the context's names are used only when the URL has none. Its
// versionId replaces the ?versionId= probe: it pins every query to the page's own
// package, and a versioned page never live-reloads. A page served from
// /environments/<e>/packages/<p>/versions/<v>/public/ pins <v> even with no context.
//
// Host bus (only in an iframe whose context has hostOrigins and whose URL carries the embed's
// #publisher-nonce=, read once and dropped from the URL). Envelope { protocol: "publisher", v: 1,
// type, id?, reply?, payload?, error?: { code, message } }; an id makes it a request, and its reply
// repeats type and id. Window messages, to an exact origin, carry only the handshake: the page posts
// `offer` (to its parent's origin when that is known and allowed, else to each exact host origin); the
// host answers every offer and every iframe load with `hello`, transferring a MessagePort. All else rides
// the port. On each hello the page proves itself with the request `hello` { nonce, doc, handles }, at
// DOMContentLoaded or its first query. The reply is the bind { kind: "bind", token?, givens? }, once per
// document per host, or, to a proof of a document the host already bound, the ack { kind: "ack" }; a page
// binds only on a bind, and takes any other reply for an ack. The host sends nothing on a port until the
// nonce checks out, so a document that navigated into the frame gets nothing. The page sends only on the
// port of the newest proof the host has replied to: while a newer proof is unanswered it holds what it
// would post (events and requests) for up to 15 s from the proof, a host answering one within 10 s, and
// then posts it on the port that did answer; before any reply it holds for up to 5 s from start, then
// drops it. A query
// waits up to 5 s from start for the bind; on a 401 it retries once, at once if a newer token arrived,
// else after auth.token.request (10 s from its post), which a page whose proof is still unanswered sends
// after the reply. Page → host: handles.changed, givens.changed (the page's own givens too, at each bind
// whose reply brought none), query.ran, version.unavailable, auth.token.request, app.*. Host → page:
// givens.set (applies once the page has called onGivensChange, which also advertises it) and app.*.
// An unknown event is ignored; an unknown request gets error "unhandled".
//
// When loaded inside an iframe served from /environments/<env>/packages/<pkg>/...,
// the runtime auto-subscribes to a Server-Sent Events live-reload stream
// (GET .../events) and reloads the page on file changes. Served from
// /apps/<env>/<pkg>/... (a hosted embed surface) it infers the same context
// but does not subscribe: that page belongs to a customer's site. On both it
// posts size updates to the parent window so Publisher.embed() in the host
// can resize the iframe.
//
// The "publisher:resize" postMessage protocol below is the SAME contract the
// SPA host consumes. Its canonical definition lives in
// packages/sdk/src/utils/dataAppEmbed.ts (PUBLISHER_RESIZE_MESSAGE_TYPE /
// PublisherResizeMessage). This file is build-step-free vanilla JS and can't
// import it, so keep the message type/shape here in sync with that module.

(function () {
   "use strict";

   // --- Context inference -------------------------------------------------
   // URL shapes: /environments/<env>/packages/<pkg>/<file> (the in-app viewer)
   //             /apps/<env>/<pkg>/<file>                   (a hosted embed surface)
   //
   // location.pathname is URL-encoded, so we MUST decode the captured
   // segments here. Without this step, a name with a space (e.g.
   // "demo env") would arrive as "demo%20env" — and the encodeURIComponent
   // we apply when building API URLs (below) would produce "demo%2520env",
   // which Publisher then 404s on.
   var inAppMatch = location.pathname.match(
      /^\/environments\/([^/]+)\/packages\/([^/]+)\//,
   );
   var pathMatch =
      inAppMatch || location.pathname.match(/^\/apps\/([^/]+)\/([^/]+)\//);
   function safeDecode(s) {
      try {
         return decodeURIComponent(s);
      } catch (_e) {
         return s;
      }
   }
   function isString(v) {
      return typeof v === "string";
   }
   function isPlainObject(v) {
      return !!v && typeof v === "object" && !Array.isArray(v);
   }
   // The server-injected context; null when the page predates it or it is malformed.
   function readPageContext() {
      try {
         if (typeof document === "undefined") return null;
         var el = document.getElementById("publisher-context");
         var parsed = el ? JSON.parse(el.textContent) : null;
         return parsed && typeof parsed === "object" ? parsed : null;
      } catch (_e) {
         return null;
      }
   }
   var pageContext = readPageContext();
   // The URL's names win: behind a gateway that renames paths they are the ones the API knows.
   var ctx = pathMatch
      ? {
           environment: safeDecode(pathMatch[1]),
           package: safeDecode(pathMatch[2]),
        }
      : pageContext &&
          isString(pageContext.environment) &&
          isString(pageContext.package) &&
          pageContext.environment &&
          pageContext.package
        ? {
             environment: pageContext.environment,
             package: pageContext.package,
          }
        : {};
   // A version in the path never changes, so it pins queries and needs no live reload, context or not.
   // `latest` and `live` name no version, so they pin nothing and keep live reload on.
   var pathVersion = location.pathname.match(
      /^\/environments\/[^/]+\/packages\/[^/]+\/versions\/(?!(?:latest|live)\/)([^/]+)\/public\//,
   );
   var fixedVersion =
      pageContext && isString(pageContext.versionId) && pageContext.versionId
         ? pageContext.versionId
         : pathVersion
           ? safeDecode(pathVersion[1])
           : undefined;

   // Only a same-origin path is honored: the API base is never taken from another origin.
   var configuredApiBase = pageContext && pageContext.apiBase;
   var apiBase =
      location.origin +
      (isString(configuredApiBase) && /^\/(?!\/)/.test(configuredApiBase)
         ? configuredApiBase.replace(/\/+$/, "")
         : "/api/v0");
   var bearerToken = null;

   var inIframe = (function () {
      try {
         return window.self !== window.top;
      } catch (_e) {
         return true; // cross-origin parent — assume embedded
      }
   })();

   function authHeaders() {
      return bearerToken ? { Authorization: "Bearer " + bearerToken } : {};
   }

   // --- Published-version pinning -----------------------------------------
   // A page opened at a published version (`?versionId=` in its URL) queries
   // that version, so it keeps answering from the models it shipped with after
   // the package's `latest` moves on. Only when that version is one the
   // package has: a proxy may forward a page's query string unchanged, with a
   // `versionId` of its own, and such a page queries `latest`, as the server
   // serves its files. One read of the package at the page's version tells.
   function pageVersionParam() {
      // Read by hand, not with URLSearchParams, so the runtime also loads where
      // that is not defined. `+` in a query string is a space.
      var match = (location.search || "").match(/[?&]versionId=([^&#]*)/);
      return match && match[1]
         ? safeDecode(match[1].replace(/\+/g, " "))
         : undefined;
   }
   var pageVersion = pageVersionParam();
   var pagePin = null;
   function pinnedVersion() {
      if (fixedVersion) return Promise.resolve(fixedVersion);
      if (!pageVersion || !ctx.environment || !ctx.package) {
         return Promise.resolve(undefined);
      }
      if (!pagePin) {
         var probe = (pagePin = authedFetch(
            apiBase +
               "/environments/" +
               encodeURIComponent(ctx.environment) +
               "/packages/" +
               encodeURIComponent(ctx.package) +
               "?versionId=" +
               encodeURIComponent(pageVersion),
         )
            .then(function (res) {
               if (!res.ok) throw new Error("version check " + res.status);
               return res.json();
            })
            .then(function (pkg) {
               return pkg && pkg.versionId === pageVersion
                  ? pageVersion
                  : undefined;
            }));
         // A check that failed is not remembered: this query runs unpinned and the next one asks again.
         probe.catch(function () {
            if (pagePin === probe) pagePin = null;
         });
      }
      return pagePin.catch(function () {
         return undefined;
      });
   }

   // --- Host bus (page side) ----------------------------------------------
   var QUERY_TEXT_LIMIT = 2000;
   var TOKEN_WAIT_MS = 10000;
   var BIND_WAIT_MS = 5000;
   // A host answers a proof within TOKEN_WAIT_MS of receiving it, so the page holds longer than that before it gives up on one.
   var HOLD_WAIT_MS = TOKEN_WAIT_MS + BIND_WAIT_MS;

   var hostOrigins =
      pageContext && Array.isArray(pageContext.hostOrigins)
         ? pageContext.hostOrigins.filter(isString)
         : [];
   // `fragment` (no leading #) without the nonce parameter, every other byte untouched.
   function withoutNonce(fragment) {
      return fragment
         .replace(/(^|&)publisher-nonce=[^&]*/g, "")
         .replace(/^&/, "");
   }
   // `nonce`, when given, also goes into the entry's state (beside the page's own, if it keeps an object there).
   function setFragment(fragment, nonce) {
      try {
         var state = history.state;
         if (nonce && (state === null || isPlainObject(state))) {
            state = Object.assign({}, state, { publisherNonce: nonce });
         }
         history.replaceState(
            state,
            "",
            location.pathname +
               location.search +
               (fragment ? "#" + fragment : ""),
         );
      } catch (_e) {
         /* a frame that cannot rewrite its URL keeps the nonce in it */
      }
   }
   // Read once at load; the host puts it in the fragment so it never reaches a log or Referer, and the page drops it
   // from the URL so its router never sees it. It stays in this history entry's state, which the page's own scripts can
   // read, a reload of the entry keeps, and a document that navigates into the frame (a new entry) never sees.
   var pageNonce = (function () {
      var m = /[#&]publisher-nonce=([^&]*)/.exec(location.hash || "");
      if (m && m[1]) {
         var nonce = safeDecode(m[1]);
         setFragment(withoutNonce(location.hash.slice(1)), nonce);
         return nonce;
      }
      var state = null;
      try {
         state = history.state;
      } catch (_e) {
         /* no history to read */
      }
      return isPlainObject(state) &&
         isString(state.publisherNonce) &&
         state.publisherNonce
         ? state.publisherNonce
         : null;
   })();
   // A reload re-reads the URL, and a pushState entry's state holds no nonce unless the page passed history.state on, so it goes back into the fragment first.
   function reloadWithNonce() {
      if (pageNonce) {
         var rest = location.hash.slice(1);
         setFragment(
            (rest ? rest + "&" : "") +
               "publisher-nonce=" +
               encodeURIComponent(pageNonce),
         );
      }
      location.reload();
   }
   // Only a page whose host gave it a nonce takes part: without one it can neither offer nor prove.
   var busEnabled =
      inIframe &&
      hostOrigins.length > 0 &&
      !!pageNonce &&
      typeof window.addEventListener === "function";
   var docId = busEnabled ? randomId() : null; // this document, across every port a host hands it
   var helloPorts = []; // { port, origin, n, proved, proofId, handles, holdTimer, waived } per hello; never closed, the host closes its end
   var sendPort = null; // the port of the newest proof the host has replied to: where events and requests go
   var sendFrom = -1; // that port's `n`
   var outbox = []; // { type, payload, extra, posted } held, in order, until the reply they wait for
   var advertised = null; // what the answering host has heard of the page's handles (a proof's, or the last handles.changed), as JSON
   var lastReported = null; // what it has heard of the page's givens: the store of the last givens.changed posted
   var advertisedOn = -1; // the `n` of the port each went out on
   var reportedOn = -1;
   var boundOrigin = null; // the newest hello's origin; the legacy publisher:resize targets it
   var proofReleased = false;
   var proofSent = false;
   var bound = false;
   var boundPromise = null; // resolves true at the first bind
   var resolveBound = null;
   var bindExpiry = null; // resolves false BIND_WAIT_MS after runtime start; null when no host could bind
   var bindExpired = false;
   var bindExpiryTimer = null;
   var handlers = new Map();
   var givensStore = {};
   var givensListeners = [];
   var handlesScheduled = false;
   var unscopedWarned = false;
   var tokenWait = null;
   var tokenSettle = null;
   var tokenRequestId = null;
   var requestSeq = 0;
   var versionUnavailableSent = false;

   // 'self' is this page's origin; `https://*.suffix[:port]` matches the scheme, the port and
   // any host ending in ".suffix" (a label boundary); anything else is an exact origin.
   function originMatches(origin, pattern) {
      if (pattern === "'self'") {
         return location.origin !== "null" && origin === location.origin;
      }
      var wild = /^(https?):\/\/\*\.([^/:]+)(?::(\d+))?$/.exec(pattern);
      if (!wild) return origin === pattern;
      var o = /^(https?):\/\/([^/:]+)(?::(\d+))?$/.exec(origin);
      var tail = "." + wild[2];
      return (
         !!o &&
         o[1] === wild[1] &&
         o[3] === wild[3] &&
         o[2].length > tail.length &&
         o[2].slice(-tail.length) === tail
      );
   }
   function originAllowed(origin) {
      if (!isString(origin)) return false;
      for (var i = 0; i < hostOrigins.length; i++) {
         if (originMatches(origin, hostOrigins[i])) return true;
      }
      return false;
   }
   // The parent's origin: ancestorOrigins (not in Firefox; Chrome reports "null" under referrerpolicy="no-referrer"), else the referrer's; null when neither says.
   function parentOrigin() {
      var ancestors = location.ancestorOrigins;
      if (ancestors && ancestors.length > 0 && ancestors[0] !== "null") {
         return ancestors[0];
      }
      try {
         return new URL(document.referrer).origin;
      } catch (_e) {
         return null;
      }
   }
   // Where a page offers itself: the parent alone when its origin is known (and allowed, which lets a wildcard host bind
   // early), since Firefox logs an error for every mismatched target; else each exact origin. Never "null".
   function offerOrigins(parent) {
      if (parent !== null) {
         return parent !== "null" && originAllowed(parent) ? [parent] : [];
      }
      var out = [];
      function add(origin) {
         if (
            origin !== "null" &&
            origin.indexOf("*") === -1 &&
            out.indexOf(origin) === -1
         ) {
            out.push(origin);
         }
      }
      for (var i = 0; i < hostOrigins.length; i++) {
         add(hostOrigins[i] === "'self'" ? location.origin : hostOrigins[i]);
      }
      return out;
   }

   function randomId() {
      var bytes = new Uint8Array(16);
      crypto.getRandomValues(bytes);
      var out = "";
      for (var i = 0; i < bytes.length; i++) {
         out += (bytes[i] < 16 ? "0" : "") + bytes[i].toString(16);
      }
      return out;
   }

   function isEnvelope(m) {
      return (
         !!m &&
         typeof m === "object" &&
         m.protocol === "publisher" &&
         m.v === 1 &&
         isString(m.type) &&
         m.type !== "" &&
         (m.id === undefined || isString(m.id) || typeof m.id === "number")
      );
   }
   // extra: { id?, reply?, error? }
   function makeEnvelope(type, payload, extra) {
      var msg = { protocol: "publisher", v: 1, type: type };
      if (extra) {
         if (extra.id !== undefined) msg.id = extra.id;
         if (extra.reply) msg.reply = true;
         if (extra.error) msg.error = extra.error;
      }
      if (payload !== undefined) msg.payload = payload;
      return msg;
   }
   // The types a local call may name: app.* and the few Publisher types its caller may use. The rest is Publisher's.
   function checkType(type, allowed, api) {
      if (
         isString(type) &&
         ((type.indexOf("app.") === 0 && type.length > 4) ||
            allowed.indexOf(type) !== -1)
      ) {
         return;
      }
      throw new TypeError(
         api +
            ": type must be 'app.<name>'" +
            (allowed.length ? " or one of " + allowed.join(", ") : ""),
      );
   }
   // Runs an inbound message's handlers; a request is answered through reply(payload, extra) with the first defined result, "unhandled", or handler_error.
   function dispatchMessage(list, m, meta, reply) {
      var isRequest = m.id !== undefined;
      if (list.length === 0) {
         if (isRequest) {
            reply(undefined, {
               error: {
                  code: "unhandled",
                  message: "No handler for '" + m.type + "'",
               },
            });
         }
         return;
      }
      var results = list.map(function (fn) {
         try {
            return Promise.resolve(fn(m.payload, meta));
         } catch (err) {
            return Promise.reject(err);
         }
      });
      if (!isRequest) {
         results.forEach(function (r) {
            r.catch(function () {});
         });
         return;
      }
      Promise.all(results).then(
         function (values) {
            var answer = values.find(function (v) {
               return v !== undefined;
            });
            reply(answer === undefined ? null : answer);
         },
         function (err) {
            reply(undefined, {
               error: {
                  code: "handler_error",
                  message: String((err && err.message) || err),
               },
            });
         },
      );
   }

   // false when nothing could be sent: no answered port, or a payload that cannot be cloned.
   function portPost(type, payload, extra, entry) {
      var port = entry ? entry.port : sendPort;
      if (!port) return false;
      try {
         port.postMessage(makeEnvelope(type, payload, extra));
      } catch (_e) {
         return false;
      }
      var n = entry ? entry.n : sendFrom;
      // A reply to a host's request of either name (an unhandled one, say) tells the host nothing.
      if (extra && extra.reply) return true;
      if (type === "handles.changed") {
         advertised = JSON.stringify(payload.handles);
         advertisedOn = n;
      } else if (type === "givens.changed") {
         lastReported = payload.givens;
         reportedOn = n;
      }
      return true;
   }
   // A proof out on a port newer than the answered one, not given up on: its host may be the one that replaced the answered port's.
   function newerProofOut() {
      return helloPorts.some(function (e) {
         return e.n > sendFrom && e.proofId !== null && !e.waived;
      });
   }
   // An event or request for the host: posted on the answered port, else held for the reply it waits for, the first one while a
   // bind is still expected. `posted` runs once it is on a port. false when it can go nowhere or its payload cannot be cloned.
   function sendEvent(type, payload, extra, posted) {
      if (sendPort && !newerProofOut()) {
         var ok = portPost(type, payload, extra);
         if (ok && posted) posted();
         return ok;
      }
      if (!sendPort && (!bindExpiry || bindExpired)) return false;
      try {
         // A snapshot, as a post would take; older browsers have no structuredClone, so their bad payloads fail at the post.
         outbox.push({
            type: type,
            payload:
               typeof structuredClone === "function"
                  ? structuredClone(payload)
                  : payload,
            extra: extra,
            posted: posted,
         });
         return true;
      } catch (_e) {
         return false;
      }
   }
   // Posts what was held once nothing newer is awaited.
   function flushOutbox() {
      if (!sendPort || newerProofOut()) return;
      outbox.splice(0).forEach(function (e) {
         // A token request whose wait has settled, as when the bind brought a token, asks the host for nothing.
         if (e.type === "auth.token.request" && e.extra.id !== tokenRequestId) {
            return;
         }
         if (portPost(e.type, e.payload, e.extra) && e.posted) e.posted();
      });
   }

   function handleTypes() {
      var types = Array.from(handlers.keys()).filter(function (t) {
         return handlers.get(t).length > 0;
      });
      if (givensListeners.length > 0 && types.indexOf("givens.set") === -1) {
         types.push("givens.set");
      }
      return types;
   }
   // One handles.changed per task however many handlers a page adds in a row; before the proof, the proof carries them.
   function scheduleHandlesChanged() {
      if (!proofSent || handlesScheduled) return;
      handlesScheduled = true;
      Promise.resolve().then(function () {
         handlesScheduled = false;
         sendEvent("handles.changed", { handles: handleTypes() });
      });
   }

   function on(type, fn) {
      checkType(type, ["givens.set"], "Publisher.on(type, fn)");
      if (typeof fn !== "function") {
         throw new TypeError("Publisher.on(type, fn): fn must be a function");
      }
      var list = handlers.get(type);
      if (!list) handlers.set(type, (list = []));
      list.push(fn);
      scheduleHandlesChanged();
      return function () {
         var i = list.indexOf(fn);
         if (i === -1) return;
         list.splice(i, 1);
         scheduleHandlesChanged();
      };
   }
   function emit(type, payload) {
      checkType(type, [], "Publisher.emit(type, payload)");
      return sendEvent(type, payload);
   }

   // --- Givens store ------------------------------------------------------
   function cloneGivens(g) {
      return JSON.parse(JSON.stringify(g));
   }
   function sameValue(a, b) {
      if (a === b) return true;
      if (!a || !b || typeof a !== "object" || typeof b !== "object") {
         return false;
      }
      if (Array.isArray(a) !== Array.isArray(b)) return false;
      var keys = Object.keys(a);
      return (
         keys.length === Object.keys(b).length &&
         keys.every(function (k) {
            return (
               Object.prototype.hasOwnProperty.call(b, k) &&
               sameValue(a[k], b[k])
            );
         })
      );
   }
   function setGivens(g) {
      if (!g || typeof g !== "object" || Array.isArray(g)) {
         throw new TypeError("Publisher.setGivens(g): g must be an object");
      }
      var patch = cloneGivens(g);
      var next = Object.assign({}, givensStore);
      Object.keys(patch).forEach(function (k) {
         if (patch[k] === null) delete next[k];
         else next[k] = patch[k];
      });
      if (sameValue(next, givensStore)) return;
      givensStore = next;
      if (!unscopedWarned && !(ctx.environment && ctx.package)) {
         unscopedWarned = true;
         console.warn(
            "Publisher.setGivens: this page names no environment/package, so held givens are not sent with queries; pass opts.givens to each query.",
         );
      }
      givensListeners.slice().forEach(function (fn) {
         try {
            fn(cloneGivens(givensStore));
         } catch (_e) {
            /* one listener must not stop the rest */
         }
      });
      sendEvent("givens.changed", { givens: cloneGivens(givensStore) });
   }
   function onGivensChange(fn) {
      if (typeof fn !== "function") {
         throw new TypeError(
            "Publisher.onGivensChange(fn): fn must be a function",
         );
      }
      givensListeners.push(fn);
      scheduleHandlesChanged();
      return function () {
         var i = givensListeners.indexOf(fn);
         if (i === -1) return;
         givensListeners.splice(i, 1);
         scheduleHandlesChanged();
      };
   }
   function applyGivensSet(payload) {
      setGivens(payload && payload.givens);
      return { applied: true, givens: cloneGivens(givensStore) };
   }

   // --- Bind, and the bearer token over the bus --------------------------
   function applyAuthToken(payload) {
      var token = payload && payload.token;
      if (!isString(token) || !token) {
         throw new TypeError("auth.token needs payload.token (a string)");
      }
      bearerToken = token;
      if (tokenSettle) tokenSettle(true);
      return { applied: true };
   }
   // What the host that just answered has not heard of the page: its givens (unless a bind just brought it its own) and its
   // handles. Not while a newer proof is out, whose reply flushes what is held and asks again.
   function catchUp(tellGivens) {
      if (newerProofOut()) return;
      if (
         tellGivens &&
         Object.keys(givensStore).length > 0 &&
         !(lastReported && sameValue(lastReported, givensStore))
      ) {
         sendEvent("givens.changed", { givens: cloneGivens(givensStore) });
      }
      var handles = handleTypes();
      if (JSON.stringify(handles) !== advertised) {
         sendEvent("handles.changed", { handles: handles });
      }
   }
   // The bind: what the host holds for this document. Its token applies first, so a token request held for this host is
   // dropped; what was held goes; its givens apply (through the givens.set handlers, so they beat the page's startup
   // defaults); and the waiting queries go.
   function onBind(state, entry) {
      if (isString(state.token) && state.token) applyAuthToken(state);
      flushOutbox();
      var carried = isPlainObject(state.givens);
      if (carried) {
         dispatchMessage(
            handlersFor("givens.set"),
            { type: "givens.set", payload: { givens: state.givens } },
            { type: "givens.set", origin: entry.origin },
            function () {},
         );
      }
      catchUp(!carried);
      if (!bound) {
         bound = true;
         clearTimeout(bindExpiryTimer);
         resolveBound(true);
      }
   }
   // The host's answer to a proof. Its port becomes the one we send on when newer, and what was held for it goes. Only
   // { kind: "bind" } binds; any other answer is taken for an ack, which says only that the host holds this port too.
   function onProofReply(m, entry) {
      entry.proofId = null;
      clearTimeout(entry.holdTimer);
      if (m.error) {
         flushOutbox();
         return;
      }
      var state = isPlainObject(m.payload) ? m.payload : {};
      var bind = state.kind === "bind";
      // A binding host, perhaps one that replaced the host the page told, heard its proof and what went on its port or a newer one.
      if (bind && advertisedOn < entry.n) advertised = entry.handles;
      if (bind && reportedOn < entry.n) lastReported = null;
      if (entry.n > sendFrom) {
         sendFrom = entry.n;
         sendPort = entry.port;
      }
      if (bind) {
         onBind(state, entry);
      } else {
         flushOutbox();
         catchUp(true);
      }
   }
   // The host's answer to the proof, or to our auth.token.request: { token }, or an error ("unhandled" when it has no token to give).
   function onPortReply(m, entry) {
      if (m.type === "hello" && entry.proofId === m.id) {
         onProofReply(m, entry);
         return;
      }
      if (m.type !== "auth.token.request" || m.id !== tokenRequestId) return;
      if (m.error) {
         if (tokenSettle) tokenSettle(false);
         return;
      }
      try {
         applyAuthToken(m.payload);
      } catch (_e) {
         if (tokenSettle) tokenSettle(false);
      }
   }
   // Resolves true once the host has bound, false BIND_WAIT_MS after runtime start, at once where no host could; a query also releases the held proof.
   function awaitBind() {
      if (bound || !bindExpiry) return Promise.resolve(bound);
      releaseProof();
      return Promise.race([boundPromise, bindExpiry]);
   }
   // true when `promise` settles within `ms`, else false.
   function within(promise, ms) {
      return new Promise(function (resolve) {
         var timer = setTimeout(function () {
            resolve(false);
         }, ms);
         promise.then(function () {
            clearTimeout(timer);
            resolve(true);
         });
      });
   }
   // Resolves true when a token arrives (as the reply), false on an error reply or TOKEN_WAIT_MS after the request is posted
   // (one held behind a newer proof has not been asked yet). Concurrent callers share one wait.
   function awaitToken() {
      if (!tokenWait) {
         var done = false;
         var timer = null;
         tokenWait = new Promise(function (resolve) {
            tokenSettle = function (ok) {
               if (done) return;
               done = true;
               clearTimeout(timer);
               tokenWait = null;
               tokenSettle = null;
               tokenRequestId = null;
               resolve(ok);
            };
         });
         var settle = tokenSettle;
         var start = function () {
            if (!done) {
               timer = setTimeout(function () {
                  settle(false);
               }, TOKEN_WAIT_MS);
            }
         };
         tokenRequestId = "p" + ++requestSeq;
         if (
            !sendEvent(
               "auth.token.request",
               undefined,
               { id: tokenRequestId },
               start,
            )
         ) {
            start();
         }
      }
      return tokenWait;
   }
   // After a 401 to a request that carried `sent`: true when a retry could succeed, never with `sent` itself.
   function refreshToken(sent) {
      if (bearerToken !== sent) return Promise.resolve(true);
      if (bound) {
         return awaitToken().then(function (ok) {
            return ok && bearerToken !== sent;
         });
      }
      if (!proofSent) return Promise.resolve(false);
      // A proof is out: its reply may bring a token, and a bound page whose reply brought none asks.
      return within(boundPromise, TOKEN_WAIT_MS).then(function (replied) {
         return replied && refreshToken(sent);
      });
   }
   // fetch carrying the bearer token. A 401 earns one retry once a token is to be had; a retry is never retried.
   async function authedFetch(url, init) {
      var sent = bearerToken;
      function attempt() {
         return fetch(
            url,
            Object.assign({ credentials: "include" }, init, {
               headers: Object.assign({}, init && init.headers, authHeaders()),
            }),
         );
      }
      var res = await attempt();
      if (res.status === 401 && (await refreshToken(sent))) {
         res = await attempt();
      }
      return res;
   }

   function handlersFor(type) {
      var list = (handlers.get(type) || []).slice();
      if (
         type === "givens.set" &&
         list.length === 0 &&
         givensListeners.length > 0
      ) {
         list.push(applyGivensSet);
      }
      return list;
   }

   // The proof waits for DOMContentLoaded or the first query, so handlers a deferred script registers still ride it.
   function releaseProof() {
      proofReleased = true;
      sendProof();
   }
   function sendProof() {
      var entry = helloPorts[helloPorts.length - 1];
      if (!proofReleased || !entry || entry.proved) return;
      entry.proved = true;
      proofSent = true;
      entry.proofId = "p" + ++requestSeq;
      var handles = handleTypes();
      entry.handles = advertised = JSON.stringify(handles);
      advertisedOn = entry.n;
      portPost(
         "hello",
         { nonce: pageNonce, doc: docId, handles: handles },
         { id: entry.proofId },
         entry,
      );
      // A host that never answers must not hold the page's events for good: after that, they go to the port that did answer.
      entry.holdTimer = setTimeout(function () {
         if (entry.proofId !== null) {
            entry.waived = true;
            flushOutbox();
         }
      }, HOLD_WAIT_MS);
   }

   // A hello is the host's offer of a port. The latest wins; every port stays handled, since the host keeps its end of each.
   function onWindowMessage(e) {
      if (e.source !== window.parent || !originAllowed(e.origin)) return;
      var m = e.data;
      if (!isEnvelope(m) || m.type !== "hello" || m.reply) return;
      var port = e.ports && e.ports[0];
      if (!port) return;
      var entry = {
         port: port,
         origin: e.origin,
         n: helloPorts.length,
         proved: false,
         proofId: null,
         handles: null,
         holdTimer: null,
         waived: false,
      };
      helloPorts.push(entry);
      boundOrigin = e.origin;
      port.onmessage = function (ev) {
         onPortMessage(ev, entry);
      };
      sendProof();
   }

   function onPortMessage(e, entry) {
      var m = e.data;
      if (!isEnvelope(m)) return;
      if (m.reply) {
         onPortReply(m, entry);
         return;
      }
      dispatchMessage(
         handlersFor(m.type),
         m,
         { type: m.type, origin: entry.origin, id: m.id },
         function (payload, extra) {
            portPost(
               m.type,
               payload,
               Object.assign({ id: m.id, reply: true }, extra),
               entry,
            );
         },
      );
   }

   function setUpHostBus() {
      if (!busEnabled) return;
      window.addEventListener("message", onWindowMessage);
      boundPromise = new Promise(function (resolve) {
         resolveBound = resolve;
      });
      var parent = parentOrigin();
      // A parent that matches no pattern can never bind, so queries do not wait for it.
      if (parent === null || originAllowed(parent)) {
         bindExpiry = new Promise(function (resolve) {
            bindExpiryTimer = setTimeout(function () {
               bindExpired = true;
               if (!sendPort) outbox.length = 0;
               resolve(false);
            }, BIND_WAIT_MS);
         });
      }
      if (document.readyState === "loading") {
         document.addEventListener("DOMContentLoaded", releaseProof);
      } else {
         proofReleased = true;
      }
      // With no parent known, the offers to the other origins are dropped by the browser (and logged, in Firefox).
      offerOrigins(parent).forEach(function (origin) {
         try {
            window.parent.postMessage(makeEnvelope("offer"), origin);
         } catch (_e) {
            /* nothing to offer to */
         }
      });
   }

   // --- Query helpers -----------------------------------------------------
   function resolveTarget(opts) {
      var env = (opts && opts.environment) || ctx.environment;
      var pkg = (opts && opts.package) || ctx.package;
      if (!env || !pkg) {
         throw new Error(
            "Publisher: no environment/package; either serve the page from " +
               "/environments/<env>/packages/<pkg>/... or /apps/<env>/<pkg>/..., " +
               "or pass { environment, package } in opts.",
         );
      }
      return { env: env, pkg: pkg };
   }

   async function rawQuery(modelPath, malloyQuery, opts, compactJson) {
      opts = opts || {};
      var target = resolveTarget(opts);
      var url =
         apiBase +
         "/environments/" +
         encodeURIComponent(target.env) +
         "/packages/" +
         encodeURIComponent(target.pkg) +
         "/models/" +
         // Encode the whole model path as ONE path segment (slashes -> %2F). A model
         // in a subfolder ("model/x.malloy") must not become two URL segments: some
         // servers only match a single-segment {path} and would 405 a multi-segment
         // path. This matches the typed SDK (encodeURIComponent) and the server's
         // encoded-slash handling.
         encodeURIComponent(modelPath) +
         "/query";
      // The host's token and givens ride this query, not a 401 and a retry.
      await awaitBind();
      var body = { compactJson: compactJson };
      if (malloyQuery) body.query = malloyQuery;
      if (opts.sourceName) body.sourceName = opts.sourceName;
      if (opts.queryName) body.queryName = opts.queryName;
      if (opts.filterParams) body.filterParams = opts.filterParams;
      if (opts.bypassFilters) body.bypassFilters = true;
      // The page's own version and held givens apply only to its own package: a
      // query aimed elsewhere gets that package's latest, and only the givens it names.
      var isOwnPackage =
         target.env === ctx.environment && target.pkg === ctx.package;
      var heldGivens = isOwnPackage && Object.keys(givensStore).length > 0;
      if (opts.givens || heldGivens) {
         body.givens = Object.assign(
            {},
            heldGivens ? givensStore : null,
            opts.givens,
         );
      }
      var versionId =
         opts.versionId || (isOwnPackage ? await pinnedVersion() : undefined);
      if (versionId) body.versionId = versionId;

      var started = Date.now();
      var res = await authedFetch(url, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify(body),
      });
      var json;
      try {
         json = await res.json();
      } catch (_e) {
         throw new Error(
            "Publisher: server returned non-JSON response (" + res.status + ")",
         );
      }
      if (!res.ok) {
         var msg = (json && json.message) || res.statusText || "Query failed";
         var err = new Error("Publisher.query: " + msg);
         err.response = json;
         err.status = res.status;
         if (
            isOwnPackage &&
            versionId &&
            versionId === (fixedVersion || pageVersion) &&
            json &&
            (json.reason === "VERSION_NOT_FOUND" ||
               json.reason === "VERSION_ARCHIVED") &&
            !versionUnavailableSent
         ) {
            versionUnavailableSent = sendEvent("version.unavailable", {
               versionId: versionId,
               reason: json.reason,
            });
         }
         throw err;
      }
      if (opts.meta && typeof opts.meta === "object") {
         opts.meta.servedFrom =
            json.servedFrom == null ? null : json.servedFrom;
         opts.meta.path = json.path == null ? null : json.path;
         opts.meta.executionTimeMs =
            json.executionTimeMs == null ? null : json.executionTimeMs;
         opts.meta.versionId = body.versionId || null;
      }
      // The server's QueryResult always has `result` as a JSON-encoded string.
      // Parse it before handing it back so callers see real JS values.
      var result = JSON.parse(json.result);
      if (sendPort) {
         var ran = {
            environment: target.env,
            package: target.pkg,
            modelPath: modelPath,
            givens: body.givens || {},
            versionId: versionId || null,
            rowCount: rowCountOf(result),
            elapsedMs: Date.now() - started,
         };
         if (opts.sourceName) ran.sourceName = opts.sourceName;
         if (opts.queryName) ran.queryName = opts.queryName;
         if (isString(malloyQuery)) {
            ran.query = malloyQuery.slice(0, QUERY_TEXT_LIMIT);
         }
         sendEvent("query.ran", ran);
      }
      return result;
   }

   // Rows of a compact result, or of a full Malloy result envelope; null when the shape is unknown.
   function rowCountOf(result) {
      if (Array.isArray(result)) return result.length;
      var rows = result && result.data && result.data.array_value;
      return Array.isArray(rows) ? rows.length : null;
   }

   // A read of the package itself, at the page's pinned version when the read is
   // of the page's own package, as a query is.
   async function packageGet(sub, opts) {
      opts = opts || {};
      var target = resolveTarget(opts);
      var url =
         apiBase +
         "/environments/" +
         encodeURIComponent(target.env) +
         "/packages/" +
         encodeURIComponent(target.pkg) +
         "/" +
         sub;
      await awaitBind();
      var versionId =
         opts.versionId ||
         (target.env === ctx.environment && target.pkg === ctx.package
            ? await pinnedVersion()
            : undefined);
      var params = [];
      if (versionId) params.push("versionId=" + encodeURIComponent(versionId));
      // A list (the package's runs) reads its newest `limit` entries.
      if (opts.limit > 0 && Number.isInteger(opts.limit))
         params.push("limit=" + opts.limit);
      if (params.length) url += "?" + params.join("&");
      var res = await authedFetch(url);
      if (!res.ok) {
         var err = new Error("Publisher: " + sub + " (" + res.status + ")");
         err.status = res.status;
         throw err;
      }
      return res.json();
   }
   function model(modelPath, opts) {
      return packageGet("models/" + encodeURIComponent(modelPath), opts);
   }
   var PACKAGE_RESOURCES = { "build-plan": true, materializations: true };
   function packageResource(name, opts) {
      if (!Object.prototype.hasOwnProperty.call(PACKAGE_RESOURCES, name)) {
         return Promise.reject(
            new Error(
               'Publisher.packageResource: "' +
                  name +
                  '" is not one of build-plan, materializations',
            ),
         );
      }
      return packageGet(name, opts);
   }

   // --- Light and dark, from the host -------------------------------------
   // The "publisher:color-scheme*" messages are the same contract as
   // PUBLISHER_COLOR_SCHEME_MESSAGE_TYPE and its two siblings in
   // packages/sdk/src/utils/dataAppEmbed.ts; keep the two in sync. The host
   // tells the page the reader's mode; the page, once it has drawn it, answers
   // with colorSchemeApplied, so a host holding the frame light can let it go.
   var colorScheme = null;
   var appliedScheme = null;
   var colorSchemeListeners = [];
   var hostOrigin = null;
   function onColorScheme(fn) {
      colorSchemeListeners.push(fn);
      if (colorScheme) {
         try {
            fn(colorScheme);
         } catch (_e) {
            /* a listener's error is its own */
         }
      }
      return function () {
         colorSchemeListeners = colorSchemeListeners.filter(function (f) {
            return f !== fn;
         });
      };
   }
   function colorSchemeApplied(mode) {
      if (mode !== "light" && mode !== "dark") return;
      appliedScheme = mode;
      if (!window.parent || window.parent === window) return;
      try {
         window.parent.postMessage(
            { type: "publisher:color-scheme-applied", mode: mode },
            hostOrigin || "*",
         );
      } catch (_e) {
         /* ignore */
      }
   }
   function setUpColorScheme() {
      if (!window.parent || window.parent === window) return;
      if (typeof window.addEventListener !== "function") return;
      window.addEventListener("message", function (e) {
         var d = e.data;
         if (
            e.source !== window.parent ||
            !d ||
            d.type !== "publisher:color-scheme"
         )
            return;
         if (d.mode !== "light" && d.mode !== "dark") return;
         hostOrigin = e.origin && e.origin !== "null" ? e.origin : null;
         // The same mode again: a host that forgot the answer (a frame it reloaded) hears it again.
         if (d.mode === colorScheme) {
            // What the page drew, which a page with a fixed mode (?mode=) may differ from.
            if (appliedScheme) colorSchemeApplied(appliedScheme);
            return;
         }
         colorScheme = d.mode;
         colorSchemeListeners.slice().forEach(function (fn) {
            try {
               fn(colorScheme);
            } catch (_e) {
               /* a listener's error is its own */
            }
         });
      });
      // In case the host spoke before this page was listening. It carries
      // nothing, so it goes to the host's own origin where the browser says it.
      try {
         window.parent.postMessage(
            { type: "publisher:color-scheme-request" },
            (location.ancestorOrigins && location.ancestorOrigins[0]) || "*",
         );
      } catch (_e) {
         /* ignore */
      }
   }

   function query(modelPath, malloyQuery, opts) {
      return rawQuery(modelPath, malloyQuery, opts, true);
   }
   function queryFull(modelPath, malloyQuery, opts) {
      return rawQuery(modelPath, malloyQuery, opts, false);
   }

   // --- Embed helper (host page) -----------------------------------------
   var SEND_TIMEOUT_MS = 5000;
   var HOST_ON_TYPES = [
      "query.ran",
      "givens.changed",
      "version.unavailable",
      "handles.changed",
   ];

   // `src` with the embed token (deprecated; see getToken) in its query and the nonce in its
   // fragment, merged with any fragment it already has.
   function embedUrl(src, token, nonce) {
      var hash = src.indexOf("#");
      var base = hash === -1 ? src : src.slice(0, hash);
      var fragment = hash === -1 ? "" : withoutNonce(src.slice(hash + 1));
      if (token) {
         base +=
            (base.indexOf("?") === -1 ? "?" : "&") +
            "embed_token=" +
            encodeURIComponent(token);
      }
      return (
         base +
         "#" +
         (fragment ? fragment + "&" : "") +
         "publisher-nonce=" +
         encodeURIComponent(nonce)
      );
   }

   function embed(selector, options) {
      options = options || {};
      var host =
         typeof selector === "string"
            ? document.querySelector(selector)
            : selector;
      if (!host) {
         throw new Error("Publisher.embed: selector did not match an element");
      }
      // A blank src would resolve against the host's own URL, whose origin the embed would then trust.
      if (!isString(options.src) || options.src.trim() === "") {
         throw new Error(
            "Publisher.embed: opts.src is required, and not blank",
         );
      }
      var nonce = randomId();
      var pageOrigin = new URL(options.src, document.baseURI).origin;
      if (pageOrigin === "null") {
         throw new Error("Publisher.embed: opts.src needs an http(s) origin");
      }
      var iframe = document.createElement("iframe");
      iframe.src = embedUrl(options.src, options.token, nonce);
      iframe.style.border = "0";
      iframe.style.width = "100%";
      iframe.style.display = "block";
      if (options.height) {
         iframe.style.height =
            typeof options.height === "number"
               ? options.height + "px"
               : options.height;
      } else {
         iframe.style.height = "0px"; // will be sized via postMessage
      }
      // The page can save a file, open a link in a new tab, and use the
      // clipboard and full screen. Never top navigation, which would move the
      // host page away, or modal dialogs, and an opened tab keeps the sandbox:
      // in Firefox one that escaped it could redirect the host page. Same as
      // Publisher's own viewer (DataAppViewer).
      // A host passes its own `allow` or `sandbox` to replace the default.
      // `allow: ""` delegates no feature. A host's own `sandbox` replaces every
      // token, so it must keep `allow-scripts allow-same-origin` for the page
      // to run, query and resize; `sandbox: ""` is the strictest frame, where
      // the page draws nothing.
      iframe.allow =
         options.allow == null ? "clipboard-write; fullscreen" : options.allow;
      iframe.setAttribute(
         "sandbox",
         options.sandbox == null
            ? "allow-scripts allow-same-origin allow-forms allow-downloads allow-popups"
            : options.sandbox,
      );

      var pending = new Map();
      var hostHandlers = new Map();
      var queued = [];
      var seq = 0;
      // The host's end of the latest hello's channel, until its proof arrives.
      var candidate = null;
      // The document that proved last: its ports (kept until another proves), its handles, whether its bind has gone out, and whether it has had the held givens.
      var doc = null;
      // The givens the host holds for the page: what it sent with givens.set (merged) and what earlier documents left, apart
      // from the current document's own latest report, which lies under them until the document has been given the held ones.
      var heldGivens = null;
      var docReport = null;
      var tokenFlight = null;
      var gone = false;

      // false when nothing was posted; a payload that cannot be cloned throws DataCloneError, which `onError` gets.
      function hostPost(port, type, payload, extra, onError) {
         try {
            port.postMessage(makeEnvelope(type, payload, extra));
            return true;
         } catch (err) {
            if (onError) onError(err);
            return false;
         }
      }

      function newestPort() {
         return doc.ports[doc.ports.length - 1];
      }

      // A fresh channel per hello: the page's end rides the message, ours is the candidate until it proves the nonce.
      function sayHello() {
         if (gone) return;
         var channel = new MessageChannel();
         if (candidate) candidate.close();
         candidate = channel.port1;
         var port = candidate;
         port.onmessage = function (e) {
            onPortMessage(port, e);
         };
         try {
            iframe.contentWindow.postMessage(
               makeEnvelope("hello"),
               pageOrigin,
               [channel.port2],
            );
         } catch (_e) {
            candidate = null;
            port.close();
            channel.port2.close();
         }
      }

      function holdGivens(payload) {
         var patch = payload && payload.givens;
         if (!isPlainObject(patch)) return;
         var next = Object.assign({}, heldGivens);
         Object.keys(patch).forEach(function (k) {
            if (patch[k] === null) delete next[k];
            else next[k] = patch[k];
         });
         heldGivens = next;
      }

      // The document's report, which lay under the held givens, becomes part of them.
      function foldReport() {
         heldGivens = Object.assign({}, docReport, heldGivens);
         docReport = null;
      }

      // The held givens, once per document and only once it handles givens.set (a push sooner would be dropped unheard).
      function takeGivens() {
         if (
            !doc ||
            doc.delivered ||
            doc.handles.indexOf("givens.set") === -1
         ) {
            return undefined;
         }
         doc.delivered = true;
         foldReport();
         return Object.keys(heldGivens).length > 0 ? heldGivens : undefined;
      }

      function setHandles(handles) {
         doc.handles = handles;
         // A bind still waiting takes the givens itself when it is built.
         if (!doc.bound) return;
         var givens = takeGivens();
         if (givens) hostPost(newestPort(), "givens.set", { givens: givens });
      }

      // One getToken at a time, shared by the bind and the page's auth.token.request. One that has not settled in
      // TOKEN_WAIT_MS is dropped and its late result ignored, so a hung getToken does not block the next ask.
      function fetchToken() {
         if (!tokenFlight) {
            var flight = (tokenFlight = new Promise(function (resolve, reject) {
               var timer = setTimeout(function () {
                  reject(new Error("getToken did not settle"));
               }, TOKEN_WAIT_MS);
               Promise.resolve()
                  .then(function () {
                     return options.getToken();
                  })
                  .then(
                     function (token) {
                        clearTimeout(timer);
                        resolve(token);
                     },
                     function (err) {
                        clearTimeout(timer);
                        reject(err);
                     },
                  );
            }));
            var done = function () {
               if (tokenFlight === flight) tokenFlight = null;
            };
            flight.then(done, done);
         }
         return tokenFlight;
      }

      // The reply to the page's auth.token.request; a getToken that fails answers with handler_error.
      function answerTokenRequest() {
         return fetchToken().then(function (token) {
            if (!token) throw new Error("no token");
            return { token: String(token) };
         });
      }

      // The bind: the reply to a new document's proof, with the token (a failing getToken sends none) and the givens held for it.
      function bindReply(port, id, forDoc) {
         Promise.resolve(
            options.getToken ? fetchToken().catch(function () {}) : undefined,
         ).then(function (token) {
            if (gone || doc !== forDoc) return;
            var state = { kind: "bind" };
            if (token) state.token = String(token);
            var givens = takeGivens();
            if (givens) state.givens = givens;
            forDoc.bound = true;
            hostPost(port, "hello", state, { id: id, reply: true });
         });
      }

      function takePending(id) {
         var waiting = pending.get(id);
         if (waiting) {
            pending.delete(id);
            clearTimeout(waiting.timer);
         }
         return waiting;
      }

      function handlesOf(payload) {
         var h = payload && payload.handles;
         return Array.isArray(h) ? h.filter(isString) : [];
      }

      // The page's proof, on the candidate port. Until the nonce checks out the host sends nothing on it.
      function onProof(port, m) {
         var p = m.payload;
         if (
            !isPlainObject(p) ||
            p.nonce !== nonce ||
            !isString(p.doc) ||
            p.doc === ""
         ) {
            return;
         }
         candidate = null;
         var fresh = !doc || doc.id !== p.doc;
         if (fresh) {
            if (doc) {
               doc.ports.forEach(function (old) {
                  old.close();
               });
            }
            foldReport();
            doc = {
               id: p.doc,
               ports: [port],
               handles: handlesOf(p),
               bound: false,
               delivered: false,
            };
         } else {
            doc.ports.push(port);
         }
         queued.splice(0).forEach(function (go) {
            go();
         });
         if (fresh) {
            bindReply(port, m.id, doc);
         } else {
            // The bind goes once per document per host; a later proof gets only the word that the host holds this port too.
            hostPost(port, "hello", { kind: "ack" }, { id: m.id, reply: true });
            setHandles(handlesOf(p));
         }
      }

      // Only the latest hello's port can prove; once a document has, only its ports are heard.
      function onPortMessage(port, e) {
         var m = e.data;
         if (gone || !isEnvelope(m)) return;
         if (port === candidate) {
            if (m.type === "hello" && m.id !== undefined && !m.reply) {
               onProof(port, m);
            }
            return;
         }
         if (!doc || doc.ports.indexOf(port) === -1) return;
         if (m.reply) {
            var waiting = takePending(m.id);
            if (!waiting) return;
            if (m.error) {
               var err = new Error(
                  "Publisher.embed: " +
                     ((m.error && m.error.message) || m.type),
               );
               err.code = m.error && m.error.code;
               waiting.reject(err);
            } else {
               waiting.resolve(m.payload);
            }
            return;
         }
         var isRequest = m.id !== undefined;
         if (
            m.type === "givens.changed" &&
            isPlainObject(m.payload && m.payload.givens)
         ) {
            // Until the document has been given the held givens, its report is only its startup defaults, and they lose to them.
            if (doc.delivered) heldGivens = Object.assign({}, m.payload.givens);
            else docReport = Object.assign({}, m.payload.givens);
         }
         if (m.type === "handles.changed") setHandles(handlesOf(m.payload));
         var list = (hostHandlers.get(m.type) || []).slice();
         if (m.type === "auth.token.request" && isRequest && options.getToken) {
            list.unshift(answerTokenRequest);
         }
         dispatchMessage(
            list,
            m,
            { type: m.type, id: m.id },
            function (payload, extra) {
               if (!gone) {
                  hostPost(
                     port,
                     m.type,
                     payload,
                     Object.assign({ id: m.id, reply: true }, extra),
                  );
               }
            },
         );
      }

      // Resize listener (legacy envelope-less message) and the offer that starts a handshake
      function onMessage(e) {
         if (e.data && e.data.type === "publisher:resize") {
            if (e.source !== iframe.contentWindow) return;
            if (typeof e.data.height === "number") {
               iframe.style.height = Math.max(0, e.data.height) + "px";
            }
            return;
         }
         if (e.source !== iframe.contentWindow || e.origin !== pageOrigin) {
            return;
         }
         if (isEnvelope(e.data) && e.data.type === "offer") sayHello();
      }
      window.addEventListener("message", onMessage);
      // A (re)load is a fresh document that has not proved itself yet.
      iframe.addEventListener("load", sayHello);

      function cleanup() {
         gone = true;
         window.removeEventListener("message", onMessage);
         iframe.removeEventListener("load", sayHello);
         observer.disconnect();
         if (candidate) candidate.close();
         if (doc) {
            doc.ports.forEach(function (port) {
               port.close();
            });
         }
         candidate = null;
         doc = null;
         pending.forEach(function (waiting) {
            clearTimeout(waiting.timer);
            waiting.reject(new Error("Publisher.embed: destroyed"));
         });
         pending.clear();
         queued = [];
      }
      // Best-effort cleanup if the host removes the iframe
      var observer = new MutationObserver(function () {
         if (!host.contains(iframe)) cleanup();
      });
      observer.observe(host, { childList: true, subtree: false });

      host.appendChild(iframe);
      return {
         iframe: iframe,
         destroy: function () {
            cleanup();
            if (iframe.parentNode) iframe.parentNode.removeChild(iframe);
         },
         // A request to the page; queued until a document has proved itself on the latest hello, rejected after 5 s.
         send: function (type, payload) {
            checkType(type, ["givens.set"], "Publisher.embed send");
            return new Promise(function (resolve, reject) {
               if (gone) {
                  reject(new Error("Publisher.embed: destroyed"));
                  return;
               }
               var id = "h" + ++seq;
               if (type === "givens.set") holdGivens(payload);
               var timer = setTimeout(function () {
                  pending.delete(id);
                  var at = queued.indexOf(go);
                  if (at !== -1) queued.splice(at, 1);
                  reject(
                     new Error(
                        "Publisher.embed: no reply to '" + type + "' in 5 s",
                     ),
                  );
               }, SEND_TIMEOUT_MS);
               pending.set(id, {
                  resolve: resolve,
                  reject: reject,
                  timer: timer,
               });
               function go() {
                  if (!pending.has(id)) return;
                  hostPost(
                     newestPort(),
                     type,
                     payload,
                     { id: id },
                     function (err) {
                        takePending(id).reject(err);
                     },
                  );
               }
               if (doc && !candidate) go();
               else queued.push(go);
            });
         },
         on: function (type, fn) {
            checkType(type, HOST_ON_TYPES, "Publisher.embed on");
            var list = hostHandlers.get(type);
            if (!list) hostHandlers.set(type, (list = []));
            list.push(fn);
            return function () {
               var i = list.indexOf(fn);
               if (i !== -1) list.splice(i, 1);
            };
         },
      };
   }

   // --- When this runtime is itself inside an iframe ---------------------
   // Post size updates upstream + listen for live-reload SSE events.
   function setUpEmbeddedSelfBehaviors() {
      if (inIframe) {
         var lastHeight = -1;
         function measureContentHeight() {
            // We want the "ink height" — where the last piece of visible
            // content ends. NOT document.body.scrollHeight: any rule like
            // `body { min-height: 100vh }` (extremely common in dashboards
            // that look nice standalone) inflates scrollHeight to match
            // whatever the iframe's current viewport is, creating a
            // feedback loop where the iframe ratchets up but never shrinks.
            //
            // Sum the lowest bottom edge across body's children, in
            // document coordinates. This ignores body padding, min-height,
            // and CSS that just fills the viewport.
            var body = document.body;
            if (!body) return document.documentElement.scrollHeight;
            var maxBottom = 0;
            var kids = body.children;
            for (var i = 0; i < kids.length; i++) {
               var rect = kids[i].getBoundingClientRect();
               if (rect.bottom > maxBottom) maxBottom = rect.bottom;
            }
            if (maxBottom <= 0) {
               // Fallback for empty body / hidden children
               return document.documentElement.scrollHeight;
            }
            var scrollTop =
               window.scrollY ||
               document.documentElement.scrollTop ||
               document.body.scrollTop ||
               0;
            // Add body bottom padding (rect.bottom is content-box bottom,
            // body padding isn't part of any child's rect).
            var bodyStyle = window.getComputedStyle(body);
            var pad = parseFloat(bodyStyle.paddingBottom) || 0;
            return Math.ceil(maxBottom + scrollTop + pad);
         }
         // Smallest SHRINK worth reporting. measureContentHeight already ceils,
         // so nothing sub-pixel reaches here; what this absorbs is a 1-2px
         // rounding flip-flop between two layout passes, which the host cannot
         // act on without the resize itself becoming a layout change inside this
         // frame — the feedback loop.
         //
         // Applied to shrinks ONLY, deliberately. A frame a few pixels too tall
         // shows dead space; a few pixels too short CLIPS, and the frame has no
         // internal scrollbar. The asymmetry also stops the two sides' bands
         // compounding: the host runs its own epsilon against ITS height, which
         // its MIN clamp guarantees can differ from lastHeight here, so two
         // symmetric 8px bands leave a dead zone wider than either. Growing at
         // 1px precision keeps the host's band the only one that applies.
         var RESIZE_EPSILON = 8;
         var resizePending = false;

         function emitSize() {
            var h = measureContentHeight();
            if (h < lastHeight && lastHeight - h < RESIZE_EPSILON) return;
            if (h === lastHeight) return;
            lastHeight = h;
            try {
               // Bound: a host has said hello. Legacy hosts never do, and resize is only a height.
               window.parent.postMessage(
                  { type: "publisher:resize", height: h },
                  boundOrigin || "*",
               );
            } catch (_e) {
               /* ignore */
            }
         }

         // Coalesce a burst into one message per frame.
         //
         // ResizeObserver on documentElement fires on EVERY layout change, so a
         // dashboard whose tiles resolve one by one used to post a height per
         // tile. The host resized on each, which is what made an embedded app
         // visibly jitter while it loaded. Same `pending`-flag idiom as the SSE
         // reload debounce below; rAF rather than a timeout because the next
         // paint is exactly when a coalesced layout is worth measuring.
         //
         // Trailing edge, not leading: the last measurement in a burst is the
         // settled one, and reporting the first would send a stale height.
         function postSize() {
            if (resizePending) return;
            resizePending = true;
            var schedule =
               typeof requestAnimationFrame === "function"
                  ? requestAnimationFrame
                  : function (fn) {
                       setTimeout(fn, 16);
                    };
            schedule(function () {
               resizePending = false;
               emitSize();
            });
         }
         // Initial + observe content changes
         // The first report goes out synchronously: the host shows a
         // MIN_EMBED_HEIGHT placeholder until one arrives, so deferring it by a
         // frame would leave a collapsed frame for no benefit. Only the bursts
         // that follow need coalescing.
         if (document.readyState === "loading") {
            document.addEventListener("DOMContentLoaded", emitSize);
         } else {
            emitSize();
         }
         window.addEventListener("load", emitSize);
         if (typeof ResizeObserver !== "undefined") {
            var ro = new ResizeObserver(postSize);
            // Observe documentElement so we catch any layout change
            ro.observe(document.documentElement);
         } else {
            // Fallback: poll once a second
            setInterval(postSize, 1000);
         }
      }
   }

   // --- SSE live reload --------------------------------------------------
   // In-app viewer only. A hosted embed surface (/apps/...) is a customer's page: a reload
   // on publish would throw away an end user's state, the events route is not one an embed
   // session may call (so onerror's auto-reconnect would loop), and the credentialed
   // cross-origin request is exactly what that surface keeps to a minimum. The resize
   // postMessage below still runs there; it is what Publisher.embed on the host relies on.
   function setUpLiveReload() {
      if (!inAppMatch) return;
      if (!ctx.environment || !ctx.package) return;
      if (fixedVersion) return; // a version never changes
      if (typeof EventSource === "undefined") return;
      var url =
         apiBase +
         "/environments/" +
         encodeURIComponent(ctx.environment) +
         "/packages/" +
         encodeURIComponent(ctx.package) +
         "/events";
      try {
         var es = new EventSource(url, { withCredentials: true });
         var pending = false;
         es.addEventListener("changed", function () {
            if (pending) return;
            pending = true;
            // Tiny debounce to coalesce a flurry of saves
            setTimeout(reloadWithNonce, 100);
         });
         es.onerror = function () {
            // Browser will auto-reconnect; nothing to do.
         };
      } catch (_e) {
         // SSE may be blocked (e.g. corp proxy) — non-fatal.
      }
   }

   // --- Public API --------------------------------------------------------
   window.Publisher = {
      query: query,
      queryFull: queryFull,
      model: model,
      packageResource: packageResource,
      embed: embed,
      context: ctx,
      get colorScheme() {
         return colorScheme;
      },
      onColorScheme: onColorScheme,
      colorSchemeApplied: colorSchemeApplied,
      setToken: function (token) {
         bearerToken = token || null;
      },
      on: on,
      emit: emit,
      get givens() {
         return cloneGivens(givensStore);
      },
      setGivens: setGivens,
      onGivensChange: onGivensChange,
   };

   // Auto-init the in-iframe behaviors, the host bus and the live-reload subscription.
   // All are no-ops if not applicable.
   setUpHostBus();
   setUpEmbeddedSelfBehaviors();
   setUpColorScheme();
   setUpLiveReload();
})();
