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
//   - Publisher.on(type, fn) → unsubscribe  (host → page: app.* only; fn(payload, meta) may return a value
//       or promise, which answers a request. The host's givens reach the page through onGivensChange.)
//   - Publisher.emit(type, payload) → boolean  (page → host event, app.* only; true when posted or queued
//       for the bind, false when the bus is off, no host is expected to answer, the queue (100 events) is full,
//       or the payload cannot be cloned)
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
// host answers every offer and every iframe load with `hello` { host, n } (its instance and its hello
// count), transferring a MessagePort. All else rides the port. The page keeps one link, to one host: a hello
// from another host replaces it, and a later hello from the linked host is answered with the event
// `hello.seen` { n } (or, before the proof, moves the link to its newer port). It proves itself on the link
// with the request `hello` { nonce, handles, n } (n: the newest hello it has seen), at DOMContentLoaded or
// its first query. The one reply is the bind { kind: "bind", token?, givens }; the page binds on nothing else.
// The host sends nothing on a port until the nonce checks out, so a document that navigated into the frame
// gets nothing. Events (app.*, query.ran, version.unavailable) queue, up to 100, until the link binds, and
// are dropped if no host has said hello in 5 s from start or no bind comes in 15 s from the proof, after which
// the same host's next hello is proved afresh, as if from a new host; the page tells a bound link its handles and
// givens, as snapshots, whenever they differ from what it has heard. A query waits up to 5 s from start for the bind;
// on a 401 it retries once, at once if a newer token arrived, else after auth.token.request (10 s from its post),
// which is only posted on a bound link. A 401 on a link that has not bound waits for it to settle, at most 15 s from
// that link's proof; a replacement link starts its own wait, and a link whose wait runs out fails the query with its
// 401. Page → host: handles.changed, givens.changed, query.ran, version.unavailable, auth.token.request, hello.seen,
// app.*.
// Host → page: givens.set and app.*. The host puts what it holds in every bind { givens }. A givens.set is applied to the
// page's store and answered { applied, givens }, after the givens.changed it caused. Until the page has an onGivensChange
// listener, the bind's givens and each givens.set, which is still answered "unhandled", wait in a seed, merged in arrival
// order and kept across a link replacement; the first listener applies the seed at once, and the host hears the store, only
// if that differs from what it was told, and then the handles.
// What the host holds, and puts in every bind, is described at rebuildHeld; the page never reports a store it did not set.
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
   // A plain object: no prototype, or one whose own prototype is none. Not a test against this realm's Object.prototype, which an iframe's objects do not share.
   function hasPlainPrototype(v) {
      var proto = Object.getPrototypeOf(v);
      return proto === null || Object.getPrototypeOf(proto) === null;
   }
   // What JSON carries as it is: strings, finite numbers, booleans, null, and dense arrays and plain objects of them, none with a toJSON. The page copies the givens it receives through JSON, so a value that is not would not reach it as sent. `ancestors` holds the objects being walked, so a cycle is refused and an object under two keys is not.
   function isJson(v, ancestors) {
      if (v === null || typeof v === "string" || typeof v === "boolean") {
         return true;
      }
      if (typeof v === "number") return Number.isFinite(v);
      if (
         typeof v !== "object" ||
         ancestors.has(v) ||
         typeof v.toJSON === "function"
      ) {
         return false;
      }
      ancestors.add(v);
      var inner = function (x) {
         return isJson(x, ancestors);
      };
      var ok;
      if (Array.isArray(v)) {
         ok = true;
         for (var i = 0; ok && i < v.length; i++) {
            ok = i in v && inner(v[i]);
         }
      } else {
         ok = hasPlainPrototype(v) && Object.values(v).every(inner);
      }
      ancestors.delete(v);
      return ok;
   }
   // The JSON copy of a givens.set's `givens`; undefined unless it is a JSON object. The walk is inside the try: one too deep for the stack is refused like any other value.
   function jsonObjectCopy(v) {
      try {
         if (!isPlainObject(v) || !isJson(v, new Set())) return undefined;
         var json = JSON.stringify(v);
         var copy = json === undefined ? undefined : JSON.parse(json);
         return isPlainObject(copy) ? copy : undefined;
      } catch (_e) {
         return undefined;
      }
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
               // Only a refusal that the package cannot serve this version (malformed 400, unknown 404, archived 410) is an answer; a 401, 403 or 429 can change.
               if (
                  res.status === 400 ||
                  res.status === 404 ||
                  res.status === 410
               ) {
                  return null;
               }
               if (!res.ok) throw new Error("version check " + res.status);
               return res.json();
            })
            .then(function (pkg) {
               return pkg && pkg.versionId === pageVersion
                  ? pageVersion
                  : undefined;
            }));
         // A check that failed (any other status, no answer) is not remembered: this query runs unpinned and the next one asks again.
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
   // A host answers a proof within TOKEN_WAIT_MS of receiving it, so a link waits longer than that for its bind.
   var LINK_WAIT_MS = TOKEN_WAIT_MS + BIND_WAIT_MS;
   var OUTBOX_LIMIT = 100;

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
   // The host the page is linked to, or null: { host, n (its newest hello), port, origin, proofId, bound, lost (no bind within
   // LINK_WAIT_MS of the proof), told: { handles, givens } (what that host has heard), timer, settled (true at the bind or when the
   // link is replaced, false when it is lost), settle }.
   var link = null;
   var outbox = []; // { type, payload } events held, in order, until a link binds
   var proofReleased = false;
   var bound = false; // a link has bound
   var boundPromise = null; // resolves true at the first bind, false when BIND_WAIT_MS after runtime start pass without one
   var resolveBound = null;
   var bindWaits = false; // a host could bind, so queries wait for it
   var bindExpired = false;
   var bindExpiryTimer = null;
   var handlers = new Map();
   var givensStore = Object.create(null);
   var givensSet = false; // setGivens has changed the store: only then is the store the page's to report
   var seed = Object.create(null); // the host's givens patches (a null stays a tombstone) while no listener takes them, applied at the first one
   var givensListeners = [];
   var handlesScheduled = false;
   var unscopedWarned = false;
   var tokenWait = null;
   var tokenSettle = null;
   var tokenTimer = null;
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
         // An event has no reply to carry the error, so it is reported here.
         results.forEach(function (r) {
            r.catch(function (err) {
               console.error(
                  "Publisher: a handler for '" + m.type + "' threw",
                  err,
               );
            });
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

   // false when the post threw: a payload that cannot be cloned throws DataCloneError, which `onError` gets.
   function portPost(port, type, payload, extra, onError) {
      try {
         port.postMessage(makeEnvelope(type, payload, extra));
         return true;
      } catch (err) {
         if (onError) onError(err);
         return false;
      }
   }
   // An event for the host: posted on a bound link, else held, in order, for the bind. false when it can go nowhere (the bus
   // is off, no host answered in time, the queue is full) or its payload cannot be cloned.
   function sendEvent(type, payload) {
      if (link && link.bound) return portPost(link.port, type, payload);
      if (link ? link.lost : !bindWaits || bindExpired) return false;
      if (outbox.length >= OUTBOX_LIMIT) return false;
      try {
         // A snapshot, as a post would take; older browsers have no structuredClone, so their bad payloads fail at the post.
         outbox.push({
            type: type,
            payload:
               typeof structuredClone === "function"
                  ? structuredClone(payload)
                  : payload,
         });
         return true;
      } catch (_e) {
         return false;
      }
   }
   // A queued version.unavailable that is dropped never reached the host, so the next one may go.
   function dropOutbox() {
      if (
         outbox.some(function (e) {
            return e.type === "version.unavailable";
         })
      ) {
         versionUnavailableSent = false;
      }
      outbox.length = 0;
   }
   function flushOutbox() {
      outbox.splice(0).forEach(function (e) {
         portPost(link.port, e.type, e.payload);
      });
   }
   // handles.changed and givens.changed are snapshots, not events: a bound link is told each when it differs from what it has heard.
   function tellHandles() {
      if (!link || !link.bound) return;
      var handles = handleTypes();
      var json = JSON.stringify(handles);
      if (json === link.told.handles) return;
      link.told.handles = json;
      portPost(link.port, "handles.changed", { handles: handles });
   }
   function tellGivens() {
      if (
         !givensSet ||
         !link ||
         !link.bound ||
         sameValue(link.told.givens, givensStore)
      ) {
         return;
      }
      link.told.givens = cloneGivens(givensStore);
      portPost(link.port, "givens.changed", {
         givens: cloneGivens(givensStore),
      });
   }

   function handleTypes() {
      var types = Array.from(handlers.keys()).filter(function (t) {
         return handlers.get(t).length > 0;
      });
      if (givensListeners.length > 0) types.push("givens.set");
      return types;
   }
   // One handles.changed per task however many handlers a page adds in a row; before the bind, the proof carries them and the bind tells the rest.
   function scheduleHandlesChanged() {
      if (handlesScheduled) return;
      handlesScheduled = true;
      Promise.resolve().then(function () {
         handlesScheduled = false;
         tellHandles();
      });
   }

   function on(type, fn) {
      if (type === "givens.set") {
         throw new TypeError(
            "Publisher.on(type, fn): the host's givens come through Publisher.onGivensChange(fn)",
         );
      }
      checkType(type, [], "Publisher.on(type, fn)");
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
   // A copy per key that keeps a key set to undefined, which hides a held given for one query; a function or a symbol is dropped as a JSON copy drops it. No prototype, so a key named __proto__ stays an own property.
   function copyOwnGivens(g) {
      var out = Object.create(null);
      Object.keys(g).forEach(function (k) {
         if (g[k] === undefined) {
            out[k] = undefined;
            return;
         }
         var json = JSON.stringify(g[k]);
         if (json !== undefined) out[k] = JSON.parse(json);
      });
      return out;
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
      var next = Object.assign(Object.create(null), givensStore);
      Object.keys(patch).forEach(function (k) {
         if (patch[k] === null) delete next[k];
         else next[k] = patch[k];
      });
      if (sameValue(next, givensStore)) return;
      givensStore = next;
      givensSet = true;
      if (!unscopedWarned && !(ctx.environment && ctx.package)) {
         unscopedWarned = true;
         console.warn(
            "Publisher.setGivens: this page names no environment/package, so held givens are not sent with queries; pass opts.givens to each query.",
         );
      }
      givensListeners.slice().forEach(function (fn) {
         try {
            fn(cloneGivens(givensStore));
         } catch (err) {
            // Reported, not rethrown: one listener must not stop the rest.
            console.error("Publisher.onGivensChange: a listener threw", err);
         }
      });
      tellGivens();
   }
   function onGivensChange(fn) {
      if (typeof fn !== "function") {
         throw new TypeError(
            "Publisher.onGivensChange(fn): fn must be a function",
         );
      }
      givensListeners.push(fn);
      applySeed();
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
   function seedGivens(patch) {
      try {
         Object.assign(seed, cloneGivens(patch));
      } catch (_e) {
         /* a patch that is not JSON would not have applied either */
      }
   }
   // The bind's givens: into the store, or into the seed while no listener takes them.
   function receiveGivens(patch) {
      if (givensListeners.length > 0) applyGivensSet({ givens: patch });
      else seedGivens(patch);
   }
   // At the first listener, synchronously: the seed applies, and setGivens reports a store that differs from what the host
   // was told (told.givens is not reset: no repeat), and then the host hears the handles. Report first, so the host
   // promotes the store with the seed in it.
   function applySeed() {
      if (Object.keys(seed).length === 0) return;
      var patch = seed;
      seed = Object.create(null);
      applyGivensSet({ givens: patch });
      tellHandles();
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
   // The bind, the one reply to the proof: the token applies first; what was held goes; the page tells the host the handles that
   // changed since the proof; its givens apply (so they beat the page's startup defaults, or wait in the seed) and the host
   // hears the store if that differs from them; and the waiting queries go.
   function onBind(state) {
      if (isString(state.token) && state.token) applyAuthToken(state);
      link.bound = true;
      link.lost = false;
      clearTimeout(link.timer);
      link.settle(true);
      // A request asked of a link that has since been replaced goes to this one, unless the bind brought the token.
      if (tokenRequestId !== null) postTokenRequest();
      flushOutbox();
      tellHandles();
      var carried = isPlainObject(state.givens) ? state.givens : {};
      try {
         // Set before they apply, so applying them is not reported back to the host that sent them.
         link.told.givens = cloneGivens(carried);
      } catch (err) {
         // A port carries what JSON cannot (a bigint, a cycle); the bind still stands without them.
         console.error(
            "Publisher: the host's givens are not JSON, dropped",
            err,
         );
         carried = {};
         link.told.givens = {};
      }
      if (Object.keys(carried).length > 0) receiveGivens(carried);
      tellGivens();
      if (!bound) {
         bound = true;
         clearTimeout(bindExpiryTimer);
         resolveBound(true);
      }
   }
   // A reply on the link's port: the bind to the proof, or the host's answer to our auth.token.request ({ token }, or an error
   // ("unhandled" when it has no token to give)). Anything else is ignored.
   function onPortReply(m) {
      if (m.type === "hello") {
         var state = isPlainObject(m.payload) ? m.payload : {};
         if (
            m.id === link.proofId &&
            !link.bound &&
            !m.error &&
            state.kind === "bind"
         ) {
            onBind(state);
         }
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
      if (bound || !bindWaits) return Promise.resolve(bound);
      releaseProof();
      return boundPromise;
   }
   // Resolves true when a token arrives (as the reply), false on an error reply or TOKEN_WAIT_MS after the request is posted.
   // Concurrent callers share one wait. Only a bound link can be asked.
   function awaitToken() {
      if (!tokenWait) {
         var done = false;
         tokenWait = new Promise(function (resolve) {
            tokenSettle = function (ok) {
               if (done) return;
               done = true;
               clearTimeout(tokenTimer);
               tokenWait = null;
               tokenSettle = null;
               tokenRequestId = null;
               resolve(ok);
            };
         });
         tokenRequestId = "p" + ++requestSeq;
         postTokenRequest();
      }
      return tokenWait;
   }
   // The outstanding request goes to the link, and its TOKEN_WAIT_MS runs from this post.
   function postTokenRequest() {
      var settle = tokenSettle;
      clearTimeout(tokenTimer);
      tokenTimer = setTimeout(function () {
         settle(false);
      }, TOKEN_WAIT_MS);
      portPost(link.port, "auth.token.request", undefined, {
         id: tokenRequestId,
      });
   }
   // After a 401 to a request that carried `sent`: true when a retry could succeed, never with `sent` itself.
   function refreshToken(sent) {
      if (bearerToken !== sent) return Promise.resolve(true);
      if (link && link.bound) {
         return awaitToken().then(function (ok) {
            return ok && bearerToken !== sent;
         });
      }
      if (!link || link.proofId === null) return Promise.resolve(false);
      // A proof is out: its bind may bring a token, and a link that binds with none is asked. A link that is lost gives up.
      return link.settled.then(function (ok) {
         return ok && refreshToken(sent);
      });
   }
   // fetch carrying the bearer token. A 401 earns one retry once a token is to be had; a retry is never retried. `init` may
   // be a function, called for each attempt, so a retry sees what changed while it waited.
   async function authedFetch(url, init) {
      var sent = bearerToken;
      function attempt() {
         var base = typeof init === "function" ? init() : init;
         return fetch(
            url,
            Object.assign({ credentials: "include" }, base, {
               headers: Object.assign({}, base && base.headers, authHeaders()),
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
      if (type === "givens.set") {
         return givensListeners.length > 0 ? [applyGivensSet] : [];
      }
      return (handlers.get(type) || []).slice();
   }

   // The proof waits for DOMContentLoaded or the first query, so handlers a deferred script registers still ride it.
   function releaseProof() {
      proofReleased = true;
      sendProof();
   }
   function sendProof() {
      var proved = link;
      if (!proofReleased || !proved || proved.proofId !== null) return;
      proved.proofId = "p" + ++requestSeq;
      var handles = handleTypes();
      proved.told.handles = JSON.stringify(handles);
      portPost(
         proved.port,
         "hello",
         { nonce: pageNonce, handles: handles, n: proved.n },
         { id: proved.proofId },
      );
      // A host that never answers must not hold the page's events for good.
      proved.timer = setTimeout(function () {
         proved.lost = true;
         dropOutbox();
         // A token request carried over a replacement has no link left to answer it.
         if (tokenSettle) tokenSettle(false);
         proved.settle(false);
      }, LINK_WAIT_MS);
   }

   // The link's port, wired to hear the host.
   function listen(port) {
      port.onmessage = function (ev) {
         onPortMessage(ev, port);
      };
   }
   // A hello is a host offering a port, numbered per host. A host the page is not linked to replaces the link; a linked host's
   // later hello is answered with hello.seen, or, before the proof, moves the link to the newer port.
   function onWindowMessage(e) {
      if (e.source !== window.parent || !originAllowed(e.origin)) return;
      var m = e.data;
      if (!isEnvelope(m) || m.type !== "hello" || m.reply) return;
      var port = e.ports && e.ports[0];
      var p = m.payload;
      if (
         !port ||
         !isPlainObject(p) ||
         !isString(p.host) ||
         p.host === "" ||
         !Number.isInteger(p.n) ||
         p.n < 1
      ) {
         return;
      }
      if (link && link.host === p.host && !link.lost) {
         if (link.proofId === null) {
            link.port.close();
            link.port = port;
            link.origin = e.origin;
            listen(port);
         } else {
            portPost(link.port, "hello.seen", { n: p.n });
            port.close();
         }
         link.n = p.n;
         return;
      }
      if (link) {
         link.port.close();
         clearTimeout(link.timer);
         // A request out on the old link waits for the new link's bind, which posts it again; a timer left running would end it first.
         clearTimeout(tokenTimer);
         link.settle(true);
      }
      var settle;
      link = {
         host: p.host,
         n: p.n,
         port: port,
         origin: e.origin,
         proofId: null,
         bound: false,
         lost: false,
         told: { handles: null, givens: null },
         timer: null,
         settled: new Promise(function (resolve) {
            settle = resolve;
         }),
         settle: settle,
      };
      listen(port);
      sendProof();
   }

   function onPortMessage(e, port) {
      var m = e.data;
      if (!isEnvelope(m) || !link || port !== link.port) return;
      if (m.reply) {
         onPortReply(m);
         return;
      }
      // Still answered "unhandled": the seed is for a handler that comes later, not an answer.
      if (
         m.type === "givens.set" &&
         givensListeners.length === 0 &&
         isPlainObject(m.payload && m.payload.givens)
      ) {
         seedGivens(m.payload.givens);
      }
      dispatchMessage(
         handlersFor(m.type),
         m,
         { type: m.type, origin: link.origin, id: m.id },
         function (payload, extra) {
            var carried = Object.assign({ id: m.id, reply: true }, extra);
            portPost(port, m.type, payload, carried, function (err) {
               // A reply the port cannot carry is answered as an error, not left for the host to wait out.
               console.error(
                  "Publisher: the reply to '" + m.type + "' failed",
                  err,
               );
               portPost(port, m.type, undefined, {
                  id: m.id,
                  reply: true,
                  error: {
                     code: "handler_error",
                     message: "The page's reply could not be sent",
                  },
               });
            });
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
         bindWaits = true;
         bindExpiryTimer = setTimeout(function () {
            bindExpired = true;
            if (!link) dropOutbox();
            resolveBound(false);
         }, BIND_WAIT_MS);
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
      // The options are read now, the objects in them copied: a caller may reuse and change its opts while the call waits.
      var body = { compactJson: compactJson };
      if (malloyQuery) body.query = malloyQuery;
      if (opts.sourceName) body.sourceName = opts.sourceName;
      if (opts.queryName) body.queryName = opts.queryName;
      if (opts.filterParams) body.filterParams = cloneGivens(opts.filterParams);
      if (opts.bypassFilters) body.bypassFilters = true;
      var ownGivens = opts.givens && copyOwnGivens(opts.givens);
      var requestedVersion = opts.versionId;
      var meta = opts.meta;
      // The host's token, and its givens when the page takes them by now, ride this query, not a 401 and a retry.
      await awaitBind();
      // The page's own version and held givens apply only to its own package: a
      // query aimed elsewhere gets that package's latest, and only the givens it names.
      var isOwnPackage =
         target.env === ctx.environment && target.pkg === ctx.package;
      var versionId =
         requestedVersion || (isOwnPackage ? await pinnedVersion() : undefined);
      if (versionId) body.versionId = versionId;

      // Held givens are read for each attempt, so a retry after a late bind carries what the bind brought, and `body`
      // stays the attempt that ran, which query.ran and meta report.
      function attemptInit() {
         var held = isOwnPackage && Object.keys(givensStore).length > 0;
         delete body.givens;
         if (ownGivens || held) {
            body.givens = Object.assign(
               Object.create(null),
               held ? givensStore : null,
               ownGivens,
            );
            // A key set to undefined hid its held given; it is not sent, so query.ran does not report it.
            Object.keys(body.givens).forEach(function (k) {
               if (body.givens[k] === undefined) delete body.givens[k];
            });
         }
         return {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify(body),
         };
      }
      var started = Date.now();
      var res = await authedFetch(url, attemptInit);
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
      if (meta && typeof meta === "object") {
         meta.servedFrom = json.servedFrom == null ? null : json.servedFrom;
         meta.path = json.path == null ? null : json.path;
         meta.executionTimeMs =
            json.executionTimeMs == null ? null : json.executionTimeMs;
         meta.versionId = body.versionId || null;
      }
      // The server's QueryResult always has `result` as a JSON-encoded string.
      // Parse it before handing it back so callers see real JS values.
      var result = JSON.parse(json.result);
      if (link) {
         var ran = {
            environment: target.env,
            package: target.pkg,
            modelPath: modelPath,
            givens: body.givens || {},
            versionId: versionId || null,
            rowCount: rowCountOf(result),
            elapsedMs: Date.now() - started,
         };
         if (body.sourceName) ran.sourceName = body.sourceName;
         if (body.queryName) ran.queryName = body.queryName;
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
      // Read now, as rawQuery's options are.
      var requestedVersion = opts.versionId;
      var limit = opts.limit;
      await awaitBind();
      var versionId =
         requestedVersion ||
         (target.env === ctx.environment && target.pkg === ctx.package
            ? await pinnedVersion()
            : undefined);
      var params = [];
      if (versionId) params.push("versionId=" + encodeURIComponent(versionId));
      // A list (the package's runs) reads its newest `limit` entries.
      if (limit > 0 && Number.isInteger(limit)) params.push("limit=" + limit);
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
   var MAX_CANDIDATES = 4;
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
      // A URL object is taken as its href. A blank src would resolve against the host's own URL, whose origin the embed would then trust.
      var src =
         options.src && isString(options.src.href)
            ? options.src.href
            : options.src;
      if (!isString(src) || src.trim() === "") {
         throw new Error(
            "Publisher.embed: opts.src is required, and not blank",
         );
      }
      var nonce = randomId();
      var pageOrigin = new URL(src, document.baseURI).origin;
      // The origin, not the URL's scheme: a blob: URL of an https page has an https origin.
      if (!/^https?:/.test(pageOrigin)) {
         throw new Error("Publisher.embed: opts.src needs an http(s) origin");
      }
      var iframe = document.createElement("iframe");
      iframe.src = embedUrl(src, options.token, nonce);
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
      var hostId = randomId();
      var helloN = 0; // hellos posted; the page names the newest it has seen
      // The host's end of each hello's channel, by hello number, until its proof arrives.
      var candidates = new Map();
      // The page's link: the port of the proof that was adopted, the newest hello it has seen, whether it takes givens (its
      // handles have ever listed givens.set), and its report (see rebuildHeld).
      var link = null;
      // What the host holds for the page, and puts in every bind (see rebuildHeld). It outlives the document.
      var heldGivens = Object.create(null);
      var tokenFlight = null;
      var gone = false;

      // A fresh channel per hello: the page's end rides the message, ours is a candidate until it proves the nonce.
      function sayHello() {
         if (gone) return;
         var channel = new MessageChannel();
         var port = channel.port1;
         var n = helloN + 1;
         port.onmessage = function (e) {
            onPortMessage(port, n, e);
         };
         try {
            iframe.contentWindow.postMessage(
               makeEnvelope("hello", { host: hostId, n: n }),
               pageOrigin,
               [channel.port2],
            );
         } catch (_e) {
            port.close();
            channel.port2.close();
            return;
         }
         helloN = n;
         candidates.set(n, port);
         if (candidates.size > MAX_CANDIDATES) {
            var oldest = candidates.keys().next().value;
            candidates.get(oldest).close();
            candidates.delete(oldest);
         }
      }

      // Posts the sends that waited for the page to have seen the newest hello.
      function flushQueued() {
         queued.splice(0).forEach(function (go) {
            go();
         });
      }

      function holdGivens(patch) {
         var next = Object.assign(Object.create(null), heldGivens);
         Object.keys(patch).forEach(function (k) {
            if (patch[k] === null) delete next[k];
            else next[k] = patch[k];
         });
         heldGivens = next;
      }

      // What the host holds for the page: the link's last report with the `givens.set` sends still pending over it, in send
      // order (posted to this link or not posted yet; an earlier document's bind carried the rest). Until the page first
      // reports on a link, the givens that link's bind carried stand in for its report, and sends merged before that bind are
      // part of them. It is rebuilt when the page reports, when it answers a `givens.set` successfully, and when the link
      // starts taking `givens.set`; until the link takes it a rebuild changes nothing, so held then moves only by the host's
      // own sends, and an error, an `unhandled` reply or a timeout does not rebuild, so a failed send stays held until the next
      // rebuild. The page posts its report before its reply, so a report that arrives while a send is unanswered includes it or
      // predates it: the patch over it keeps the send's keys, and holds its value over a key the page's listener reset until the
      // reply.
      function rebuildHeld() {
         if (!link.takes || !link.report) return;
         heldGivens = link.report;
         pending.forEach(function (waiting) {
            if (
               waiting.patch &&
               (waiting.link === null || waiting.link === link)
            ) {
               holdGivens(waiting.patch);
            }
         });
      }

      // A link takes givens once its handles have listed givens.set; what it reported before then becomes held.
      function noteHandles(handles) {
         if (link.takes || handles.indexOf("givens.set") === -1) return;
         link.takes = true;
         rebuildHeld();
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
                        // A token that is empty or not a string is a getToken that failed, not a token.
                        if (typeof token !== "string" || token === "") {
                           reject(new Error("getToken returned no token"));
                        } else resolve(token);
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

      // The reply to the page's auth.token.request; a getToken that fails answers with handler_error, whose message is
      // generic, since the page is not the host's to tell what the token service said.
      function answerTokenRequest() {
         return fetchToken().then(
            function (token) {
               return { token: token };
            },
            function (err) {
               console.error("Publisher: getToken failed", err);
               throw new Error("getToken failed");
            },
         );
      }

      // The bind: the one reply to a proof, with the token (a failing getToken sends none) and the givens held for it.
      function bindReply(id, forLink) {
         Promise.resolve(
            options.getToken
               ? fetchToken().catch(function (err) {
                    console.error("Publisher: getToken failed", err);
                 })
               : undefined,
         ).then(function (token) {
            if (gone || link !== forLink) return;
            var state = { kind: "bind" };
            if (token) state.token = token;
            state.givens = heldGivens;
            forLink.report = heldGivens;
            portPost(forLink.port, "hello", state, { id: id, reply: true });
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

      // The page's proof, on candidate `k`'s port. Until the nonce checks out the host sends nothing on it.
      function onProof(port, k, m) {
         var p = m.payload;
         if (!isPlainObject(p) || p.nonce !== nonce) return;
         // The newest hello the page says it has seen; a number that cannot be one counts as the proof's own.
         var n = Number.isInteger(p.n) && p.n >= k && p.n <= helloN ? p.n : k;
         if (link) link.port.close();
         candidates.delete(k);
         candidates.forEach(function (other, num) {
            if (num <= n) {
               other.close();
               candidates.delete(num);
            }
         });
         link = { port: port, seen: n, takes: false, report: null };
         noteHandles(handlesOf(p));
         if (link.seen === helloN) flushQueued();
         bindReply(m.id, link);
      }

      // The page has seen hello `n` of this host.
      function onHelloSeen(payload) {
         var n = payload && payload.n;
         if (!Number.isInteger(n) || n <= link.seen || n > helloN) return;
         link.seen = n;
         var seen = candidates.get(n);
         if (seen) seen.close();
         candidates.delete(n);
         if (n === helloN) flushQueued();
      }

      // Candidates take only a proof; the link's port is the one the page is heard on.
      function onPortMessage(port, k, e) {
         var m = e.data;
         if (gone || !isEnvelope(m)) return;
         if (!link || port !== link.port) {
            if (
               candidates.get(k) === port &&
               m.type === "hello" &&
               m.id !== undefined &&
               !m.reply
            ) {
               onProof(port, k, m);
            }
            return;
         }
         if (m.type === "hello.seen") {
            onHelloSeen(m.payload);
            return;
         }
         if (m.reply) {
            // Only the reply to a request of that type, posted to this link, settles it.
            var asked = pending.get(m.id);
            if (!asked || asked.type !== m.type || asked.link !== link) return;
            var waiting = takePending(m.id);
            if (m.error) {
               var err = new Error(
                  "Publisher.embed: " +
                     ((m.error && m.error.message) || m.type),
               );
               err.code = m.error && m.error.code;
               waiting.reject(err);
            } else {
               waiting.resolve(m.payload);
               if (m.type === "givens.set") rebuildHeld();
            }
            return;
         }
         var isRequest = m.id !== undefined;
         if (
            m.type === "givens.changed" &&
            isPlainObject(m.payload && m.payload.givens)
         ) {
            // A page that never takes givens.set reports only startup defaults, which must not replace what the host holds.
            link.report = Object.assign(Object.create(null), m.payload.givens);
            rebuildHeld();
         }
         if (m.type === "handles.changed") noteHandles(handlesOf(m.payload));
         var list = (hostHandlers.get(m.type) || []).slice();
         if (m.type === "auth.token.request" && isRequest && options.getToken) {
            list.unshift(answerTokenRequest);
         }
         dispatchMessage(
            list,
            m,
            { type: m.type, id: m.id },
            function (payload, extra) {
               // A newer proof may have closed this port while the handler ran.
               if (!gone && link && port === link.port) {
                  portPost(
                     port,
                     m.type,
                     payload,
                     Object.assign({ id: m.id, reply: true }, extra),
                     function (err) {
                        // A reply the port cannot carry is answered as an error, not left for the page to wait out.
                        console.error(
                           "Publisher: the reply to '" + m.type + "' failed",
                           err,
                        );
                        portPost(port, m.type, undefined, {
                           id: m.id,
                           reply: true,
                           error: {
                              code: "handler_error",
                              message: "The host's reply could not be sent",
                           },
                        });
                     },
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
         candidates.forEach(function (port) {
            port.close();
         });
         candidates.clear();
         if (link) link.port.close();
         link = null;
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
         // A request to the page; queued until a proved page has seen the latest hello, rejected after 5 s.
         send: function (type, payload) {
            checkType(type, ["givens.set"], "Publisher.embed send");
            return new Promise(function (resolve, reject) {
               if (gone) {
                  reject(new Error("Publisher.embed: destroyed"));
                  return;
               }
               var patch;
               if (type === "givens.set") {
                  // One copy, held and posted alike, so a change the caller makes after the send reaches neither.
                  var copy = jsonObjectCopy(
                     isPlainObject(payload) ? payload.givens : undefined,
                  );
                  if (!copy) {
                     reject(
                        new TypeError(
                           "Publisher.embed send: givens.set needs givens, a JSON object",
                        ),
                     );
                     return;
                  }
                  payload = Object.assign({}, payload, { givens: copy });
                  patch = copy;
                  holdGivens(copy);
               }
               var id = "h" + ++seq;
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
                  type: type,
                  patch: patch,
                  link: null,
               });
               function go() {
                  if (!pending.has(id)) return;
                  pending.get(id).link = link;
                  portPost(
                     link.port,
                     type,
                     payload,
                     { id: id },
                     function (err) {
                        var waiting = takePending(id);
                        if (waiting) waiting.reject(err);
                     },
                  );
               }
               if (link && link.seen === helloN) go();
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
               // Linked: a host has said hello. Legacy hosts never do, and resize is only a height.
               window.parent.postMessage(
                  { type: "publisher:resize", height: h },
                  (link && link.origin) || "*",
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

   // The package-relative path of a URL this page could have loaded from its package
   // (`/environments/<env>/packages/<pkg>/app.js` is `public/app.js`), or null.
   function packagePathOf(href) {
      var u;
      try {
         u = new URL(href, location.href);
      } catch (_e) {
         return null;
      }
      if (u.origin !== location.origin) return null;
      if (u.pathname.indexOf(inAppMatch[0]) !== 0) return null;
      var rest = u.pathname.slice(inAppMatch[0].length);
      if (rest === "" || rest.charAt(rest.length - 1) === "/") {
         rest = rest + "index.html";
      }
      return "public/" + safeDecode(rest);
   }

   // The package files this page loaded: its own document, and every script,
   // stylesheet, image or fetch it made under the package.
   function loadedPackagePaths() {
      var hrefs = [location.href];
      try {
         var entries = performance.getEntriesByType("resource");
         for (var i = 0; i < entries.length; i++) hrefs.push(entries[i].name);
      } catch (_e) {
         // No resource timing: the document's own elements still count.
      }
      var els = document.querySelectorAll
         ? document.querySelectorAll("script[src], link[href]")
         : [];
      for (var j = 0; j < els.length; j++) {
         hrefs.push(els[j].src || els[j].href);
      }
      var paths = {};
      for (var k = 0; k < hrefs.length; k++) {
         var p = hrefs[k] && packagePathOf(hrefs[k]);
         if (p) paths[p] = true;
      }
      return paths;
   }

   // Whether a `changed` event concerns this page. An event with no paths (a server
   // that predates them) reloads, as before. A model, publisher.json or anything else
   // outside public/ reloads, since it changes what queries answer. A file in public/
   // reloads only when this page loaded it, so a JSON file an agent writes for another
   // page does not throw away this page's filters.
   function changeConcernsPage(data) {
      var paths;
      try {
         paths = JSON.parse(data).paths;
      } catch (_e) {
         return true;
      }
      if (!paths || !paths.length || typeof URL === "undefined") return true;
      var loaded = null;
      for (var i = 0; i < paths.length; i++) {
         var p = String(paths[i]);
         if (p.indexOf("public/") !== 0 || /\.(malloy|malloynb)$/i.test(p)) {
            return true;
         }
         if (!loaded) loaded = loadedPackagePaths();
         if (loaded[p]) return true;
      }
      return false;
   }

   // A hidden page closes its stream and opens a new one when it is shown again.
   // A browser allows about six HTTP/1.1 connections to one origin, across every
   // tab, and each open stream holds one for as long as the page lives; a few
   // background tabs used to take all six, so a new page's requests queued and it
   // froze. A framed page reads its top window's visibility, so the same rule
   // covers a data app inside another page. The route's `hello` carries the
   // package's change count as its event id, so a reopened stream whose count
   // moved reloads the page: a change was saved while it had no stream. Which
   // files changed is not known then, so any change reloads it.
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
      var es = null;
      var pending = false;
      // The change count the last event carried; null until one has, and
      // for a server that predates it.
      var seenCount = null;
      function reload() {
         if (pending) return;
         pending = true;
         // Tiny debounce to coalesce a flurry of saves
         setTimeout(reloadWithNonce, 100);
      }
      function open() {
         if (es) return;
         try {
            es = new EventSource(url, { withCredentials: true });
            es.addEventListener("hello", function (e) {
               var count = e && e.lastEventId;
               if (!count) return;
               if (seenCount !== null && count !== seenCount) reload();
               seenCount = count;
            });
            es.addEventListener("changed", function (e) {
               if (e && e.lastEventId) seenCount = e.lastEventId;
               if (pending) return;
               if (!changeConcernsPage(e && e.data)) return;
               reload();
            });
            es.onerror = function () {
               // Browser will auto-reconnect; nothing to do.
            };
         } catch (_e) {
            // SSE may be blocked (e.g. corp proxy) — non-fatal.
            es = null;
         }
      }
      function close() {
         if (!es) return;
         try {
            es.close();
         } catch (_e) {
            // Already closed.
         }
         es = null;
      }
      function sync() {
         if (document.visibilityState === "hidden") close();
         else open();
      }
      if (document.addEventListener) {
         document.addEventListener("visibilitychange", sync);
      }
      if (window.addEventListener) {
         window.addEventListener("pagehide", close);
         // A page restored from the back-forward cache gets pageshow, not visibilitychange.
         window.addEventListener("pageshow", sync);
      }
      sync();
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
