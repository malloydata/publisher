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
//   - Publisher.embed(selector, { src, height?, token? })
//   - Publisher.context  ({ environment, package } inferred from URL)
//   - Publisher.setToken(token)  (override Bearer token; default uses cookies)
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
   var ctx = pathMatch
      ? {
           environment: safeDecode(pathMatch[1]),
           package: safeDecode(pathMatch[2]),
        }
      : {};

   var apiBase = location.origin + "/api/v0";
   var bearerToken = null;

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
   // The settled answer: the version to pin, or undefined for `latest`. Only
   // a definite answer is kept; a lookup that failed is asked again by the
   // next read, so one transient error never sends the page to `latest`.
   var pagePin = null;
   // The lookup in flight, shared by the reads that wait on it.
   var pageLookup = null;
   // A lookup that answered neither way (a 5xx, a 429, a network error) is
   // asked again this many times, after these waits, before the read fails.
   var PIN_RETRY_DELAYS_MS = [250, 1000];
   function sleep(ms) {
      return new Promise(function (resolve) {
         setTimeout(resolve, ms);
      });
   }
   // One read of the package at the page's version: `{ pin }` when it
   // answers, `{ failure }` when it could not tell.
   function lookUpPageVersion() {
      return fetch(
         apiBase +
            "/environments/" +
            encodeURIComponent(ctx.environment) +
            "/packages/" +
            encodeURIComponent(ctx.package) +
            "?versionId=" +
            encodeURIComponent(pageVersion),
         { credentials: "include", headers: authHeaders() },
      ).then(
         function (res) {
            // Not a version of this package (a proxy's own `versionId`): the
            // page was served from `latest`, so it queries `latest`.
            if (res.status === 400 || res.status === 404) {
               return { pin: undefined };
            }
            // Asking again cannot change another refusal of the read (a
            // 401 or 403 from a gateway): queries go to `latest`, as they
            // always have, but not silently.
            if (
               res.status >= 400 &&
               res.status < 500 &&
               res.status !== 408 &&
               res.status !== 429
            ) {
               if (typeof console !== "undefined" && console.warn) {
                  console.warn(
                     "Publisher: the read of this page's version " +
                        pageVersion +
                        " was refused (HTTP " +
                        res.status +
                        "); its queries go to the package's latest version.",
                  );
               }
               return { pin: undefined };
            }
            // A 5xx, a 408 or a 429 may answer next time.
            if (!res.ok) {
               return { failure: "HTTP " + res.status, status: res.status };
            }
            return res.json().then(
               function (pkg) {
                  return {
                     pin:
                        pkg && pkg.versionId === pageVersion
                           ? pageVersion
                           : undefined,
                  };
               },
               function () {
                  return { failure: "a response that is not JSON" };
               },
            );
         },
         function (e) {
            return { failure: (e && e.message) || "a network error" };
         },
      );
   }
   async function lookUpWithRetries() {
      var outcome = await lookUpPageVersion();
      for (var i = 0; outcome.failure && i < PIN_RETRY_DELAYS_MS.length; i++) {
         await sleep(PIN_RETRY_DELAYS_MS[i]);
         outcome = await lookUpPageVersion();
      }
      return outcome;
   }
   function pinnedVersion() {
      if (!pageVersion || !ctx.environment || !ctx.package) {
         return Promise.resolve(undefined);
      }
      if (pagePin) return pagePin;
      if (!pageLookup) {
         pageLookup = lookUpWithRetries().then(function (outcome) {
            pageLookup = null;
            if (!outcome.failure) {
               pagePin = Promise.resolve(outcome.pin);
               return outcome.pin;
            }
            // Fail the read rather than answer it from another version.
            var err = new Error(
               "Publisher: could not confirm this page's version " +
                  pageVersion +
                  " (" +
                  outcome.failure +
                  "), so the read was not sent to latest; try again.",
            );
            if (outcome.status) err.status = outcome.status;
            throw err;
         });
      }
      return pageLookup;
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
      var body = { compactJson: compactJson };
      if (malloyQuery) body.query = malloyQuery;
      if (opts.sourceName) body.sourceName = opts.sourceName;
      if (opts.queryName) body.queryName = opts.queryName;
      if (opts.filterParams) body.filterParams = opts.filterParams;
      if (opts.bypassFilters) body.bypassFilters = true;
      if (opts.givens) body.givens = opts.givens;
      // The page's own version applies only to its own package; a query aimed
      // elsewhere gets that package's latest unless it names one.
      var versionId =
         opts.versionId ||
         (target.env === ctx.environment && target.pkg === ctx.package
            ? await pinnedVersion()
            : undefined);
      if (versionId) body.versionId = versionId;

      var headers = Object.assign(
         { "content-type": "application/json" },
         authHeaders(),
      );
      var res = await fetch(url, {
         method: "POST",
         credentials: "include",
         headers: headers,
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
      return JSON.parse(json.result);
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
      var res = await fetch(url, {
         credentials: "include",
         headers: authHeaders(),
      });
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
   function embed(selector, options) {
      options = options || {};
      var host =
         typeof selector === "string"
            ? document.querySelector(selector)
            : selector;
      if (!host) {
         throw new Error("Publisher.embed: selector did not match an element");
      }
      if (!options.src) {
         throw new Error("Publisher.embed: opts.src is required");
      }
      var iframe = document.createElement("iframe");
      iframe.src = options.token
         ? options.src +
           (options.src.indexOf("?") === -1 ? "?" : "&") +
           "embed_token=" +
           encodeURIComponent(options.token)
         : options.src;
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

      // Resize listener
      function onMessage(e) {
         if (!e.data || e.data.type !== "publisher:resize") return;
         if (e.source !== iframe.contentWindow) return;
         if (typeof e.data.height === "number") {
            iframe.style.height = Math.max(0, e.data.height) + "px";
         }
      }
      window.addEventListener("message", onMessage);
      // Best-effort cleanup if the host removes the iframe
      var observer = new MutationObserver(function () {
         if (!host.contains(iframe)) {
            window.removeEventListener("message", onMessage);
            observer.disconnect();
         }
      });
      observer.observe(host, { childList: true, subtree: false });

      host.appendChild(iframe);
      return {
         iframe: iframe,
         destroy: function () {
            window.removeEventListener("message", onMessage);
            observer.disconnect();
            if (iframe.parentNode) iframe.parentNode.removeChild(iframe);
         },
      };
   }

   // --- When this runtime is itself inside an iframe ---------------------
   // Post size updates upstream + listen for live-reload SSE events.
   function setUpEmbeddedSelfBehaviors() {
      var inIframe = (function () {
         try {
            return window.self !== window.top;
         } catch (_e) {
            return true; // cross-origin parent — assume embedded
         }
      })();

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
               window.parent.postMessage(
                  { type: "publisher:resize", height: h },
                  "*",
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
         setTimeout(function () {
            location.reload();
         }, 100);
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
   };

   // Auto-init the in-iframe behaviors and live-reload subscription.
   // Both are no-ops if not applicable.
   setUpEmbeddedSelfBehaviors();
   setUpColorScheme();
   setUpLiveReload();
})();
