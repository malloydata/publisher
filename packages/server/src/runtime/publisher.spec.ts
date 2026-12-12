// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   jest,
   spyOn,
} from "bun:test";
import fs from "fs";
import path from "path";
import {
   describeBusFixture,
   envelope,
   fakeFrame,
   FakeMessageChannel,
   frameLink,
   type Json,
   plain,
   settleTasks,
} from "../../../sdk/src/utils/__test__/dataAppBusHarness";
import {
   APP_ORIGIN,
   boot,
   bootHost,
   type Boot,
   closeWindows,
   CONTEXT,
   flush,
   HOST,
   fetchResponse,
   type Hello,
   type MountHost,
   NONCE,
   PAGE,
   pageIn,
   rowsResult,
   sdk,
   vanilla,
} from "../test_helpers/data_app_bus_wiring";
import { testFileURL } from "../test_helpers/test_file_url";

/**
 * publisher.js is hand-written browser JS, so it is evaluated in a happy-dom
 * window. happy-dom's own postMessage throws on a mismatched targetOrigin and
 * stamps origin/source itself, and its MessagePort is a stub that ignores a
 * transfer list, so none of those are used: the window's `parent` is a spy,
 * inbound window messages are hand-built MessageEvents (with `ports` where a
 * hello carries one), and ports are FakePorts that behave as a browser's do (a
 * message queues until `onmessage` is set, a closed port drops silently,
 * transferring detaches the sender's port). The one thing a happy-dom run cannot
 * show is a browser dropping a message whose targetOrigin does not match.
 */

const WILD = "https://t1.apps.example.com:8443";
const QUERY_URL = `${PAGE}/api/v0/environments/env1/packages/pkg1/models/m.malloy/query`;
// A page that makes queries but is not framed by a host: no bus, so nothing to wait for.
const bootPlain = (opts: Parameters<typeof boot>[0] = {}) =>
   boot({ iframe: false, ...opts });

async function boundPage(opts: Parameters<typeof boot>[0] = {}) {
   const page = boot(opts);
   const h = page.hello();
   await page.bind(h);
   page.posted.length = 0;
   return Object.assign(page, { h });
}

afterEach(closeWindows);

describe("page context", () => {
   it("takes version and apiBase from the injected context, and names from the URL", async () => {
      const page = bootPlain({
         url: `${PAGE}/environments/urlenv/packages/urlpkg/index.html`,
         context: { ...CONTEXT, apiBase: "/gateway/api/v0/" },
         fetchReplies: [rowsResult(1)],
      });
      expect(plain(page.Publisher.context)).toEqual({
         environment: "urlenv",
         package: "urlpkg",
      });
      await page.Publisher.query("m.malloy", "run: x");
      expect(page.fetched).toHaveLength(1); // no pinnedVersion probe
      expect(page.fetched[0].url).toBe(
         `${PAGE}/gateway/api/v0/environments/urlenv/packages/urlpkg/models/m.malloy/query`,
      );
      expect(JSON.parse(page.fetched[0].init.body).versionId).toBe("1.0.3");
   });

   it("lets the URL's names win on every path shape the runtime knows", () => {
      for (const path of [
         "/environments/urlenv/packages/urlpkg/index.html",
         "/environments/urlenv/packages/urlpkg/versions/1.0.3/public/index.html",
         "/apps/urlenv/urlpkg/index.html",
      ]) {
         const page = boot({ url: `${PAGE}${path}` });
         expect(plain(page.Publisher.context)).toEqual({
            environment: "urlenv",
            package: "urlpkg",
         });
      }
   });

   it("uses the context's names only when the URL matches no known shape", async () => {
      const page = bootPlain({ url: `${PAGE}/index.html` });
      expect(plain(page.Publisher.context)).toEqual({
         environment: "env1",
         package: "pkg1",
      });
      await page.Publisher.query("m.malloy", "run: x");
      expect(page.fetched[0].url).toBe(QUERY_URL);
   });

   it("pins the version named in a versioned path when no context was injected", async () => {
      const page = bootPlain({
         context: null,
         url: `${PAGE}/environments/env1/packages/pkg1/versions/1.0.3/public/index.html`,
         fetchReplies: [rowsResult(1)],
      });
      await page.Publisher.query("m.malloy", "run: x");
      expect(page.fetched).toHaveLength(1); // no ?versionId= probe
      expect(JSON.parse(page.fetched[0].init.body).versionId).toBe("1.0.3");
      // another package is not pinned to this page's version
      await page.Publisher.query("m.malloy", "run: x", { package: "other" });
      expect(JSON.parse(page.fetched[1].init.body).versionId).toBeUndefined();
   });

   it("takes neither latest nor live in a versioned path for a version", async () => {
      for (const reserved of ["latest", "live"]) {
         const page = bootPlain({
            eventSource: true,
            context: null,
            url: `${PAGE}/environments/env1/packages/pkg1/versions/${reserved}/public/index.html`,
         });
         await page.Publisher.query("m.malloy", "run: x");
         expect(
            JSON.parse(page.fetched[0].init.body).versionId,
         ).toBeUndefined();
         expect(page.win.EventSource.created).toHaveLength(1);
      }
      const named = bootPlain({
         context: null,
         url: `${PAGE}/environments/env1/packages/pkg1/versions/latest-1/public/index.html`,
      });
      await named.Publisher.query("m.malloy", "run: x");
      expect(JSON.parse(named.fetched[0].init.body).versionId).toBe("latest-1");
   });

   it("prefers the context's version over the path's", async () => {
      const page = bootPlain({
         context: { ...CONTEXT, versionId: "1.0.9" },
         url: `${PAGE}/environments/env1/packages/pkg1/versions/1.0.3/public/index.html`,
      });
      await page.Publisher.query("m.malloy", "run: x");
      expect(JSON.parse(page.fetched[0].init.body).versionId).toBe("1.0.9");
   });

   it("never takes an apiBase that is not a same-origin path", async () => {
      const page = bootPlain({
         context: { ...CONTEXT, apiBase: "https://evil.example.com/api" },
      });
      await page.Publisher.query("m.malloy", "run: x");
      expect(page.fetched[0].url).toBe(QUERY_URL);
   });

   it("falls back to the URL and the ?versionId= probe when there is no context", async () => {
      const page = bootPlain({
         url: `${PAGE}/environments/demo%20env/packages/my%20pkg/index.html?versionId=2.0.0`,
         context: null,
         fetchReplies: [{ body: { versionId: "2.0.0" } }, rowsResult(1)],
      });
      expect(plain(page.Publisher.context)).toEqual({
         environment: "demo env",
         package: "my pkg",
      });
      await page.Publisher.query("m.malloy", "run: x");
      expect(page.fetched).toHaveLength(2);
      expect(page.fetched[0].url).toBe(
         `${PAGE}/api/v0/environments/demo%20env/packages/my%20pkg?versionId=2.0.0`,
      );
      expect(JSON.parse(page.fetched[1].init.body).versionId).toBe("2.0.0");
   });

   it("remembers a successful ?versionId= check, and asks again after a failed one", async () => {
      const url = `${PAGE}/environments/env1/packages/pkg1/index.html?versionId=2.0.0`;
      const ok = bootPlain({
         url,
         context: null,
         fetchReplies: [{ body: { versionId: "2.0.0" } }],
      });
      await ok.Publisher.query("m.malloy", "run: x");
      await ok.Publisher.query("m.malloy", "run: x");
      expect(
         ok.fetched.filter((f) => f.url.includes("?versionId=")),
      ).toHaveLength(1);
      expect(JSON.parse(ok.fetched[2].init.body).versionId).toBe("2.0.0");

      const failing = bootPlain({
         url,
         context: null,
         fetchReplies: [
            { status: 500, body: { message: "down" } },
            rowsResult(1),
            { body: { versionId: "2.0.0" } },
            rowsResult(1),
         ],
      });
      await failing.Publisher.query("m.malloy", "run: x");
      expect(
         JSON.parse(failing.fetched[1].init.body).versionId,
      ).toBeUndefined();
      await failing.Publisher.query("m.malloy", "run: x");
      expect(
         failing.fetched.filter((f) => f.url.includes("?versionId=")),
      ).toHaveLength(2);
      expect(JSON.parse(failing.fetched[3].init.body).versionId).toBe("2.0.0");
   });

   it("asks about the ?versionId= once when the answer is that the package cannot serve it (400, 404, 410), however many calls follow", async () => {
      const url = `${PAGE}/environments/env1/packages/pkg1/index.html?versionId=2.0.0`;
      for (const status of [400, 404, 410]) {
         const page = bootPlain({
            url,
            context: null,
            fetchReplies: [{ status, body: { message: "no" } }],
         });
         await page.Publisher.query("m.malloy", "run: x");
         await page.Publisher.queryFull("m.malloy", "run: x");
         await page.Publisher.model("m.malloy");
         await page.Publisher.packageResource("build-plan");
         const probes = page.fetched.filter((f) =>
            f.url.includes("/packages/pkg1?versionId="),
         );
         expect([status, probes.length]).toEqual([status, 1]);
         expect(
            JSON.parse(page.fetched[1].init.body).versionId,
         ).toBeUndefined();
      }
   });

   it("asks again after any other answer (a 401 or 403 that a token can change, a 408, a 429, a 5xx), and pins once one succeeds", async () => {
      const url = `${PAGE}/environments/env1/packages/pkg1/index.html?versionId=2.0.0`;
      for (const status of [401, 403, 408, 409, 429, 500, 503]) {
         const page = bootPlain({
            url,
            context: null,
            fetchReplies: [
               { status, body: { message: "no" } },
               rowsResult(1),
               { body: { versionId: "2.0.0" } },
               rowsResult(1),
            ],
         });
         await page.Publisher.query("m.malloy", "run: x");
         await page.Publisher.query("m.malloy", "run: x");
         const probes = page.fetched.filter((f) =>
            f.url.includes("/packages/pkg1?versionId="),
         );
         expect([status, probes.length]).toEqual([status, 2]);
         expect(JSON.parse(page.fetched[3].init.body).versionId).toBe("2.0.0");
      }
   });

   it("sends the ?versionId= probe through the 401 path, so a bound page's expired token is renewed for it", async () => {
      const page = boot({
         url: `${PAGE}/environments/env1/packages/pkg1/index.html?versionId=2.0.0#publisher-nonce=${NONCE}`,
         context: { ...CONTEXT, versionId: null },
      });
      await page.bind(page.hello(), { token: "tok-b" });
      page.replies.push(
         { status: 401, body: { message: "expired" } },
         { body: { versionId: "2.0.0" } },
         rowsResult(1),
      );
      const pending = page.Publisher.query("m.malloy", "run: x");
      await flush();
      expect(page.fetched[0].init.headers.Authorization).toBe("Bearer tok-b");
      const ask = page.postedOfType("auth.token.request")[0];
      expect(ask).toBeDefined();
      await page.toPage(
         envelope("auth.token.request", {
            id: ask.msg.id,
            reply: true,
            payload: { token: "tok-r" },
         }),
      );
      await pending;
      expect(page.fetched.map((f) => f.url.includes("?versionId="))).toEqual([
         true,
         true,
         false,
      ]);
      expect(page.fetched[1].init.headers.Authorization).toBe("Bearer tok-r");
      expect(JSON.parse(page.fetched[2].init.body).versionId).toBe("2.0.0");
   });

   it("falls back when the context is malformed or lacks names", () => {
      for (const context of [
         "{not json",
         "[]",
         JSON.stringify({ v: 1, apiBase: "/api/v0" }),
      ]) {
         const page = boot({ context });
         expect(plain(page.Publisher.context)).toEqual({
            environment: "env1",
            package: "pkg1",
         });
      }
   });

   it("aims a query at another package without the page's version", async () => {
      const page = bootPlain();
      await page.Publisher.query("m.malloy", "run: x", { package: "other" });
      expect(JSON.parse(page.fetched[0].init.body).versionId).toBeUndefined();
   });

   it("does not live-reload a versioned page, but does an unversioned one", () => {
      const versioned = boot({ eventSource: true });
      expect(versioned.win.EventSource.created).toEqual([]);

      const unversioned = boot({
         eventSource: true,
         context: { ...CONTEXT, versionId: null },
      });
      expect(unversioned.win.EventSource.created).toHaveLength(1);

      const noContext = boot({ eventSource: true, context: null });
      expect(noContext.win.EventSource.created).toHaveLength(1);

      const versionedPath = boot({
         eventSource: true,
         context: null,
         url: `${PAGE}/environments/env1/packages/pkg1/versions/1.0.3/public/index.html`,
      });
      expect(versionedPath.win.EventSource.created).toEqual([]);
      expect(plain(versionedPath.Publisher.context)).toEqual({
         environment: "env1",
         package: "pkg1",
      });
   });
});

describe("host origin patterns", () => {
   const cases: [string[], string, boolean][] = [
      [["'self'"], PAGE, true],
      [["'self'"], "https://other.example.com", false],
      [[HOST], HOST, true],
      [[HOST], "https://host.example.com:444", false],
      [[HOST], "http://host.example.com", false],
      [
         ["https://*.apps.example.com:8443"],
         "https://a.apps.example.com:8443",
         true,
      ],
      [
         ["https://*.apps.example.com:8443"],
         "https://a.b.apps.example.com:8443",
         true,
      ],
      [
         ["https://*.apps.example.com:8443"],
         "https://apps.example.com:8443",
         false,
      ],
      [
         ["https://*.apps.example.com:8443"],
         "https://evilapps.example.com:8443",
         false,
      ],
      [
         ["https://*.apps.example.com:8443"],
         "https://a.apps.example.com",
         false,
      ],
      [
         ["https://*.apps.example.com:8443"],
         "http://a.apps.example.com:8443",
         false,
      ],
      [
         ["https://*.apps.example.com:8443"],
         "https://a.apps.example.com.evil.com:8443",
         false,
      ],
      [["https://*.apps.example.com"], "https://a.apps.example.com", true],
      [
         ["https://*.apps.example.com"],
         "https://a.apps.example.com:8443",
         false,
      ],
      [["https://*.apps.example.com"], "null", false],
      [["'self'", HOST], "null", false],
   ];
   for (const [patterns, origin, accepted] of cases) {
      it(`${accepted ? "accepts" : "rejects"} ${origin} against ${patterns.join(" ")}`, () => {
         const page = boot({ context: { ...CONTEXT, hostOrigins: patterns } });
         page.hello({ origin });
         // an accepted hello is answered with the proof, on the hello's own port
         expect(page.posted).toHaveLength(accepted ? 1 : 0);
         if (accepted) expect(page.posted[0].msg.type).toBe("hello");
      });
   }

   it("never lets 'self' match a null origin, so a file:// page neither offers nor accepts", () => {
      const page = boot({
         url: `${testFileURL("srv", "index.html")}#publisher-nonce=${NONCE}`,
         context: { ...CONTEXT, hostOrigins: ["'self'"] },
      });
      expect(page.win.location.origin).toBe("null");
      expect(page.offers).toEqual([]);
      page.hello({ origin: "null" });
      expect(page.posted).toEqual([]);
   });
});

describe("handshake", () => {
   it("offers itself, with no payload and no nonce, to each exact origin when the parent is unknown, never to a wildcard or *", () => {
      const page = boot();
      expect(page.offers.map((o) => o.targetOrigin)).toEqual([PAGE, HOST]);
      for (const o of page.offers) {
         expect(o.msg).toEqual({ protocol: "publisher", v: 1, type: "offer" });
      }
      expect(page.posted).toEqual([]);
   });

   it("offers only to the parent when its origin is known and allowed (Firefox logs an error for each mismatched target)", () => {
      for (const opts of [
         { ancestorOrigins: [HOST] },
         { referrer: `${HOST}/embedding/page?x=1` },
      ]) {
         expect(boot(opts).offers.map((o) => o.targetOrigin)).toEqual([HOST]);
      }
      expect(
         boot({ ancestorOrigins: [PAGE] }).offers.map((o) => o.targetOrigin),
      ).toEqual([PAGE]);
   });

   it("offers nothing when only wildcards are allowed and the parent is unknown, outside an iframe, with no origins, with no nonce, or with no context", () => {
      expect(
         boot({
            context: {
               ...CONTEXT,
               hostOrigins: ["https://*.apps.example.com"],
            },
         }).offers,
      ).toEqual([]);
      // window.parent records here, so an empty `offers` means the page chose not to post, not that nothing could hear it
      const top = boot({ iframe: false, spyParentOnly: true });
      expect(top.parent).toBeDefined();
      expect(top.win.parent).toBe(top.parent);
      expect(top.win.top).not.toBe(top.parent);
      expect(top.offers).toEqual([]);
      top.hello(); // no listener: the bus is off
      expect(top.posted).toEqual([]);
      expect(boot({ context: { ...CONTEXT, hostOrigins: [] } }).offers).toEqual(
         [],
      );
      expect(
         boot({ url: `${PAGE}/environments/env1/packages/pkg1/index.html` })
            .offers,
      ).toEqual([]);
      expect(boot({ context: null }).offers).toEqual([]);
   });

   describe("a wildcard host", () => {
      const wild = {
         ...CONTEXT,
         hostOrigins: ["https://*.apps.example.com:8443"],
      };

      it("is offered to at the parent's origin from ancestorOrigins, and binds", async () => {
         const page = boot({ context: wild, ancestorOrigins: [WILD] });
         expect(page.offers.map((o) => o.targetOrigin)).toEqual([WILD]);
         const h = page.hello({ origin: WILD });
         expect(page.proofOf(h)).toBeDefined();
         await page.bind(h, {});
         await page.Publisher.query("m.malloy", "run: x");
         expect(page.fetched).toHaveLength(1);
      });

      it("is offered to at the referrer's origin when ancestorOrigins is not there (Firefox)", () => {
         const page = boot({
            context: wild,
            referrer: `${WILD}/some/page?x=1`,
         });
         expect(page.offers.map((o) => o.targetOrigin)).toEqual([WILD]);
      });

      it("is not offered to when the parent matches no pattern, and a query does not wait for it", async () => {
         for (const opts of [
            { ancestorOrigins: ["https://evil.example.com"] },
            { referrer: "https://evil.example.com/page" },
         ]) {
            const page = boot({ context: wild, ...opts });
            expect(page.offers).toEqual([]);
            await page.Publisher.query("m.malloy", "run: x");
            expect(page.fetched).toHaveLength(1);
         }
      });

      it("takes an ancestorOrigins of null (Chrome under referrerpolicy=no-referrer) for unknown: the referrer is used, and with none a query waits for the bind", async () => {
         const viaReferrer = boot({
            context: wild,
            ancestorOrigins: ["null"],
            referrer: `${WILD}/some/page`,
         });
         expect(viaReferrer.offers.map((o) => o.targetOrigin)).toEqual([WILD]);

         const exact = boot({ ancestorOrigins: ["null"] });
         expect(exact.offers.map((o) => o.targetOrigin)).toEqual([PAGE, HOST]);

         const page = boot({ context: wild, ancestorOrigins: ["null"] });
         expect(page.offers).toEqual([]);
         let done = false;
         const query = page.Publisher.query("m.malloy", "run: x").then(() => {
            done = true;
         });
         await flush();
         expect(done).toBe(false);
         await page.clock.advance(5000);
         await query;
         expect(page.fetched).toHaveLength(1);
      });

      it("is not offered to when no pattern names it and the parent is unknown", () => {
         expect(boot({ context: wild, referrer: "" }).offers).toEqual([]);
         expect(boot({ context: wild, referrer: "not a url" }).offers).toEqual(
            [],
         );
      });

      it("offers to an exact origin and the parent once each, even when they coincide", () => {
         const page = boot({
            context: {
               ...CONTEXT,
               hostOrigins: [HOST, "https://*.apps.example.com:8443"],
            },
            ancestorOrigins: [HOST],
         });
         expect(page.offers.map((o) => o.targetOrigin)).toEqual([HOST]);
      });
   });

   it("takes a hello from window.parent at an allowed origin and proves itself on the port it carries", () => {
      const page = boot();
      const h = page.hello();
      expect(page.posted).toHaveLength(1);
      expect(page.posted[0].port).toBe(1);
      expect(page.posted[0].msg).toEqual({
         protocol: "publisher",
         v: 1,
         type: "hello",
         id: "p1",
         payload: { nonce: NONCE, handles: [], n: 1 },
      });
      expect(page.proofOf(h).payload.nonce).toBe(NONCE);
   });

   it("proves with a new request id to each host, naming the newest hello it has seen from it", () => {
      const page = boot();
      page.hello();
      page.hello({ hostId: "h2", seq: 7 });
      const [a, b] = page.posted.map((p) => p.msg);
      expect(a.id).not.toBe(b.id);
      expect([a.payload.n, b.payload.n]).toEqual([1, 7]);
      expect(page.posted.map((p) => p.port)).toEqual([1, 2]);
   });

   it("keeps the page's givens out of the proof", () => {
      const page = boot();
      page.Publisher.setGivens({ region: "EMEA" });
      page.hello();
      expect(Object.keys(page.posted[0].msg.payload).sort()).toEqual([
         "handles",
         "n",
         "nonce",
      ]);
   });

   describe("the proof waits for the page to register its handlers", () => {
      it("holds the proof until DOMContentLoaded, so a handler a deferred script adds still rides it", () => {
         const page = boot({ loading: true });
         page.hello();
         expect(page.posted).toEqual([]);
         // what a module or deferred script does, after the hello has arrived
         page.Publisher.onGivensChange(() => {});
         page.Publisher.on("app.ping", () => {});
         page.win.document.dispatchEvent(
            new page.win.Event("DOMContentLoaded"),
         );
         expect(page.posted).toHaveLength(1);
         expect(page.posted[0].msg.payload.handles).toEqual([
            "app.ping",
            "givens.set",
         ]);
      });

      it("sends no handles.changed for handlers added before the proof, and one after it once the host has answered", async () => {
         const page = boot({ loading: true });
         const h = page.hello();
         page.Publisher.on("app.a", () => {});
         await flush();
         expect(page.posted).toEqual([]);
         page.win.document.dispatchEvent(
            new page.win.Event("DOMContentLoaded"),
         );
         await page.bind(h, {});
         page.posted.length = 0;
         page.Publisher.on("app.b", () => {});
         await flush();
         expect(page.postedOfType("handles.changed")).toHaveLength(1);
      });

      it("sends the proof at once when the hello arrives after DOMContentLoaded", () => {
         const page = boot();
         page.hello();
         expect(page.posted).toHaveLength(1);
      });

      it("sends it at the first query, whichever comes first, and the query waits for the bind", async () => {
         const page = boot({ loading: true });
         const h = page.hello();
         expect(page.posted).toEqual([]);
         let done = false;
         const query = page.Publisher.query("m.malloy", "run: x").then(
            (r: Json) => {
               done = true;
               return r;
            },
         );
         await flush();
         expect(page.posted).toHaveLength(1);
         expect(done).toBe(false);
         expect(page.fetched).toEqual([]);
         await page.bind(h, {});
         await query;
         expect(page.fetched).toHaveLength(1);
         // a DOMContentLoaded after that has nothing left to send
         page.posted.length = 0;
         page.win.document.dispatchEvent(
            new page.win.Event("DOMContentLoaded"),
         );
         expect(page.postedOfType("hello")).toEqual([]);
      });

      it("proves a hello that arrives after the first query at once", async () => {
         const page = boot({ loading: true });
         const query = page.Publisher.query("m.malloy", "run: x");
         await flush();
         const h = page.hello();
         expect(page.posted).toHaveLength(1);
         await page.bind(h, { token: "tok" });
         await query;
         expect(page.fetched[0].init.headers.Authorization).toBe("Bearer tok");
      });
   });

   describe("an event sent before the host has answered", () => {
      const types = (page: Boot) => page.posted.map((p) => p.msg.type);
      const appEvents = (page: Boot) =>
         page.posted
            .filter((p) => p.msg.type.startsWith("app."))
            .map((p) => [p.port, p.msg.type]);

      it("is held, in order, and posted at the bind, ahead of what the bind applies", async () => {
         const page = boot();
         const seen: Json[] = [];
         page.Publisher.onGivensChange((g: Json) => seen.push(plain(g)));
         expect(page.Publisher.emit("app.loaded", { n: 1 })).toBe(true);
         page.Publisher.setGivens({ a: 1 });
         expect(page.Publisher.emit("app.ready", { n: 2 })).toBe(true);
         expect(page.posted).toEqual([]);
         const h = page.hello();
         expect(types(page)).toEqual(["hello"]); // the proof alone: the events wait for the bind
         expect(page.Publisher.emit("app.after-proof", 3)).toBe(true);
         expect(types(page)).toEqual(["hello"]);
         await page.bind(h, { givens: { a: 2 } });
         expect(page.posted.map((p) => [p.port, p.msg.type])).toEqual([
            [1, "hello"],
            [1, "app.loaded"],
            [1, "app.ready"],
            [1, "app.after-proof"],
         ]);
         expect(page.posted[1].msg.payload).toEqual({ n: 1 });
         // the host sent the store the bind's givens made, so it is not told it back
         expect(seen).toEqual([{ a: 1 }, { a: 2 }]);
      });

      it("is followed at the bind by the handles that changed since the proof", async () => {
         const page = boot();
         const h = page.hello();
         page.Publisher.on("app.a", () => {});
         await flush();
         expect(types(page)).toEqual(["hello"]);
         await page.bind(h, {});
         expect(
            page.postedOfType("handles.changed").map((p) => [p.port, p.msg]),
         ).toEqual([
            [1, expect.objectContaining({ payload: { handles: ["app.a"] } })],
         ]);
      });

      it("returns false for a payload that cannot be cloned, and holds nothing", async () => {
         const page = boot();
         expect(page.Publisher.emit("app.bad", () => {})).toBe(false);
         expect(page.Publisher.emit("app.ok", 1)).toBe(true);
         await page.bind(page.hello(), {});
         expect(appEvents(page)).toEqual([[1, "app.ok"]]);
      });

      it("is held as given where the browser has no structuredClone, and a payload that cannot be cloned fails at the post", async () => {
         const page = boot({ noStructuredClone: true });
         expect(page.Publisher.emit("app.bad", () => {})).toBe(true);
         expect(page.Publisher.emit("app.ok", 1)).toBe(true);
         await page.bind(page.hello(), {});
         expect(appEvents(page)).toEqual([[1, "app.ok"]]);
      });

      it("takes its payload as it was when emit was called", async () => {
         const page = boot();
         const payload = { n: 1 };
         page.Publisher.emit("app.snap", payload);
         payload.n = 2;
         await page.bind(page.hello(), {});
         expect(page.postedOfType("app.snap")[0].msg.payload).toEqual({ n: 1 });
      });

      it("is refused, not held, where no bind is expected", async () => {
         const noHost = boot({ ancestorOrigins: ["https://evil.example.com"] });
         const noBus = boot({ iframe: false });
         const noNonce = boot({
            url: `${PAGE}/environments/env1/packages/pkg1/index.html`,
         });
         for (const page of [noHost, noBus, noNonce]) {
            expect(page.Publisher.emit("app.x", 1)).toBe(false);
         }
         await noHost.bind(noHost.hello(), {});
         expect(appEvents(noHost)).toEqual([]);
      });
   });

   it("gives handlers the hello's origin as meta.origin, and aims the legacy resize at it", async () => {
      const page = boot({
         context: {
            ...CONTEXT,
            hostOrigins: ["https://*.apps.example.com:8443"],
         },
      });
      const origin = "https://t2.apps.example.com:8443";
      const h = page.hello({ origin });
      const metas: Json[] = [];
      page.Publisher.on("app.ping", (_p: Json, meta: Json) => {
         metas.push(plain(meta));
      });
      await page.toPage(envelope("app.ping", { id: "r1" }), h);
      expect(metas).toEqual([{ type: "app.ping", origin, id: "r1" }]);
      const div = page.win.document.createElement("div");
      div.getBoundingClientRect = () => ({ bottom: 120 });
      page.win.document.body.appendChild(div);
      page.win.dispatchEvent(new page.win.Event("load"));
      expect(page.resizes.at(-1)!.targetOrigin).toBe(origin);
   });

   it("ignores a hello from another source or origin, with no port, or that is not a hello event", () => {
      for (const opts of [
         { source: { postMessage() {} } },
         { origin: "https://evil.example.com" },
         { ports: [] },
         { data: envelope("hello", { reply: true }) },
         { data: envelope("ready") },
         { data: envelope("hello") }, // no { host, n }
         { data: "hello" },
         { data: null },
         { data: { ...envelope("hello"), v: 2 } },
         { data: { ...envelope("hello"), protocol: "other" } },
      ]) {
         const page = boot();
         page.hello(opts);
         expect(page.posted).toEqual([]);
         // held for a host that may still answer, and posted nowhere
         expect(page.Publisher.emit("app.x")).toBe(true);
         expect(page.posted).toEqual([]);
         // nothing was bound: the legacy resize still goes to *
         const div = page.win.document.createElement("div");
         div.getBoundingClientRect = () => ({ bottom: 120 });
         page.win.document.body.appendChild(div);
         page.win.dispatchEvent(new page.win.Event("load"));
         expect(page.resizes.at(-1)!.targetOrigin).toBe("*");
      }
   });

   it("proves on the first of several ports a hello carries", () => {
      const page = boot();
      const first = new FakeMessageChannel();
      const second = new FakeMessageChannel();
      const sent: string[] = [];
      first.port2.onSent = () => sent.push("first");
      second.port2.onSent = () => sent.push("second");
      page.send(
         envelope("hello", { payload: { host: "h1", n: 1 } }),
         HOST,
         page.parent,
         [first.port2, second.port2],
      );
      expect(sent).toEqual(["first"]);
   });

   it("ignores a hello when the page has no nonce", () => {
      const page = boot({
         url: `${PAGE}/environments/env1/packages/pkg1/index.html`,
      });
      page.hello();
      expect(page.posted).toEqual([]);
      expect(page.Publisher.emit("app.x")).toBe(false);
   });

   it("ignores a bare hello from a wrong origin even once bound, and any other origin cannot take over", async () => {
      const page = await boundPage();
      page.hello({ origin: "https://evil.example.com" });
      expect(page.posted).toEqual([]);
      page.Publisher.emit("app.x", 1);
      expect(page.posted.map((p) => p.port)).toEqual([1]);
   });

   describe("the nonce in the URL", () => {
      const at = (hash: string) =>
         `${PAGE}/environments/env1/packages/pkg1/index.html${hash}`;

      for (const [before, after] of [
         ["#publisher-nonce=abc", ""],
         ["#/route&publisher-nonce=abc", "#/route"],
         ["#/route?tab=2&publisher-nonce=abc", "#/route?tab=2"],
         ["#sec&publisher-nonce=abc", "#sec"],
         ["#publisher-nonce=abc&sec", "#sec"],
         ["#a=1&publisher-nonce=abc&b=2", "#a=1&b=2"],
      ]) {
         it(`removes it from ${before}, keeping the rest exactly, and still proves it`, () => {
            const page = boot({ url: at(before) });
            expect(page.win.location.hash).toBe(after);
            expect(page.win.location.href).toBe(at(after));
            page.hello();
            expect(page.posted[0].msg.payload.nonce).toBe("abc");
         });
      }

      it("leaves a fragment without a nonce alone", () => {
         const page = boot({ url: at("#sec") });
         expect(page.win.location.hash).toBe("#sec");
      });

      it("survives a reload of the stripped URL, through the history entry's state", () => {
         const first = boot({ url: at("#/route&publisher-nonce=abc") });
         const reloaded = boot({
            url: first.win.location.href,
            state: first.win.history.state,
         });
         expect(reloaded.win.location.hash).toBe("#/route");
         reloaded.hello();
         expect(reloaded.posted[0].msg.payload.nonce).toBe("abc");
      });

      it("keeps the page's own state beside it, and a fragment nonce replaces a stale one", () => {
         const page = boot({
            url: at("#publisher-nonce=new"),
            state: { route: "x", publisherNonce: "old" },
         });
         expect(page.win.history.state).toEqual({
            route: "x",
            publisherNonce: "new",
         });
         page.hello();
         expect(page.posted[0].msg.payload.nonce).toBe("new");
      });

      it("leaves a state that is not an object alone, and still proves this load", () => {
         const page = boot({ url: at("#publisher-nonce=abc"), state: "mine" });
         expect(page.win.history.state).toBe("mine");
         page.hello();
         expect(page.posted[0].msg.payload.nonce).toBe("abc");
      });

      it("takes no nonce from a state that is not an object or holds no string", () => {
         for (const state of ["abc", { publisherNonce: 7 }, { other: "abc" }]) {
            const page = boot({ url: at(""), state });
            page.hello();
            expect(page.posted).toEqual([]);
         }
      });

      function reloadable(hash: string) {
         const page = boot({
            url: at(hash),
            eventSource: true,
            context: { ...CONTEXT, versionId: null },
         });
         let reloads = 0;
         let hashAtReload = "";
         Object.defineProperty(page.win.location, "reload", {
            value: () => {
               reloads++;
               hashAtReload = page.win.location.hash;
            },
         });
         const changed = async () => {
            page.win.EventSource.listeners.changed();
            await page.clock.advance(100);
         };
         return {
            page,
            changed,
            reloads: () => reloads,
            hashAtReload: () => hashAtReload,
         };
      }

      for (const [before, atReload] of [
         ["#publisher-nonce=abc", "#publisher-nonce=abc"],
         ["#/route&publisher-nonce=abc", "#/route&publisher-nonce=abc"],
         ["#sec&publisher-nonce=abc", "#sec&publisher-nonce=abc"],
      ]) {
         it(`puts it back before the runtime reloads the page (${before})`, async () => {
            const r = reloadable(before);
            expect(r.page.win.location.hash).not.toContain("publisher-nonce");
            await r.changed();
            expect(r.reloads()).toBe(1);
            expect(r.hashAtReload()).toBe(atReload);
         });
      }

      it("restores it after whatever fragment the page has moved to", async () => {
         const r = reloadable("#publisher-nonce=abc");
         r.page.win.location.hash = "#/other";
         await r.changed();
         expect(r.hashAtReload()).toBe("#/other&publisher-nonce=abc");
      });

      it("reloads a page with no nonce without touching its fragment", async () => {
         const r = reloadable("#sec");
         await r.changed();
         expect(r.hashAtReload()).toBe("#sec");
      });
   });

   it("ignores anything on a port that is not an envelope", async () => {
      const page = await boundPage();
      let calls = 0;
      page.Publisher.on("app.ping", () => {
         calls++;
         return 1;
      });
      await flush();
      page.posted.length = 0;
      for (const data of [
         null,
         "app.ping",
         { ...envelope("app.ping", { id: "r1" }), protocol: "other" },
         { ...envelope("app.ping", { id: "r1" }), v: 2 },
         { ...envelope("app.ping", { id: "r1" }), type: "" },
         { ...envelope("app.ping"), id: {} },
      ]) {
         await page.toPage(data, page.h);
      }
      expect(calls).toBe(0);
      expect(page.posted).toEqual([]);
   });
});

describe("requests and handlers", () => {
   it("replies with a handler's value, sync or async, and passes meta", async () => {
      const page = await boundPage();
      const metas: Json[] = [];
      page.Publisher.on("app.add", (p: Json, meta: Json) => {
         metas.push(plain(meta));
         return { sum: p.a + p.b };
      });
      page.Publisher.on("app.later", async (p: Json) => {
         await flush();
         return p.v;
      });
      await flush();
      page.posted.length = 0;
      await page.toPage(
         envelope("app.add", { id: "r1", payload: { a: 1, b: 2 } }),
      );
      await page.toPage(
         envelope("app.later", { id: "r2", payload: { v: "x" } }),
      );
      await flush();
      const byId = Object.fromEntries(
         page.posted.filter((p) => p.msg.reply).map((p) => [p.msg.id, p]),
      );
      expect(byId.r1.msg).toEqual({
         protocol: "publisher",
         v: 1,
         type: "app.add",
         id: "r1",
         reply: true,
         payload: { sum: 3 },
      });
      expect(byId.r1.port).toBe(1);
      expect(byId.r2.msg.payload).toBe("x");
      expect(metas).toEqual([{ type: "app.add", origin: HOST, id: "r1" }]);
   });

   it("answers an unknown request with unhandled and ignores an unknown event, whatever its payload", async () => {
      const page = await boundPage();
      await page.toPage(
         envelope("nobody.home", { id: "r1", payload: { a: 1 } }),
      );
      await page.toPage(envelope("nobody.home"));
      await page.toPage(envelope("app.nobody", { id: 5 }));
      await page.toPage(envelope("auth.token", { payload: { token: "t" } }));
      expect(page.posted).toHaveLength(2); // the events got no answer, and auth.token is not a request nobody handles
      expect(page.posted[0].msg.reply).toBe(true);
      expect(page.posted[0].msg.error.code).toBe("unhandled");
      expect(page.posted[0].msg.payload).toBeUndefined();
      expect(page.posted[1].msg.id).toBe(5);
      expect(page.posted[1].msg.error.code).toBe("unhandled");
   });

   it("answers a request that bears an event's name unhandled", async () => {
      const page = await boundPage();
      const before = page.posted.length;
      await page.toPage(
         envelope("givens.changed", {
            id: "r1",
            payload: { givens: { a: 1 } },
         }),
      );
      await page.toPage(
         envelope("handles.changed", { id: "r2", payload: { handles: [] } }),
      );
      expect(
         page.posted.slice(before).map((p) => [p.msg.id, p.msg.error.code]),
      ).toEqual([
         ["r1", "unhandled"],
         ["r2", "unhandled"],
      ]);
   });

   it("answers a throwing or rejecting handler with handler_error", async () => {
      const page = await boundPage();
      page.Publisher.on("app.throw", () => {
         throw new Error("boom");
      });
      page.Publisher.on("app.reject", () => Promise.reject(new Error("nope")));
      page.Publisher.on("app.eventthrow", () => {
         throw new Error("silent");
      });
      await flush();
      page.posted.length = 0;
      await page.toPage(envelope("app.throw", { id: "r1" }));
      await page.toPage(envelope("app.reject", { id: "r2" }));
      await page.toPage(envelope("app.eventthrow"));
      await flush();
      expect(page.posted).toHaveLength(2);
      expect(page.posted[0].msg.error).toEqual({
         code: "handler_error",
         message: "boom",
      });
      expect(page.posted[1].msg.error.message).toBe("nope");
   });

   it("answers handler_error, with a message of its own, to a request whose reply the port cannot clone, and logs it", async () => {
      const page = await boundPage();
      const logged = spyOn(page.win.console, "error").mockImplementation(
         () => {},
      );
      try {
         page.Publisher.on("app.fn", () => ({ cb: () => 1 }));
         await flush();
         page.posted.length = 0;
         await page.toPage(envelope("app.fn", { id: "r1" }));
         await flush();
         expect(page.posted).toHaveLength(1);
         expect(page.posted[0].msg).toMatchObject({
            type: "app.fn",
            id: "r1",
            reply: true,
            error: {
               code: "handler_error",
               message: "The page's reply could not be sent",
            },
         });
         expect(logged).toHaveBeenCalledTimes(1);
         expect(String(logged.mock.calls[0][0])).toBe(
            "Publisher: the reply to 'app.fn' failed",
         );
         expect((logged.mock.calls[0][1] as Error).name).toBe("DataCloneError");
      } finally {
         logged.mockRestore();
      }
   });

   it("stops calling a handler after it is unsubscribed", async () => {
      const page = await boundPage();
      const off = page.Publisher.on("app.ping", () => "pong");
      await flush();
      off();
      await flush();
      page.posted.length = 0;
      await page.toPage(envelope("app.ping", { id: "r1" }));
      expect(page.posted[0].msg.error.code).toBe("unhandled");
   });

   it("rejects bad arguments to on()", () => {
      const page = boot();
      expect(() => page.Publisher.on(1, () => {})).toThrow();
      expect(() => page.Publisher.on("app.x", null)).toThrow();
   });

   describe("reserved names", () => {
      const refusal = (fn: () => unknown) => {
         try {
            fn();
         } catch (e) {
            return (e as Error).name;
         }
         return "none";
      };

      it("lets a page listen for app.* only: givens come through onGivensChange", () => {
         const page = boot();
         for (const type of ["app.ping", "app.a.b"]) {
            expect(refusal(() => page.Publisher.on(type, () => {}))).toBe(
               "none",
            );
         }
         for (const type of [
            "givens.set",
            "hello",
            "offer",
            "ready",
            "bind",
            "reload",
            "ping",
            "app",
            "app.",
            "auth.token",
            "auth.token.request",
            "givens.changed",
            "handles.changed",
            "query.ran",
            "version.unavailable",
            "publisher.x",
            "",
         ]) {
            expect(refusal(() => page.Publisher.on(type, () => {}))).toBe(
               "TypeError",
            );
         }
      });

      it("lets a page emit app.* only", () => {
         const page = boot();
         expect(refusal(() => page.Publisher.emit("app.ping", 1))).toBe("none");
         for (const type of [
            "hello",
            "offer",
            "givens.set",
            "givens.changed",
            "handles.changed",
            "query.ran",
            "version.unavailable",
            "auth.token.request",
            "ping",
            "app.",
         ]) {
            expect(refusal(() => page.Publisher.emit(type, 1))).toBe(
               "TypeError",
            );
         }
      });
   });

   it("sends handles.changed once, with the new handles, when handlers change after the proof", async () => {
      const page = await boundPage();
      const offA = page.Publisher.on("app.one", () => {});
      page.Publisher.on("app.two", () => {});
      page.Publisher.on("app.two", () => {});
      await flush();
      const changed = () => page.postedOfType("handles.changed");
      expect(changed()).toHaveLength(1);
      expect(changed()[0].port).toBe(1);
      expect(changed()[0].msg.payload.handles).toEqual(["app.one", "app.two"]);
      offA();
      await flush();
      expect(changed()).toHaveLength(2);
      expect(changed()[1].msg.payload).toEqual({ handles: ["app.two"] });
   });

   it("carries handlers added before the proof in the proof, with no handles.changed", async () => {
      const page = boot();
      page.Publisher.on("app.one", () => {});
      await flush();
      page.hello();
      expect(page.posted[0].msg.payload.handles).toEqual(["app.one"]);
      await flush();
      expect(page.postedOfType("handles.changed")).toEqual([]);
   });
});

describe("givens store", () => {
   it("returns copies and merges into the store", () => {
      const page = boot();
      expect(plain(page.Publisher.givens)).toEqual({});
      page.Publisher.setGivens({ region: "EMEA", tags: ["a"] });
      page.Publisher.setGivens({ year: 2026 });
      const copy = page.Publisher.givens;
      expect(plain(copy)).toEqual({ region: "EMEA", tags: ["a"], year: 2026 });
      copy.region = "changed";
      copy.tags.push("b");
      expect(plain(page.Publisher.givens)).toEqual({
         region: "EMEA",
         tags: ["a"],
         year: 2026,
      });
      expect(() => page.Publisher.setGivens(null)).toThrow();
      expect(() => page.Publisher.setGivens([1])).toThrow();
   });

   it("removes a key set to null, through setGivens and givens.set alike", async () => {
      const page = await boundPage();
      page.Publisher.setGivens({ a: 1, b: 2, c: 3 });
      page.Publisher.setGivens({ a: null, d: undefined });
      expect(plain(page.Publisher.givens)).toEqual({ b: 2, c: 3 });
      page.Publisher.onGivensChange(() => {});
      await page.toPage(
         envelope("givens.set", { id: "r1", payload: { givens: { b: null } } }),
      );
      expect(plain(page.Publisher.givens)).toEqual({ c: 3 });
      const reply = page.posted.filter((p) => p.msg.reply).at(-1)!;
      expect(reply.msg.payload).toEqual({ applied: true, givens: { c: 3 } });
      expect(page.postedOfType("givens.changed").at(-1)!.msg.payload).toEqual({
         givens: { c: 3 },
      });
      await page.Publisher.query("m.malloy", "run: x");
      expect(JSON.parse(page.fetched[0].init.body).givens).toEqual({ c: 3 });
   });

   it("notifies listeners with a copy, tolerates a throwing one, and unsubscribes", () => {
      const page = boot();
      const seen: Json[] = [];
      page.Publisher.onGivensChange(() => {
         throw new Error("bad listener");
      });
      const off = page.Publisher.onGivensChange((g: Json) =>
         seen.push(plain(g)),
      );
      page.Publisher.setGivens({ a: 1 });
      off();
      page.Publisher.setGivens({ b: 2 });
      expect(seen).toEqual([{ a: 1 }]);
   });

   it("emits givens.changed on the port once bound", async () => {
      const page = await boundPage();
      page.Publisher.setGivens({ a: 1 });
      const changed = page.postedOfType("givens.changed");
      expect(changed).toHaveLength(1);
      expect(changed[0].msg.payload).toEqual({ givens: { a: 1 } });
      expect(changed[0].port).toBe(1);
   });

   it("advertises givens.set only while an onGivensChange listener is held, and refuses on('givens.set')", async () => {
      const page = await boundPage();
      const off = page.Publisher.onGivensChange(() => {});
      await flush();
      expect(
         page.postedOfType("handles.changed").at(-1)!.msg.payload.handles,
      ).toEqual(["givens.set"]);

      off();
      await flush();
      expect(
         page.postedOfType("handles.changed").at(-1)!.msg.payload.handles,
      ).toEqual([]);

      expect(() =>
         page.Publisher.on("givens.set", () => ({ mine: true })),
      ).toThrow("onGivensChange");
      await flush();
      expect(
         page.postedOfType("handles.changed").at(-1)!.msg.payload.handles,
      ).toEqual([]);
   });

   it("applies the default givens.set handler and replies applied", async () => {
      const page = await boundPage();
      const seen: Json[] = [];
      page.Publisher.onGivensChange((g: Json) => seen.push(plain(g)));
      await flush();
      page.posted.length = 0;
      await page.toPage(
         envelope("givens.set", {
            id: "r1",
            payload: { givens: { region: "EMEA" } },
         }),
      );
      const reply = page.posted.find((p) => p.msg.reply)!;
      expect(reply.msg.payload).toEqual({
         applied: true,
         givens: { region: "EMEA" },
      });
      expect(plain(page.Publisher.givens)).toEqual({ region: "EMEA" });
      expect(seen).toEqual([{ region: "EMEA" }]);
      expect(page.postedOfType("givens.changed")).toHaveLength(1);
   });

   it("posts givens.changed before it replies to the givens.set that changed its store, so a host sees the report ahead of the reply", async () => {
      const page = await boundPage();
      page.Publisher.onGivensChange(() => {});
      await flush();
      page.posted.length = 0;
      await page.toPage(
         envelope("givens.set", {
            id: "r1",
            payload: { givens: { region: "EMEA" } },
         }),
      );
      expect(page.posted.map((p) => [p.msg.type, !!p.msg.reply])).toEqual([
         ["givens.changed", false],
         ["givens.set", true],
      ]);
   });

   it("applies givens.set sent as an event, and rejects a bad payload as handler_error", async () => {
      const page = await boundPage();
      page.Publisher.onGivensChange(() => {});
      await page.toPage(
         envelope("givens.set", { payload: { givens: { a: 1 } } }),
      );
      expect(plain(page.Publisher.givens)).toEqual({ a: 1 });
      page.posted.length = 0;
      await page.toPage(
         envelope("givens.set", { id: "r1", payload: { nope: 1 } }),
      );
      expect(page.posted.find((p) => p.msg.reply)!.msg.error.code).toBe(
         "handler_error",
      );
      expect(plain(page.Publisher.givens)).toEqual({ a: 1 });
   });

   it("answers givens.set unhandled, and keeps it in the seed, whenever the page has no givens listener", async () => {
      const page = await boundPage();
      await page.toPage(
         envelope("givens.set", { id: "r1", payload: { givens: { a: 1 } } }),
      );
      await page.toPage(
         envelope("givens.set", { payload: { givens: { a: 2 } } }),
      );
      expect(page.posted.find((p) => p.msg.reply)!.msg.error.code).toBe(
         "unhandled",
      );
      expect(plain(page.Publisher.givens)).toEqual({});

      const off = page.Publisher.onGivensChange(() => {});
      expect(plain(page.Publisher.givens)).toEqual({ a: 2 });
      off();
      page.posted.length = 0;
      await page.toPage(
         envelope("givens.set", { id: "r2", payload: { givens: { a: 3 } } }),
      );
      expect(page.posted.find((p) => p.msg.reply)!.msg.error.code).toBe(
         "unhandled",
      );
      // seeding again, since the last handler went
      page.Publisher.onGivensChange(() => {});
      expect(plain(page.Publisher.givens)).toEqual({ a: 3 });
   });

   it("does nothing when the givens it is handed are already held", async () => {
      const page = await boundPage();
      const seen: Json[] = [];
      page.Publisher.setGivens({ a: 1, nested: { x: [1, { y: 2 }] } });
      page.Publisher.onGivensChange((g: Json) => seen.push(plain(g)));
      page.posted.length = 0;

      page.Publisher.setGivens({ a: 1 });
      page.Publisher.setGivens({ nested: { x: [1, { y: 2 }] } });
      page.Publisher.setGivens({ absent: null });
      page.Publisher.setGivens({});
      expect(seen).toEqual([]);
      expect(page.postedOfType("givens.changed")).toEqual([]);

      page.Publisher.setGivens({ nested: { x: [1, { y: 3 }] } });
      expect(seen).toHaveLength(1);
      expect(page.postedOfType("givens.changed")).toHaveLength(1);
      page.Publisher.setGivens({ a: null });
      expect(seen).toHaveLength(2);
   });
});

describe("bind", () => {
   it("makes the first query wait, then carries the bind's token and givens in one fetch", async () => {
      const page = boot();
      page.Publisher.onGivensChange(() => {});
      const h = page.hello();
      const query = page.Publisher.query("m.malloy", "run: x");
      await flush();
      expect(page.fetched).toEqual([]);
      await page.bind(h, { token: "tok-1", givens: { region: "EMEA" } });
      await query;
      expect(page.fetched).toHaveLength(1);
      expect(page.fetched[0].init.headers.Authorization).toBe("Bearer tok-1");
      expect(JSON.parse(page.fetched[0].init.body).givens).toEqual({
         region: "EMEA",
      });
      expect(page.clock.pending()).toBe(0);
   });

   it("lets the host's givens win over defaults the page set at startup, and tells the host the result", async () => {
      const page = boot();
      page.Publisher.setGivens({ region: "EMEA", mine: 1 });
      const seen: Json[] = [];
      page.Publisher.onGivensChange((g: Json) => seen.push(plain(g)));
      const h = page.hello();
      await page.bind(h, { givens: { region: "APAC" } });
      expect(plain(page.Publisher.givens)).toEqual({ region: "APAC", mine: 1 });
      expect(seen).toEqual([{ region: "APAC", mine: 1 }]);
      expect(page.postedOfType("givens.changed").at(-1)!.msg.payload).toEqual({
         givens: { region: "APAC", mine: 1 },
      });
   });

   describe("the page's own givens, at the first bind", () => {
      const reported = (page: Boot) =>
         page
            .postedOfType("givens.changed")
            .map((p) => [p.port, p.msg.payload]);

      it("are posted as givens.changed when the reply brought none, so the host learns the startup state", async () => {
         const page = boot();
         page.Publisher.setGivens({ region: "EMEA" });
         await page.clock.advance(5000); // a snapshot is told to a bound link only
         expect(reported(page)).toEqual([]);
         await page.bind(page.hello(), {});
         expect(reported(page)).toEqual([[1, { givens: { region: "EMEA" } }]]);
      });

      it("end the startup report with the page's store when the host answers in time", async () => {
         const page = boot();
         page.Publisher.setGivens({ a: 1 });
         page.Publisher.setGivens({ b: 2 });
         await page.bind(page.hello(), {});
         expect(reported(page).at(-1)).toEqual([1, { givens: { a: 1, b: 2 } }]);
      });

      it("are not posted when the store is empty or when the reply carried givens", async () => {
         const empty = boot();
         await empty.bind(empty.hello(), {});
         expect(reported(empty)).toEqual([]);

         const carried = boot();
         carried.Publisher.onGivensChange(() => {});
         carried.Publisher.setGivens({ region: "EMEA" });
         await carried.clock.advance(5000);
         await carried.bind(carried.hello(), { givens: { region: "APAC" } });
         expect(reported(carried)).toEqual([]);
      });
   });

   it("never reports a store nothing has set, at a bind or after one", async () => {
      const page = boot();
      page.Publisher.onGivensChange(() => {});
      await page.bind(page.hello(), {});
      await page.bind(page.hello({ hostId: "h2" }), {});
      await flush();
      expect(page.postedOfType("givens.changed")).toEqual([]);
   });

   it("sets the token before the waiting query goes, and ignores an unusable one", async () => {
      const page = boot();
      const h = page.hello();
      const query = page.Publisher.query("m.malloy", "run: x");
      await page.bind(h, { token: 5 });
      await query;
      expect(page.fetched[0].init.headers.Authorization).toBeUndefined();
   });

   it("binds when the host's givens cannot be copied as JSON: the token applies, the givens are dropped and logged, and the first query does not wait out 5 s", async () => {
      for (const bad of [{ big: 1n }, { deep: { list: [1n] } }]) {
         const page = boot();
         const logged = spyOn(page.win.console, "error").mockImplementation(
            () => {},
         );
         const h = page.hello();
         const query = page.Publisher.query("m.malloy", "run: x");
         await page.bind(h, { token: "tok-1", givens: bad });
         await query;
         expect(page.fetched).toHaveLength(1);
         expect(page.fetched[0].init.headers.Authorization).toBe(
            "Bearer tok-1",
         );
         expect(JSON.parse(page.fetched[0].init.body).givens).toBeUndefined();
         expect(plain(page.Publisher.givens)).toEqual({});
         expect(logged).toHaveBeenCalledTimes(1);
         expect(page.clock.pending()).toBe(0);
      }
   });

   it("releases the waiting query at once on an empty bind (a cookie host), with no token", async () => {
      const page = boot();
      const h = page.hello();
      const query = page.Publisher.query("m.malloy", "run: x");
      await flush();
      expect(page.fetched).toEqual([]);
      await page.bind(h, {});
      await query;
      expect(page.fetched).toHaveLength(1);
      expect(page.fetched[0].init.headers.Authorization).toBeUndefined();
      expect(page.clock.pending()).toBe(0);
   });

   it("does not take an error reply to the proof for a bind", async () => {
      const page = boot();
      const h = page.hello();
      const query = page.Publisher.query("m.malloy", "run: x");
      await page.toPage(
         envelope("hello", {
            id: page.proofOf(h).id,
            reply: true,
            error: { code: "unhandled", message: "no" },
            payload: { kind: "bind", givens: {} },
         }),
         h,
      );
      expect(page.fetched).toEqual([]);
      await page.clock.advance(5000);
      await query;
      expect(page.fetched).toHaveLength(1);
   });

   it("ignores a reply to a hello id it never sent", async () => {
      const page = boot();
      const h = page.hello();
      const query = page.Publisher.query("m.malloy", "run: x");
      await page.toPage(
         envelope("hello", {
            id: "nope",
            reply: true,
            payload: { kind: "bind", token: "x", givens: {} },
         }),
         h,
      );
      expect(page.fetched).toEqual([]);
      await page.clock.advance(5000);
      await query;
      expect(page.fetched[0].init.headers.Authorization).toBeUndefined();
   });

   // The page's own end of a replaced link's port is closed, so a message is delivered to it only by calling its handler,
   // as a task that was already running when the link was replaced would.
   describe("a message on the port of a link that was replaced", () => {
      const lateOn = (h: Hello, data: unknown) =>
         h.channel.port2.onmessage!({ data });

      it("cannot bind the new link, even with the new link's proof id", async () => {
         const page = boot();
         const first = page.hello();
         const second = page.hello({ hostId: "h2" });
         const query = page.Publisher.query("m.malloy", "run: x");
         await flush();
         lateOn(
            first,
            envelope("hello", {
               id: page.proofOf(second).id,
               reply: true,
               payload: { kind: "bind", token: "late", givens: { a: 1 } },
            }),
         );
         await flush();
         expect(page.fetched).toEqual([]);
         expect(plain(page.Publisher.givens)).toEqual({});
         await page.bind(second, {});
         await query;
         expect(page.fetched[0].init.headers.Authorization).toBeUndefined();
      });

      it("is not a request the page's handlers hear or answer", async () => {
         const page = boot();
         const first = page.hello();
         const calls: unknown[] = [];
         page.Publisher.on("app.ping", (p: unknown) => calls.push(p));
         await page.bind(first, {});
         page.hello({ hostId: "h2" });
         page.posted.length = 0;
         lateOn(first, envelope("app.ping", { id: "r1", payload: { n: 1 } }));
         await flush();
         expect(calls).toEqual([]);
         expect(page.posted.filter((p) => p.msg.id === "r1")).toEqual([]);
      });
   });

   it("runs a query with no bind after 5 s counted from the runtime's start, and never waits again", async () => {
      const page = boot();
      await page.clock.advance(3000);
      const first = page.Publisher.query("m.malloy", "run: x");
      await flush();
      expect(page.fetched).toEqual([]);
      await page.clock.advance(1999);
      expect(page.fetched).toEqual([]);
      await page.clock.advance(1);
      await first;
      expect(page.fetched).toHaveLength(1);
      expect(page.fetched[0].init.headers.Authorization).toBeUndefined();
      await page.Publisher.query("m.malloy", "run: x");
      expect(page.fetched).toHaveLength(2);
   });

   it("sends the proof for a query made after the 5 s bind wait but before DOMContentLoaded, and its 401 waits for the bind", async () => {
      const page = boot({ loading: true });
      const h = page.hello();
      await page.clock.advance(5000);
      page.replies.push(
         { status: 401, body: { message: "no token" } },
         rowsResult(1),
      );
      const query = page.Publisher.query("m.malloy", "run: x");
      await flush();
      expect(page.postedOfType("hello")).toHaveLength(1);
      await page.bind(h, { token: "tok" });
      await query;
      expect(page.fetched.at(-1)!.init.headers.Authorization).toBe(
         "Bearer tok",
      );
   });

   it("waits for a host that has not said hello yet, and binds when it does", async () => {
      const page = boot();
      const query = page.Publisher.query("m.malloy", "run: x");
      await flush();
      expect(page.fetched).toEqual([]);
      await page.clock.advance(1000);
      const h = page.hello();
      expect(page.posted).toHaveLength(1);
      await page.bind(h, { token: "t" });
      await query;
      expect(page.fetched[0].init.headers.Authorization).toBe("Bearer t");
   });

   it("does not wait when the page has no nonce, the bus is off, or no host could bind", async () => {
      const noNonce = boot({
         url: `${PAGE}/environments/env1/packages/pkg1/index.html`,
      });
      await noNonce.Publisher.query("m.malloy", "run: x");
      expect(noNonce.fetched).toHaveLength(1);
      const top = boot({ iframe: false });
      await top.Publisher.query("m.malloy", "run: x");
      expect(top.fetched).toHaveLength(1);
      const noHosts = boot({ context: { ...CONTEXT, hostOrigins: [] } });
      await noHosts.Publisher.query("m.malloy", "run: x");
      expect(noHosts.fetched).toHaveLength(1);
      const stranger = boot({ ancestorOrigins: ["https://evil.example.com"] });
      await stranger.Publisher.query("m.malloy", "run: x");
      expect(stranger.fetched).toHaveLength(1);
      expect(stranger.clock.pending()).toBe(0);
   });

   it("makes model() and packageResource() wait for the bind, and carry its token", async () => {
      const page = boot();
      const h = page.hello();
      page.replies.push({ body: { name: "m" } }, { body: { runs: [] } });
      const model = page.Publisher.model("m.malloy");
      const runs = page.Publisher.packageResource("materializations");
      await flush();
      expect(page.fetched).toEqual([]);
      await page.bind(h, { token: "tok-1" });
      await Promise.all([model, runs]);
      expect(page.fetched).toHaveLength(2);
      for (const f of page.fetched) {
         expect(f.init.headers.Authorization).toBe("Bearer tok-1");
      }
   });

   it("keeps what the bind gave it when its host says hello again", async () => {
      const page = boot();
      const first = page.hello();
      await page.bind(first, { token: "tok-1" });
      const second = page.hello();
      expect(page.proofOf(second)).toBeUndefined();
      await page.Publisher.query("m.malloy", "run: x");
      expect(page.fetched[0].init.headers.Authorization).toBe("Bearer tok-1");
      expect(page.clock.pending()).toBe(0);
   });
});

describe("the seed", () => {
   const reports = (page: Boot) =>
      page.postedOfType("givens.changed").map((p) => p.msg.payload);

   it("holds the bind's givens, and each givens.set, until the first onGivensChange, which applies them at once", async () => {
      const page = boot();
      await page.bind(page.hello(), { givens: { a: 1, b: 2 } });
      await page.toPage(
         envelope("givens.set", { payload: { givens: { b: 3, c: 4 } } }),
      );
      expect(plain(page.Publisher.givens)).toEqual({});
      const seen: Json[] = [];
      page.Publisher.onGivensChange((g: Json) => seen.push(plain(g)));
      expect(plain(page.Publisher.givens)).toEqual({ a: 1, b: 3, c: 4 });
      expect(seen).toEqual([{ a: 1, b: 3, c: 4 }]);
   });

   it("keeps a given named __proto__ through the bind, the seed, the store, a report and a query", async () => {
      // JSON.parse makes it an own property, as a message off a port does.
      const own = (json: string) => JSON.parse(json);
      const keys = (g: Json) => Object.keys(g).sort();
      const page = boot();
      await page.bind(page.hello(), {
         givens: own('{"__proto__":{"x":1},"a":1}'),
      });
      await page.toPage(
         envelope("givens.set", {
            payload: { givens: own('{"__proto__":{"y":2}}') },
         }),
      );
      page.Publisher.onGivensChange(() => {});
      expect(keys(page.Publisher.givens)).toEqual(["__proto__", "a"]);
      expect(JSON.stringify(page.Publisher.givens)).toBe(
         '{"__proto__":{"y":2},"a":1}',
      );
      page.Publisher.setGivens(own('{"__proto__":{"z":3}}'));
      expect(
         keys(page.postedOfType("givens.changed").at(-1)!.msg.payload.givens),
      ).toEqual(["__proto__", "a"]);
      await page.Publisher.query("m.malloy", "run: x");
      expect(keys(JSON.parse(page.fetched[0].init.body).givens)).toEqual([
         "__proto__",
         "a",
      ]);
   });

   it("carries across a remount: a givens.set from the first host, the second host's bind and sends, a null removing a key", async () => {
      const page = boot();
      const first = page.hello();
      await page.bind(first, {});
      await page.toPage(
         envelope("givens.set", {
            payload: { givens: { region: "EMEA", a: 1 } },
         }),
         first,
      );
      const second = page.hello({ hostId: "h2" });
      await page.bind(second, { givens: { b: 2 } });
      await page.toPage(
         envelope("givens.set", { payload: { givens: { a: null } } }),
         second,
      );
      page.Publisher.onGivensChange(() => {});
      expect(plain(page.Publisher.givens)).toEqual({ region: "EMEA", b: 2 });
   });

   it("loses to a page's own setGivens made before it applies, on the seed's keys only", async () => {
      const page = boot();
      await page.bind(page.hello(), { givens: { region: "EMEA" } });
      page.Publisher.setGivens({ region: "east", year: 2024 });
      page.Publisher.onGivensChange(() => {});
      expect(plain(page.Publisher.givens)).toEqual({
         region: "EMEA",
         year: 2024,
      });
      // after it applies, the page's own sets apply in order
      page.Publisher.setGivens({ region: "west" });
      expect(plain(page.Publisher.givens)).toEqual({
         region: "west",
         year: 2024,
      });
   });

   it("is not reported when applying it leaves the store as the host was told, and reported once when it changes it", async () => {
      const same = boot();
      await same.bind(same.hello(), { givens: { a: 1 } });
      same.posted.length = 0;
      same.Publisher.onGivensChange(() => {});
      await flush();
      expect(plain(same.Publisher.givens)).toEqual({ a: 1 });
      expect(reports(same)).toEqual([]);

      const differs = boot();
      await differs.bind(differs.hello(), { givens: { a: 1 } });
      differs.Publisher.setGivens({ b: 2 });
      expect(reports(differs)).toEqual([{ givens: { b: 2 } }]);
      differs.posted.length = 0;
      differs.Publisher.onGivensChange(() => {});
      await flush();
      expect(reports(differs)).toEqual([{ givens: { a: 1, b: 2 } }]);
   });

   it("reports the store it changes first, then tells the host the handles, both at once", async () => {
      const page = boot();
      await page.bind(page.hello(), { givens: { a: 1 } });
      page.Publisher.setGivens({ b: 2 });
      page.posted.length = 0;
      page.Publisher.onGivensChange(() => {});
      expect(page.posted.map((p) => p.msg.type)).toEqual([
         "givens.changed",
         "handles.changed",
      ]);
      expect(page.posted[1].msg.payload).toEqual({ handles: ["givens.set"] });
      await flush();
      expect(page.posted).toHaveLength(2);
   });

   it("applies once: a second handler registered later does not apply it again over what the page has set since", async () => {
      const page = boot();
      await page.bind(page.hello(), { givens: { region: "EMEA" } });
      page.Publisher.onGivensChange(() => {});
      expect(plain(page.Publisher.givens)).toEqual({ region: "EMEA" });
      page.Publisher.setGivens({ region: "west" });
      page.Publisher.onGivensChange(() => {});
      expect(plain(page.Publisher.givens)).toEqual({ region: "west" });
      expect(reports(page)).toEqual([{ givens: { region: "west" } }]);
   });

   it("keeps a host's null as a tombstone, so it removes a key the page set itself when the seed applies", async () => {
      const page = boot();
      await page.bind(page.hello(), {});
      page.Publisher.setGivens({ a: 1, keep: 1 });
      await page.toPage(
         envelope("givens.set", { payload: { givens: { a: null } } }),
      );
      page.Publisher.onGivensChange(() => {});
      expect(plain(page.Publisher.givens)).toEqual({ keep: 1 });
   });

   it("reports a throwing onGivensChange listener with console.error, and still calls the rest", () => {
      const page = boot();
      const spy = spyOn(page.win.console, "error").mockImplementation(() => {});
      try {
         const seen: Json[] = [];
         page.Publisher.onGivensChange(() => {
            throw new Error("bad listener");
         });
         page.Publisher.onGivensChange((g: Json) => seen.push(plain(g)));
         page.Publisher.setGivens({ a: 1 });
         expect(seen).toEqual([{ a: 1 }]);
         expect(spy).toHaveBeenCalledTimes(1);
         expect(String(spy.mock.calls[0][0])).toContain(
            "Publisher.onGivensChange",
         );
         expect((spy.mock.calls[0][1] as Error).message).toBe("bad listener");
      } finally {
         spy.mockRestore();
      }
   });

   it("reports a throwing handler of an event with console.error, where a request would answer handler_error", async () => {
      const page = await boundPage();
      const spy = spyOn(page.win.console, "error").mockImplementation(() => {});
      try {
         page.Publisher.on("app.x", () => {
            throw new Error("bad handler");
         });
         await page.toPage(envelope("app.x", {}));
         await flush();
         expect(spy).toHaveBeenCalledTimes(1);
         expect((spy.mock.calls[0][1] as Error).message).toBe("bad handler");
         await page.toPage(envelope("app.x", { id: "r1" }));
         expect(spy).toHaveBeenCalledTimes(1);
         expect(page.posted.at(-1)!.msg.error.code).toBe("handler_error");
      } finally {
         spy.mockRestore();
      }
   });

   it("is empty for a page that has a handler at the bind, so a later handler applies nothing", async () => {
      const page = boot();
      page.Publisher.onGivensChange(() => {});
      await page.bind(page.hello(), { givens: { a: 1 } });
      expect(plain(page.Publisher.givens)).toEqual({ a: 1 });
      page.Publisher.setGivens({ a: 9 });
      page.Publisher.onGivensChange(() => {});
      expect(plain(page.Publisher.givens)).toEqual({ a: 9 });
   });
});

describe("the link", () => {
   const unauthorized = { status: 401, body: { message: "no token" } };
   const types = (page: Boot) =>
      page.posted.map((p) => [p.port, p.msg.type] as [number, string]);
   const appEvents = (page: Boot) =>
      page.postedOfType("app.n").map((p) => p.msg.payload);

   it("ignores a hello without a valid { host, n }", () => {
      for (const payload of [
         undefined,
         "h1",
         ["h1", 1],
         { n: 1 },
         { host: "", n: 1 },
         { host: 5, n: 1 },
         { host: "h1" },
         { host: "h1", n: 0 },
         { host: "h1", n: -1 },
         { host: "h1", n: 1.5 },
         { host: "h1", n: "1" },
      ]) {
         const page = boot();
         page.hello({
            data: envelope("hello", payload === undefined ? {} : { payload }),
         });
         expect(page.posted).toEqual([]);
         // no link: the page still expects a host, so an emit is held
         expect(page.Publisher.emit("app.x")).toBe(true);
         expect(page.posted).toEqual([]);
      }
   });

   it("proves once, on the newest port, when one host says hello twice before the proof, and closes the older port", () => {
      const page = boot({ loading: true });
      const first = page.hello();
      const second = page.hello();
      expect(first.channel.port2.closed).toBe(true);
      expect(second.channel.port2.closed).toBe(false);
      expect(page.posted).toEqual([]);
      page.win.document.dispatchEvent(new page.win.Event("DOMContentLoaded"));
      expect(
         page.posted.map((p) => [p.port, p.msg.type, p.msg.payload.n]),
      ).toEqual([[2, "hello", 2]]);
   });

   it("answers a later hello from its host after the proof with hello.seen on the link's port at once, even before the bind, and closes that hello's port", async () => {
      const page = boot();
      const first = page.hello();
      page.Publisher.emit("app.n", 1); // held for the bind
      const second = page.hello();
      const third = page.hello();
      expect(types(page)).toEqual([
         [1, "hello"],
         [1, "hello.seen"],
         [1, "hello.seen"],
      ]);
      expect(page.postedOfType("hello.seen").map((p) => p.msg.payload)).toEqual(
         [{ n: 2 }, { n: 3 }],
      );
      expect(second.channel.port2.closed).toBe(true);
      expect(third.channel.port2.closed).toBe(true);
      expect(first.channel.port2.closed).toBe(false);
      await page.bind(first);
      expect(types(page).slice(3)).toEqual([[1, "app.n"]]);
      // a hello after the bind is answered the same way
      page.hello();
      expect(types(page).at(-1)).toEqual([1, "hello.seen"]);
      expect(page.posted.at(-1)!.msg.payload).toEqual({ n: 4 });
   });

   it("replaces the link at a different host's hello: the old port closes, events queue and flush at the new bind, and handles and givens are posted once, only when they differ from what the new host was told", async () => {
      const page = boot();
      page.Publisher.onGivensChange(() => {});
      page.Publisher.setGivens({ a: 1 });
      const first = page.hello();
      await page.bind(first, { givens: { a: 1 } });
      page.posted.length = 0;

      const second = page.hello({ hostId: "h2" });
      expect(first.channel.port2.closed).toBe(true);
      expect(second.channel.port2.closed).toBe(false);
      page.Publisher.emit("app.n", 1);
      page.Publisher.setGivens({ b: 2 }); // nobody is told while the link is unbound
      page.Publisher.on("app.x", () => {}); // after the proof, so only a handles.changed can say it
      await flush();
      expect(types(page)).toEqual([[2, "hello"]]);

      await page.bind(second, {});
      expect(types(page)).toEqual([
         [2, "hello"],
         [2, "app.n"],
         [2, "handles.changed"],
         [2, "givens.changed"],
      ]);
      expect(page.postedOfType("handles.changed")[0].msg.payload).toEqual({
         handles: ["app.x", "givens.set"],
      });
      expect(page.postedOfType("givens.changed")[0].msg.payload).toEqual({
         givens: { a: 1, b: 2 },
      });

      page.Publisher.setGivens({ b: 2 });
      page.Publisher.on("app.x", () => {});
      await flush();
      expect(page.posted).toHaveLength(4);
   });

   it("does not tell a replacement host the store its bind already carried", async () => {
      const page = boot();
      page.Publisher.onGivensChange(() => {});
      await page.bind(page.hello(), { givens: { a: 1 } });
      page.posted.length = 0;
      await page.bind(page.hello({ hostId: "h2" }), { givens: { a: 1 } });
      expect(types(page)).toEqual([[2, "hello"]]);
   });

   describe("a reply to the proof", () => {
      const replies: [string, unknown][] = [
         [
            "an unknown kind",
            { kind: "future", token: "stray", givens: { stray: 1 } },
         ],
         ["no kind", { token: "stray", givens: { stray: 1 } }],
         ["an empty payload", {}],
         ["a string", "bind"],
         ["an array", [{ kind: "bind" }]],
         ["null", null],
      ];
      for (const [what, payload] of replies) {
         it(`of ${what} is ignored: it releases no query, posts nothing held, and applies no token or givens`, async () => {
            const page = boot();
            page.Publisher.onGivensChange(() => {});
            const h = page.hello();
            const query = page.Publisher.query("m.malloy", "run: x");
            page.Publisher.emit("app.n", 1);
            await flush();
            await page.proofReply(h, payload);
            expect(page.postedOfType("app.n")).toEqual([]);
            expect(page.fetched).toEqual([]);
            expect(plain(page.Publisher.givens)).toEqual({});
            await page.clock.advance(5000); // the 5 s bind wait still runs
            await query;
            expect(page.fetched).toHaveLength(1);
            expect(page.fetched[0].init.headers.Authorization).toBeUndefined();
            // the bind still binds, and what was held goes
            await page.bind(h, {});
            expect(page.postedOfType("app.n").map((p) => p.port)).toEqual([1]);
         });
      }
   });

   it("takes a bind only on the link's port: a reply for a replaced link is dropped, and a link binds once", async () => {
      const page = boot();
      const first = page.hello();
      const second = page.hello({ hostId: "h2" });
      const query = page.Publisher.query("m.malloy", "run: x");
      const bindOf = (h: Hello, token: string) =>
         envelope("hello", {
            id: page.proofOf(h).id,
            reply: true,
            payload: { kind: "bind", token, givens: {} },
         });
      // the page's end of the old port is closed, so a browser would drop this; the page must not rely on that
      first.channel.port2.onmessage!({ data: bindOf(first, "old") });
      await flush();
      expect(page.fetched).toEqual([]);
      await page.toPage(bindOf(second, "new"), second);
      await page.toPage(bindOf(second, "again"), second);
      await query;
      expect(page.fetched[0].init.headers.Authorization).toBe("Bearer new");
      await page.Publisher.query("m.malloy", "run: x");
      expect(page.fetched[1].init.headers.Authorization).toBe("Bearer new");
   });

   describe("events held for a bind", () => {
      it("are dropped at 5 s only when no hello has come, and emit returns false after until one does", async () => {
         const page = boot();
         expect(page.Publisher.emit("app.n", 1)).toBe(true);
         await page.clock.advance(4999);
         expect(page.Publisher.emit("app.n", 2)).toBe(true);
         await page.clock.advance(1);
         expect(page.Publisher.emit("app.n", 3)).toBe(false);
         const h = page.hello();
         expect(page.Publisher.emit("app.n", 4)).toBe(true);
         await page.bind(h);
         expect(appEvents(page)).toEqual([4]);
         expect(page.Publisher.emit("app.n", 5)).toBe(true);
         expect(appEvents(page)).toEqual([4, 5]);
      });

      it("are kept past 5 s once a hello is in: the link's own wait owns them", async () => {
         const page = boot();
         const h = page.hello();
         page.Publisher.emit("app.n", 1);
         await page.clock.advance(5000);
         expect(page.Publisher.emit("app.n", 2)).toBe(true);
         await page.bind(h);
         expect(appEvents(page)).toEqual([1, 2]);
      });

      it("are kept when an early hello meets a late DOMContentLoaded", async () => {
         const page = boot({ loading: true });
         const h = page.hello();
         page.Publisher.emit("app.n", 1);
         await page.clock.advance(6000);
         expect(page.Publisher.emit("app.n", 2)).toBe(true);
         expect(page.postedOfType("hello")).toEqual([]);
         page.win.document.dispatchEvent(
            new page.win.Event("DOMContentLoaded"),
         );
         await page.bind(h);
         expect(appEvents(page)).toEqual([1, 2]);
      });

      it("are dropped 15 s after the proof when no bind comes, emit returns false, and a late bind still binds", async () => {
         const page = boot();
         const h = page.hello();
         page.Publisher.emit("app.n", 1);
         await page.clock.advance(14999);
         expect(page.Publisher.emit("app.n", 2)).toBe(true);
         await page.clock.advance(1);
         expect(page.Publisher.emit("app.n", 3)).toBe(false);
         await page.bind(h, { token: "late" });
         expect(appEvents(page)).toEqual([]);
         expect(page.Publisher.emit("app.n", 4)).toBe(true);
         expect(appEvents(page)).toEqual([4]);
         await page.Publisher.query("m.malloy", "run: x");
         expect(page.fetched[0].init.headers.Authorization).toBe("Bearer late");
      });

      it("are held again by the next hello after the 15 s, which is proved afresh as if from a new host", async () => {
         const page = boot();
         const first = page.hello();
         await page.clock.advance(15000);
         expect(page.Publisher.emit("app.n", 1)).toBe(false);
         const second = page.hello();
         expect(first.channel.port2.closed).toBe(true);
         expect(
            page.postedOfType("hello").map((p) => [p.port, p.msg.payload.n]),
         ).toEqual([
            [1, 1],
            [2, 2],
         ]);
         expect(page.postedOfType("hello.seen")).toEqual([]);
         expect(page.Publisher.emit("app.n", 2)).toBe(true);
         await page.bind(second);
         expect(appEvents(page)).toEqual([2]);
      });

      it("are capped at 100: the 101st emit returns false, and the first 100 arrive in order", async () => {
         const page = boot();
         const h = page.hello();
         const results = Array.from({ length: 101 }, (_, i) =>
            page.Publisher.emit("app.n", i),
         );
         expect(results.slice(0, 100).every(Boolean)).toBe(true);
         expect(results[100]).toBe(false);
         await page.bind(h);
         expect(appEvents(page)).toEqual(
            Array.from({ length: 100 }, (_, i) => i),
         );
         // a bound link posts at once, with no cap
         expect(page.Publisher.emit("app.n", 101)).toBe(true);
      });
   });

   describe("a token request", () => {
      it("is never posted on an unbound link, and a 401 behind one fails when no bind comes", async () => {
         const page = boot();
         page.hello();
         page.replies.push(unauthorized);
         const query = page.Publisher.query("m.malloy", "run: x");
         const failed = query.then(
            () => null,
            (e: Json) => e,
         );
         await page.clock.advance(5000);
         expect(page.fetched).toHaveLength(1);
         await page.clock.advance(9999);
         expect(page.postedOfType("auth.token.request")).toEqual([]);
         await page.clock.advance(1);
         expect(((await failed) as Json).status).toBe(401);
         expect(page.postedOfType("auth.token.request")).toEqual([]);
      });

      it("is asked once, on the new link, by a 401 during a remount whose bind brings no token, and the answer retries it", async () => {
         const page = await boundPage();
         const second = page.hello({ hostId: "h2" });
         page.replies.push(unauthorized, rowsResult(1));
         const query = page.Publisher.query("m.malloy", "run: x");
         await flush();
         expect(page.fetched).toHaveLength(1);
         expect(page.postedOfType("auth.token.request")).toEqual([]);
         await page.bind(second, {});
         const asks = page.postedOfType("auth.token.request");
         expect(asks.map((p) => p.port)).toEqual([2]);
         await page.toPage(
            envelope("auth.token.request", {
               id: asks[0].msg.id,
               reply: true,
               payload: { token: "tok-2" },
            }),
            second,
         );
         await query;
         expect(page.fetched).toHaveLength(2);
         expect(page.fetched[1].init.headers.Authorization).toBe(
            "Bearer tok-2",
         );
         expect(page.postedOfType("auth.token.request")).toHaveLength(1);
      });

      it("waits 10 s from its re-post on the new link, not from the first post, when a remount binds late in that wait", async () => {
         const page = await boundPage();
         page.replies.push(unauthorized);
         const query = page.Publisher.query("m.malloy", "run: x");
         const failed = query.then(
            () => null,
            (e: Json) => e,
         );
         await flush();
         expect(page.postedOfType("auth.token.request")).toHaveLength(1);
         const second = page.hello({ hostId: "h2" });
         await page.clock.advance(8000);
         await page.bind(second, {});
         expect(
            page.postedOfType("auth.token.request").map((p) => p.port),
         ).toEqual([1, 2]);
         let settled = false;
         void failed.then(() => (settled = true));
         await page.clock.advance(9999); // 10 s after the first post has passed
         expect(settled).toBe(false);
         await page.clock.advance(1);
         expect(((await failed) as Json).status).toBe(401);
      });

      it("is posted again on the new link when the first request's 10 s ran out before the remount bound, and the old timer cannot end it", async () => {
         const page = await boundPage();
         page.replies.push(unauthorized, rowsResult(1));
         const query = page.Publisher.query("m.malloy", "run: x");
         await flush();
         expect(page.postedOfType("auth.token.request")).toHaveLength(1);
         const second = page.hello({ hostId: "h2" });
         await page.clock.advance(11000); // the old request's 10 s have passed
         await page.bind(second, {});
         const asks = page.postedOfType("auth.token.request");
         expect(asks.map((p) => p.port)).toEqual([1, 2]);
         await page.toPage(
            envelope("auth.token.request", {
               id: asks[1].msg.id,
               reply: true,
               payload: { token: "tok-2" },
            }),
            second,
         );
         await query;
         expect(page.fetched).toHaveLength(2);
         expect(page.fetched[1].init.headers.Authorization).toBe(
            "Bearer tok-2",
         );
      });

      it("gives up when the link that replaced the asked one is lost, 15 s from its proof, and not before", async () => {
         const page = await boundPage();
         page.replies.push(unauthorized);
         const query = page.Publisher.query("m.malloy", "run: x");
         const failed = query.then(
            () => null,
            (e: Json) => e,
         );
         await flush();
         page.hello({ hostId: "h2" });
         let settled = false;
         void failed.then(() => (settled = true));
         await page.clock.advance(14999);
         expect(settled).toBe(false);
         await page.clock.advance(1);
         expect(((await failed) as Json).status).toBe(401);
         expect(page.clock.pending()).toBe(0);
      });

      it("is not asked when a 401 during a remount gets a newer token with the bind", async () => {
         const page = await boundPage();
         const second = page.hello({ hostId: "h2" });
         page.replies.push(unauthorized, rowsResult(1));
         const query = page.Publisher.query("m.malloy", "run: x");
         await flush();
         await page.bind(second, { token: "tok-2" });
         await query;
         expect(page.fetched[1].init.headers.Authorization).toBe(
            "Bearer tok-2",
         );
         expect(page.postedOfType("auth.token.request")).toEqual([]);
      });
   });
});

describe("query wire format", () => {
   it("leaves an untouched page's request body exactly as before", async () => {
      const page = boot({
         context: null,
         url: `${PAGE}/environments/env1/packages/pkg1/index.html`,
      });
      await page.Publisher.query("m.malloy", "run: x");
      await page.Publisher.queryFull("m.malloy", undefined, {
         sourceName: "s",
         queryName: "q",
      });
      expect(page.fetched[0].init.body).toBe(
         '{"compactJson":true,"query":"run: x"}',
      );
      expect(page.fetched[1].init.body).toBe(
         '{"compactJson":false,"sourceName":"s","queryName":"q"}',
      );
      expect(Object.keys(JSON.parse(page.fetched[0].init.body))).not.toContain(
         "givens",
      );
   });

   it("keeps the body of a context-pinned untouched page free of givens", async () => {
      const page = bootPlain();
      await page.Publisher.query("m.malloy", "run: x");
      expect(page.fetched[0].init.body).toBe(
         '{"compactJson":true,"query":"run: x","versionId":"1.0.3"}',
      );
   });

   it("merges store givens under opts.givens", async () => {
      const page = bootPlain();
      await page.Publisher.query("m.malloy", "run: x", { givens: { only: 1 } });
      expect(JSON.parse(page.fetched[0].init.body).givens).toEqual({ only: 1 });

      page.Publisher.setGivens({ a: 1, b: 1 });
      await page.Publisher.query("m.malloy", "run: x");
      expect(JSON.parse(page.fetched[1].init.body).givens).toEqual({
         a: 1,
         b: 1,
      });
      await page.Publisher.query("m.malloy", "run: x", {
         givens: { b: 2, c: 3 },
      });
      expect(JSON.parse(page.fetched[2].init.body).givens).toEqual({
         a: 1,
         b: 2,
         c: 3,
      });
   });
});

describe("request options", () => {
   const original = () => ({
      sourceName: "orders",
      queryName: "by_region",
      filterParams: { region: "EMEA" },
      bypassFilters: true,
      givens: { year: 2024 },
      versionId: "1.0.1",
      meta: {} as Json,
   });
   const reuse = (opts: Json) => {
      opts.givens.year = 1999;
      opts.givens.extra = true;
      opts.filterParams.region = "APAC";
      opts.filterParams.extra = true;
      opts.sourceName = "other";
      opts.queryName = "other";
      opts.filterParams = { region: "APAC" };
      opts.bypassFilters = false;
      opts.givens = { year: 1999 };
      opts.versionId = "9.9.9";
      opts.meta = {};
   };

   for (const [name, make] of [
      ["no bus to wait for", () => bootPlain()],
      ["a bus whose bind has not come", () => boot()],
   ] as const) {
      it(`are read when the call is made, not after the wait for the bind: ${name}`, async () => {
         const page = make();
         const h = name.startsWith("a bus") ? page.hello() : null;
         const opts = original();
         const first = opts.meta;
         const done = page.Publisher.query("m.malloy", "run: x", opts);
         reuse(opts);
         if (h) await page.bind(h);
         await done;
         expect(JSON.parse(page.fetched.at(-1)!.init.body)).toEqual({
            compactJson: true,
            query: "run: x",
            sourceName: "orders",
            queryName: "by_region",
            filterParams: { region: "EMEA" },
            bypassFilters: true,
            givens: { year: 2024 },
            versionId: "1.0.1",
         });
         expect(first.versionId).toBe("1.0.1");
         expect(opts.meta).toEqual({});
      });
   }

   it("keep a key set to undefined in opts.givens, which hides the held given for that query and is left out of the request", async () => {
      for (const [name, make] of [
         ["no bus to wait for", () => bootPlain()],
         ["a bus whose bind has not come", () => boot()],
      ] as const) {
         const page = make();
         const h = name.startsWith("a bus") ? page.hello() : null;
         page.Publisher.setGivens({ region: "EMEA", year: 2024 });
         const done = page.Publisher.query("m.malloy", "run: x", {
            givens: { region: undefined },
         });
         if (h) await page.bind(h);
         await done;
         expect([
            name,
            JSON.parse(page.fetched.at(-1)!.init.body).givens,
         ]).toEqual([name, { year: 2024 }]);
         if (h) {
            const ran = page.postedOfType("query.ran").at(-1)!.msg.payload;
            expect(Object.keys(ran.givens)).toEqual(["year"]);
         }
      }
   });

   it("drop a function or a symbol in opts.givens as a copy through JSON does, so it hides nothing the page holds", async () => {
      const page = bootPlain();
      page.Publisher.setGivens({ region: "EMEA", year: 2024 });
      await page.Publisher.query("m.malloy", "run: x", {
         givens: { region: () => "no", tag: Symbol("x"), year: 2025 },
      });
      expect(JSON.parse(page.fetched.at(-1)!.init.body).givens).toEqual({
         region: "EMEA",
         year: 2025,
      });
   });

   it("keep a key named __proto__ as an own given, through the copy and the merge", async () => {
      const page = bootPlain();
      page.Publisher.setGivens({ year: 2024 });
      const own = JSON.parse('{"__proto__": {"x": 1}, "region": "EMEA"}');
      await page.Publisher.query("m.malloy", "run: x", { givens: own });
      const body = page.fetched.at(-1)!.init.body as string;
      const sent = JSON.parse(body).givens;
      expect(Object.keys(sent).sort()).toEqual(["__proto__", "region", "year"]);
      expect(Object.getOwnPropertyDescriptor(sent, "__proto__")!.value).toEqual(
         {
            x: 1,
         },
      );
   });

   it("are read when a package read is made too: the version and the limit of model() and packageResource()", async () => {
      const page = boot();
      const h = page.hello();
      const opts: Json = { versionId: "1.0.1", limit: 5 };
      const model = page.Publisher.model("m.malloy", opts);
      const resource = page.Publisher.packageResource("build-plan", opts);
      opts.versionId = "9.9.9";
      opts.limit = 99;
      await page.bind(h);
      await Promise.all([model, resource]);
      expect(
         page.fetched.map((f) => f.url.replace(/^.*\/packages\/pkg1\//, "")),
      ).toEqual([
         "models/m.malloy?versionId=1.0.1&limit=5",
         "build-plan?versionId=1.0.1&limit=5",
      ]);
   });
});

describe("queries on a page whose host never binds", () => {
   it("hold nothing per query: they share one wait instead of racing two promises each", async () => {
      const page = boot();
      const race = spyOn(page.win.Promise, "race");
      const queries = Array.from({ length: 20 }, () =>
         page.Publisher.query("m.malloy", "run: x"),
      );
      await page.clock.advance(5000);
      await Promise.all(queries);
      expect(page.fetched).toHaveLength(20);
      expect(race).not.toHaveBeenCalled();
   });
});

describe("held givens", () => {
   it("ride only a query on the page's own package, and opts.givens always do", async () => {
      const page = bootPlain();
      page.Publisher.setGivens({ region: "EMEA" });
      await page.Publisher.query("m.malloy", "run: x", { package: "other" });
      expect(page.fetched[0].init.body).not.toContain("givens");
      await page.Publisher.query("m.malloy", "run: x", {
         package: "other",
         givens: { year: 1 },
      });
      expect(JSON.parse(page.fetched[1].init.body).givens).toEqual({ year: 1 });
      await page.Publisher.query("m.malloy", "run: x", {
         environment: "elsewhere",
      });
      expect(page.fetched[2].init.body).not.toContain("givens");
      await page.Publisher.query("m.malloy", "run: x");
      expect(JSON.parse(page.fetched[3].init.body).givens).toEqual({
         region: "EMEA",
      });
   });
});

describe("held givens on a page with no package", () => {
   it("warns once that they are not sent, and still sends opts.givens", async () => {
      const page = boot({ context: null, url: `${PAGE}/standalone.html` });
      const warn = spyOn(page.win.console, "warn").mockImplementation(() => {});
      page.Publisher.setGivens({ region: "EMEA" });
      page.Publisher.setGivens({ region: "APAC" });
      const warnings = warn.mock.calls.map((c) => String(c[0]));
      warn.mockRestore();
      expect(warnings).toHaveLength(1);
      expect(warnings[0]).toContain("opts.givens");
      await page.Publisher.query("m.malloy", "run: x", {
         environment: "e",
         package: "p",
      });
      expect(page.fetched[0].init.body).not.toContain("givens");
      await page.Publisher.query("m.malloy", "run: x", {
         environment: "e",
         package: "p",
         givens: { region: "APAC" },
      });
      expect(JSON.parse(page.fetched[1].init.body).givens).toEqual({
         region: "APAC",
      });
   });

   it("does not warn when the page names its package, or when the store does not change", () => {
      const named = boot();
      const unchanged = boot({ context: null, url: `${PAGE}/standalone.html` });
      const warn = spyOn(named.win.console, "warn").mockImplementation(
         () => {},
      );
      const quiet = spyOn(unchanged.win.console, "warn").mockImplementation(
         () => {},
      );
      named.Publisher.setGivens({ a: 1 });
      unchanged.Publisher.setGivens({});
      expect(warn).not.toHaveBeenCalled();
      expect(quiet).not.toHaveBeenCalled();
   });
});

describe("query.ran", () => {
   it("reports what ran once bound, under the field names of the contract", async () => {
      const page = await boundPage();
      page.Publisher.setGivens({ region: "EMEA" });
      page.posted.length = 0;
      page.replies.push(rowsResult(3));
      const longQuery = "q".repeat(3000);
      await page.Publisher.query("m.malloy", longQuery, {
         sourceName: "orders",
         queryName: "by_region",
      });
      const ran = page.postedOfType("query.ran");
      expect(ran).toHaveLength(1);
      expect(ran[0].port).toBe(1);
      const { payload } = ran[0].msg;
      expect(payload.query).toBe("q".repeat(2000));
      expect(typeof payload.elapsedMs).toBe("number");
      expect(payload.elapsedMs).toBeGreaterThanOrEqual(0);
      expect({ ...payload, query: undefined, elapsedMs: undefined }).toEqual({
         environment: "env1",
         package: "pkg1",
         modelPath: "m.malloy",
         sourceName: "orders",
         queryName: "by_region",
         givens: { region: "EMEA" },
         versionId: "1.0.3",
         rowCount: 3,
      });
      expect(Object.keys(payload).sort()).toEqual([
         "elapsedMs",
         "environment",
         "givens",
         "modelPath",
         "package",
         "query",
         "queryName",
         "rowCount",
         "sourceName",
         "versionId",
      ]);
   });

   it("names the package and environment the query was aimed at", async () => {
      const page = await boundPage();
      await page.Publisher.query("m.malloy", "run: x", {
         environment: "elsewhere",
         package: "other",
      });
      const { payload } = page.postedOfType("query.ran")[0].msg;
      expect(payload.environment).toBe("elsewhere");
      expect(payload.package).toBe("other");
      expect(payload.versionId).toBeNull();
   });

   it("omits absent fields, counts a full result's rows, and uses null for unknown shapes", async () => {
      const page = await boundPage({
         context: { ...CONTEXT, versionId: null },
      });
      page.replies.push(
         {
            body: {
               result: JSON.stringify({ data: { array_value: [{}, {}] } }),
            },
         },
         { body: { result: JSON.stringify({ something: "else" }) } },
      );
      await page.Publisher.queryFull("m.malloy", "run: x");
      await page.Publisher.queryFull("m.malloy", undefined, { queryName: "q" });
      const [first, second] = page
         .postedOfType("query.ran")
         .map((p) => p.msg.payload);
      expect(first.rowCount).toBe(2);
      expect(first.versionId).toBeNull();
      expect(first.givens).toEqual({});
      expect("sourceName" in first).toBe(false);
      expect("queryName" in first).toBe(false);
      expect(second.rowCount).toBeNull();
      expect("query" in second).toBe(false);
   });

   it("sends nothing when unbound or when the query fails", async () => {
      const page = boot();
      const unbound = page.Publisher.query("m.malloy", "run: x");
      await page.clock.advance(5000);
      await unbound;
      expect(page.postedOfType("query.ran")).toEqual([]);

      const h = page.hello();
      await page.bind(h, {});
      page.posted.length = 0;
      page.replies.push({ status: 500, body: { message: "x" } });
      await expect(
         page.Publisher.query("m.malloy", "run: x"),
      ).rejects.toThrow();
      expect(page.postedOfType("query.ran")).toEqual([]);
   });
});

describe("auth over the bus", () => {
   const unauthorized = { status: 401, body: { message: "no token" } };

   const tokenReply = (page: Boot, id: string, extra: Json) =>
      page.toPage(
         envelope("auth.token.request", { id, reply: true, ...extra }),
      );
   const askedId = (page: Boot) =>
      page.postedOfType("auth.token.request")[0].msg.id;

   it("asks for a token on a 401, on the port, waits for the reply, and retries once with it", async () => {
      const page = await boundPage();
      page.replies.push(unauthorized, rowsResult(1));
      const pending = page.Publisher.query("m.malloy", "run: x");
      await flush();
      expect(page.fetched).toHaveLength(1);
      const asks = page.postedOfType("auth.token.request");
      expect(asks).toHaveLength(1);
      expect(asks[0].port).toBe(1);
      expect(asks[0].msg.payload).toBeUndefined();
      await tokenReply(page, asks[0].msg.id, { payload: { token: "tok-r" } });
      expect(await pending).toEqual([{ i: 0 }]);
      expect(page.fetched).toHaveLength(2);
      expect(page.fetched[1].init.headers.Authorization).toBe("Bearer tok-r");
      expect(page.fetched[0].init.headers.Authorization).toBeUndefined();
      expect(page.clock.pending()).toBe(0); // the wait timer was cleared
   });

   it("fails at once, with the 401, when the host answers the request with an error", async () => {
      const page = await boundPage();
      page.replies.push(unauthorized);
      const settled = page.Publisher.query("m.malloy", "run: x").catch(
         (e: Json) => e,
      );
      await flush();
      const first = askedId(page);
      await tokenReply(page, first, {
         error: { code: "unhandled", message: "No handler" },
      });
      const err = await settled;
      expect(err.status).toBe(401);
      expect(page.fetched).toHaveLength(1);
      expect(page.clock.pending()).toBe(0); // no 10 s wait left behind
      // a later 401 asks again, with a new request id
      page.replies.push(unauthorized);
      page.Publisher.query("m.malloy", "run: x").catch(() => {});
      await flush();
      const ids = page.postedOfType("auth.token.request").map((p) => p.msg.id);
      expect(ids).toHaveLength(2);
      expect(ids[1]).not.toBe(ids[0]);
   });

   it("fails at once on a reply with no usable token, and ignores a reply for another id or after the wait", async () => {
      const page = await boundPage();
      page.replies.push(unauthorized);
      const settled = page.Publisher.query("m.malloy", "run: x").catch(
         (e: Json) => e,
      );
      await flush();
      const id = askedId(page);
      await tokenReply(page, "other", { payload: { token: "nope" } }); // not ours
      expect(page.clock.pending()).toBe(1);
      await tokenReply(page, id, { payload: { token: 5 } });
      expect((await settled).status).toBe(401);
      await tokenReply(page, id, { payload: { token: "late" } }); // the wait is over
      page.replies.push(rowsResult(1));
      await page.Publisher.query("m.malloy", "run: x");
      expect(page.fetched.at(-1)!.init.headers.Authorization).toBeUndefined();
   });

   it("retries at once, asking nothing, when a newer token arrived while the request was in flight", async () => {
      const page = await boundPage();
      let calls = 0;
      page.win.fetch = async (url: string, init: Json) => {
         page.fetched.push({ url, init });
         if (++calls === 1) {
            page.Publisher.setToken("tok-new"); // the bind landed meanwhile
            return fetchResponse(unauthorized);
         }
         return fetchResponse(rowsResult(1));
      };
      expect(await page.Publisher.query("m.malloy", "run: x")).toEqual([
         { i: 0 },
      ]);
      expect(page.fetched).toHaveLength(2);
      expect(page.fetched[1].init.headers.Authorization).toBe("Bearer tok-new");
      expect(page.postedOfType("auth.token.request")).toEqual([]);
      expect(page.clock.pending()).toBe(0);
   });

   it("does not retry when the host answers with the token that got the 401", async () => {
      const page = boot();
      await page.bind(page.hello(), { token: "tok-1" });
      page.posted.length = 0;
      page.replies.push(unauthorized, rowsResult(1));
      const settled = page.Publisher.query("m.malloy", "run: x").catch(
         (e: Json) => e,
      );
      await flush();
      await tokenReply(page, askedId(page), { payload: { token: "tok-1" } });
      expect((await settled).status).toBe(401);
      expect(
         page.fetched.map((f: Json) => f.init.headers.Authorization),
      ).toEqual(["Bearer tok-1"]);
   });

   it("shares one token request across concurrent 401s", async () => {
      const page = await boundPage();
      page.replies.push(
         unauthorized,
         unauthorized,
         rowsResult(1),
         rowsResult(2),
      );
      const a = page.Publisher.query("m.malloy", "run: a");
      const b = page.Publisher.query("m.malloy", "run: b");
      await flush();
      expect(page.postedOfType("auth.token.request")).toHaveLength(1);
      await tokenReply(page, askedId(page), { payload: { token: "tok-1" } });
      await Promise.all([a, b]);
      expect(page.fetched).toHaveLength(4);
      expect(page.postedOfType("auth.token.request")).toHaveLength(1);
   });

   it("never retries a retry", async () => {
      const page = await boundPage();
      page.replies.push(unauthorized, unauthorized);
      const settled = page.Publisher.query("m.malloy", "run: x").catch(
         (e: Json) => e,
      );
      await flush();
      await tokenReply(page, askedId(page), { payload: { token: "tok-1" } });
      const err = await settled;
      expect(err.status).toBe(401);
      expect(page.fetched).toHaveLength(2);
      expect(page.postedOfType("auth.token.request")).toHaveLength(1);
   });

   it("asks the host of a link that replaced the one it asked, with the same request id, when that bind brings no token", async () => {
      const page = boot();
      await page.bind(page.hello(), { token: "tok-1" });
      page.replies.push(unauthorized, rowsResult(1));
      const pending = page.Publisher.query("m.malloy", "run: x");
      await flush();
      const id = askedId(page);
      const second = page.hello({ hostId: "h2" });
      await page.bind(second, {});
      expect(
         page.postedOfType("auth.token.request").map((p) => [p.port, p.msg.id]),
      ).toEqual([
         [1, id],
         [2, id],
      ]);
      await page.toPage(
         envelope("auth.token.request", {
            id,
            reply: true,
            payload: { token: "tok-2" },
         }),
         second,
      );
      expect(await pending).toEqual([{ i: 0 }]);
      expect(page.fetched.at(-1)!.init.headers.Authorization).toBe(
         "Bearer tok-2",
      );
   });

   it("gives up with the original 401 after 10 s", async () => {
      const page = await boundPage();
      page.replies.push(unauthorized);
      const settled = page.Publisher.query("m.malloy", "run: x").catch(
         (e: Json) => e,
      );
      await flush();
      await page.clock.advance(9999);
      expect(page.fetched).toHaveLength(1);
      await page.clock.advance(1);
      const err = await settled;
      expect(err.status).toBe(401);
      expect(err.message).toBe("Publisher.query: no token");
      expect(page.fetched).toHaveLength(1);
      // a later 401 asks again
      page.replies.push(unauthorized);
      page.Publisher.query("m.malloy", "run: x").catch(() => {});
      await flush();
      expect(page.postedOfType("auth.token.request")).toHaveLength(2);
   });

   it("waits for an outstanding proof's reply after a 401, then retries once with the token it brings", async () => {
      const page = boot();
      const h = page.hello();
      page.replies.push(unauthorized, rowsResult(1));
      const pending = page.Publisher.query("m.malloy", "run: x");
      await flush();
      await page.clock.advance(5000); // the bind wait is over, the proof still unanswered
      expect(page.fetched).toHaveLength(1);
      await page.clock.advance(2000);
      expect(page.fetched).toHaveLength(1);
      await page.bind(h, { token: "tok-late" });
      expect(await pending).toEqual([{ i: 0 }]);
      expect(page.fetched[1].init.headers.Authorization).toBe(
         "Bearer tok-late",
      );
      expect(page.postedOfType("auth.token.request")).toEqual([]);
      expect(page.clock.pending()).toBe(0);
   });

   it("builds the retry's body again, so the givens a late bind brings ride it with the token, and query.ran reports the attempt that ran", async () => {
      const page = boot();
      page.Publisher.onGivensChange(() => {});
      const h = page.hello();
      page.replies.push(unauthorized, rowsResult(1));
      const pending = page.Publisher.query("m.malloy", "run: x");
      await flush();
      await page.clock.advance(5000); // the bind wait is over: the first attempt goes out on the page's defaults
      expect(page.fetched).toHaveLength(1);
      expect(JSON.parse(page.fetched[0].init.body).givens).toBeUndefined();
      await page.bind(h, { token: "tok-late", givens: { region: "EMEA" } });
      expect(await pending).toEqual([{ i: 0 }]);
      expect(page.fetched[1].init.headers.Authorization).toBe(
         "Bearer tok-late",
      );
      expect(JSON.parse(page.fetched[1].init.body).givens).toEqual({
         region: "EMEA",
      });
      expect(page.postedOfType("query.ran")[0].msg.payload.givens).toEqual({
         region: "EMEA",
      });
   });

   it("asks the host for a token, rather than retry with the one that got the 401, when the reply to the outstanding proof brings none", async () => {
      const page = boot();
      const h = page.hello();
      page.replies.push(unauthorized, rowsResult(1));
      const pending = page.Publisher.query("m.malloy", "run: x");
      await flush();
      await page.clock.advance(5000); // the bind wait is over, the proof still unanswered
      expect(page.fetched).toHaveLength(1);
      await page.bind(h, {}); // a cookie host, or one with no token yet
      expect(page.fetched).toHaveLength(1);
      const asks = page.postedOfType("auth.token.request");
      expect(asks).toHaveLength(1);
      await tokenReply(page, asks[0].msg.id, { payload: { token: "tok-r" } });
      expect(await pending).toEqual([{ i: 0 }]);
      expect(page.fetched).toHaveLength(2);
      expect(page.fetched[1].init.headers.Authorization).toBe("Bearer tok-r");
      expect(page.clock.pending()).toBe(0);
   });

   it("fails with the 401, and never retries with the token that got it, when the host has none after the proof's reply", async () => {
      const page = boot();
      const h = page.hello();
      page.replies.push(unauthorized);
      const settled = page.Publisher.query("m.malloy", "run: x").catch(
         (e: Json) => e,
      );
      await flush();
      await page.clock.advance(5000);
      await page.bind(h, {});
      await tokenReply(
         page,
         page.postedOfType("auth.token.request")[0].msg.id,
         {
            error: { code: "unhandled", message: "No handler" },
         },
      );
      expect((await settled).status).toBe(401);
      expect(page.fetched).toHaveLength(1);
      expect(page.clock.pending()).toBe(0);
   });

   it("throws at once on a page with no nonce, whatever the bus", async () => {
      for (const bound of [false, true]) {
         const page = boot({
            url: `${PAGE}/environments/env1/packages/pkg1/index.html`,
         });
         if (bound) page.hello();
         page.replies.push(unauthorized);
         const err = await page.Publisher.query("m.malloy", "run: x").catch(
            (e: Json) => e,
         );
         expect(err.status).toBe(401);
         expect(page.fetched).toHaveLength(1);
         expect(page.posted).toEqual([]);
         expect(page.clock.pending()).toBe(0);
      }
   });

   it("throws at once on a page whose context names no host (no bus to bind)", async () => {
      const page = boot({ context: { ...CONTEXT, hostOrigins: [] } });
      page.replies.push(unauthorized);
      const err = await page.Publisher.query("m.malloy", "run: x").catch(
         (e: Json) => e,
      );
      expect(err.status).toBe(401);
      expect(page.posted).toEqual([]);
      expect(page.clock.pending()).toBe(0);
   });

   it("gives up with the 401, sending nothing, when no host binds within 5 s", async () => {
      const page = boot();
      page.replies.push(unauthorized);
      const settled = page.Publisher.query("m.malloy", "run: x").catch(
         (e: Json) => e,
      );
      await flush();
      await page.clock.advance(4999);
      expect(page.fetched).toHaveLength(0);
      let early = false;
      settled.then(() => (early = true));
      await flush();
      expect(early).toBe(false);
      await page.clock.advance(1);
      expect((await settled).status).toBe(401);
      expect(page.fetched).toHaveLength(1);
      expect(page.posted).toEqual([]);
      expect(page.clock.pending()).toBe(0);
      // a host that binds later is not held against the next query
      const h = page.hello();
      await page.bind(h, {});
      page.replies.push(unauthorized);
      page.Publisher.query("m.malloy", "run: x").catch(() => {});
      await flush();
      expect(page.postedOfType("auth.token.request")).toHaveLength(1);
   });

   it("covers model() and packageResource() with the same 401 handling", async () => {
      const page = await boundPage();
      page.replies.push(unauthorized, { body: { name: "m" } });
      const model = page.Publisher.model("m.malloy");
      await flush();
      await tokenReply(page, askedId(page), { payload: { token: "tok-m" } });
      expect(await model).toEqual({ name: "m" });
      expect(page.fetched[1].init.headers.Authorization).toBe("Bearer tok-m");
   });

   it("takes a token from the bind and from a token reply, and an auth.token event is not one", async () => {
      const page = await boundPage();
      await page.toPage(
         envelope("auth.token", { id: "r1", payload: { token: "tok-2" } }),
      );
      await page.toPage(
         envelope("auth.token", { payload: { token: "tok-3" } }),
      );
      const replies = page.posted.filter((p) => p.msg.reply);
      expect(replies).toHaveLength(1);
      expect(replies[0].msg.error.code).toBe("unhandled");
      await page.Publisher.query("m.malloy", "run: x");
      expect(page.fetched[0].init.headers.Authorization).toBeUndefined();
   });

   it("does not advertise auth.token in handles", () => {
      const page = boot();
      page.hello();
      expect(page.posted[0].msg.payload.handles).toEqual([]);
   });
});

describe("version.unavailable", () => {
   for (const reason of ["VERSION_NOT_FOUND", "VERSION_ARCHIVED"]) {
      it(`emits once when the page's own version answers ${reason}`, async () => {
         const page = await boundPage();
         const status = reason === "VERSION_ARCHIVED" ? 410 : 404;
         page.replies.push(
            { status, body: { message: "gone", reason } },
            { status, body: { message: "gone", reason } },
         );
         const err = await page.Publisher.query("m.malloy", "run: x").catch(
            (e: Json) => e,
         );
         expect(err.status).toBe(status);
         expect(err.response.reason).toBe(reason);
         await expect(
            page.Publisher.query("m.malloy", "run: x"),
         ).rejects.toThrow();
         const sent = page.postedOfType("version.unavailable");
         expect(sent).toHaveLength(1);
         expect(sent[0].msg.payload).toEqual({ versionId: "1.0.3", reason });
      });
   }

   it("ignores failures without a version reason, and a version that is not the page's own", async () => {
      const page = await boundPage();
      const gone = {
         status: 404,
         body: { message: "x", reason: "VERSION_NOT_FOUND" },
      };
      page.replies.push(
         { status: 404, body: { message: "no model" } },
         { status: 400, body: { message: "x", reason: "VERSION_ID_INVALID" } },
         gone, // another package, at the very version the page is pinned to
         gone, // the page's own package, at a version the query named itself
      );
      await page.Publisher.query("m.malloy", "run: x").catch(() => {});
      await page.Publisher.query("m.malloy", "run: x").catch(() => {});
      await page.Publisher.query("m.malloy", "run: x", {
         package: "other",
         versionId: "1.0.3",
      }).catch(() => {});
      await page.Publisher.query("m.malloy", "run: x", {
         versionId: "9.9.9",
      }).catch(() => {});
      expect(page.fetched).toHaveLength(4);
      expect(page.postedOfType("version.unavailable")).toEqual([]);
   });

   it("keys on the reason, not the status", async () => {
      const page = await boundPage();
      page.replies.push({
         status: 500,
         body: { message: "x", reason: "VERSION_NOT_FOUND" },
      });
      await page.Publisher.query("m.malloy", "run: x").catch(() => {});
      expect(page.postedOfType("version.unavailable")).toHaveLength(1);
   });

   it("does not consume the once while unbound", async () => {
      const page = boot();
      const gone = {
         status: 404,
         body: { message: "gone", reason: "VERSION_NOT_FOUND" },
      };
      page.replies.push(gone, gone);
      const first = page.Publisher.query("m.malloy", "run: x").catch(() => {});
      await page.clock.advance(5000);
      await first;
      expect(page.postedOfType("version.unavailable")).toEqual([]);
      const h = page.hello();
      await page.bind(h, {});
      await page.Publisher.query("m.malloy", "run: x").catch(() => {});
      expect(page.postedOfType("version.unavailable")).toHaveLength(1);
   });

   it("sends version.unavailable once again when the queued one was dropped with the link's wait, and a later bind brings a query that hits it", async () => {
      const page = boot();
      const gone = {
         status: 404,
         body: { message: "gone", reason: "VERSION_NOT_FOUND" },
      };
      page.replies.push(gone, gone);
      const h = page.hello();
      const first = page.Publisher.query("m.malloy", "run: x").catch(() => {});
      await page.clock.advance(5000);
      await first; // the event is queued behind the link's bind
      await page.clock.advance(10000); // the link's 15 s run out: the queue is dropped
      await page.bind(h, {}); // a late bind still binds
      expect(page.postedOfType("version.unavailable")).toEqual([]);
      await page.Publisher.query("m.malloy", "run: x").catch(() => {});
      expect(page.postedOfType("version.unavailable")).toHaveLength(1);
   });

   it("throws as before, and sends nothing, on a page with no context (bus off)", async () => {
      const page = boot({
         context: null,
         url: `${PAGE}/environments/env1/packages/pkg1/index.html?versionId=2.0.0`,
      });
      page.replies.push(
         { body: { versionId: "2.0.0" } },
         {
            status: 404,
            body: { message: "gone", reason: "VERSION_NOT_FOUND" },
         },
      );
      const err = await page.Publisher.query("m.malloy", "run: x").catch(
         (e: Json) => e,
      );
      expect(err.status).toBe(404);
      expect(page.posted).toEqual([]);
   });
});

describe("legacy resize", () => {
   function withInk(page: Boot) {
      const div = page.win.document.createElement("div");
      div.getBoundingClientRect = () => ({ bottom: 120 });
      page.win.document.body.appendChild(div);
      page.win.dispatchEvent(new page.win.Event("load"));
   }

   it("keeps the legacy message and targets * until the host has said hello", () => {
      const page = boot();
      const resize = page.resizes;
      expect(resize).toHaveLength(1);
      expect(resize[0].targetOrigin).toBe("*");
      expect(Object.keys(resize[0].msg).sort()).toEqual(["height", "type"]);
   });

   it("targets the bound origin once bound", async () => {
      const page = await boundPage();
      page.resizes.length = 0;
      withInk(page);
      const resize = page.resizes;
      expect(resize).toHaveLength(1);
      expect(resize[0].msg).toEqual({ type: "publisher:resize", height: 120 });
      expect(resize[0].targetOrigin).toBe(HOST);
   });

   it("still posts to * from a page with no bus (no hostOrigins)", () => {
      const page = boot({ context: { ...CONTEXT, hostOrigins: [] } });
      const resize = page.resizes;
      expect(resize).toHaveLength(1);
      expect(resize[0].targetOrigin).toBe("*");
   });
});

describe("Publisher.embed (host side)", () => {
   const SRC = "https://app.example.com/environments/e/packages/p/index.html";
   const APP = "https://app.example.com";

   // The host, driven from the page's side of each channel it opens (see fakeFrame).
   function mount(page: Boot, options: Json = {}) {
      let nonce = "";
      const frame = fakeFrame(() => nonce);
      const handle = page.Publisher.embed("#slot", { src: SRC, ...options });
      Object.defineProperty(handle.iframe, "contentWindow", {
         value: frame.child,
      });
      nonce = /publisher-nonce=([0-9a-f]+)$/.exec(
         handle.iframe.getAttribute("src"),
      )![1];
      const fromChild = (
         data: Json,
         origin = APP,
         source: unknown = frame.child,
      ) =>
         page.win.dispatchEvent(
            new page.win.MessageEvent("message", { data, origin, source }),
         );
      return {
         ...frame,
         handle,
         nonce,
         fromChild,
         send: handle.send,
         on: handle.on,
         destroy: handle.destroy,
         load: () => handle.iframe.dispatchEvent(new page.win.Event("load")),
         offer: () => fromChild(envelope("offer")),
      };
   }
   const settle = async () => {
      await flush();
      await flush();
   };

   it("puts a random nonce in the fragment, merging with an existing fragment", () => {
      const page = bootHost();
      const a = mount(page);
      expect(a.handle.iframe.getAttribute("src")).toBe(
         `${SRC}#publisher-nonce=${a.nonce}`,
      );
      expect(a.nonce).toMatch(/^[0-9a-f]{32}$/);
      const b = mount(page, { src: `${SRC}#a=1&publisher-nonce=old&b=2` });
      expect(b.handle.iframe.getAttribute("src")).toBe(
         `${SRC}#a=1&b=2&publisher-nonce=${b.nonce}`,
      );
      const c = mount(page, { src: `${SRC}?x=1#sec` });
      expect(c.handle.iframe.getAttribute("src")).toBe(
         `${SRC}?x=1#sec&publisher-nonce=${c.nonce}`,
      );
      expect(new Set([a.nonce, b.nonce, c.nonce]).size).toBe(3);
   });

   it("keeps the deprecated token option as a query parameter, ahead of the fragment", () => {
      const page = bootHost();
      const m = mount(page, { token: "t k", src: `${SRC}#frag` });
      expect(m.handle.iframe.getAttribute("src")).toBe(
         `${SRC}?embed_token=t%20k#frag&publisher-nonce=${m.nonce}`,
      );
   });

   it("sandboxes with same-origin and has no isolate option", () => {
      const page = bootHost();
      for (const options of [{}, { isolate: true }]) {
         expect(
            mount(page, options).handle.iframe.getAttribute("sandbox"),
         ).toBe(
            "allow-scripts allow-same-origin allow-forms allow-downloads allow-popups",
         );
      }
   });

   it("refuses a src without an http(s) origin, so no post could need *", () => {
      const page = bootHost();
      expect(() =>
         page.Publisher.embed("#slot", { src: "data:text/html,hi" }),
      ).toThrow("http(s) origin");
   });

   it("refuses a src whose origin is not http or https (ftp, ws), and takes a blob URL of one that is", () => {
      const page = bootHost();
      for (const src of [
         "ftp://files.example.com/p",
         "ws://app.example.com/p",
      ]) {
         expect(() => page.Publisher.embed("#slot", { src })).toThrow(
            "http(s) origin",
         );
      }
      expect(() =>
         page.Publisher.embed("#slot", {
            src: "blob:https://app.example.com/0d5c1d2e",
         }).destroy(),
      ).not.toThrow();
   });

   it("resolves a relative src against the document's base URI, for the origin it posts to", () => {
      const page = bootHost();
      const base = page.win.document.createElement("base");
      base.setAttribute("href", "https://app.example.com/dir/");
      page.win.document.head.appendChild(base);
      const m = mount(page, { src: "environments/e/packages/p/index.html" });
      m.load();
      expect(m.transcript[0].targetOrigin).toBe(APP);
   });

   it("posts nothing at creation, and a hello on each load to the page's exact origin carrying one fresh port, never the nonce", async () => {
      const page = bootHost();
      const m = mount(page);
      expect(m.transcript).toEqual([]);
      m.load();
      expect(m.transcript).toEqual([
         {
            via: "window",
            targetOrigin: APP,
            protocol: "publisher",
            v: 1,
            type: "hello",
            payload: { host: expect.stringMatching(/^[0-9a-f]{32}$/), n: 1 },
            ports: 1,
         },
      ]);
      await page.clock.advance(10000);
      expect(m.transcript).toHaveLength(1);
      m.load();
      expect(m.transcript).toHaveLength(2);
      expect(m.ends).toHaveLength(2);
      expect(m.ends[0]).not.toBe(m.ends[1]);
   });

   it("logs a failed getToken and a reply it cannot send with console.error, naming the cause only on the host", async () => {
      const page = bootHost();
      const spy = spyOn(page.win.console, "error").mockImplementation(() => {});
      const m = mount(page, {
         getToken: () => {
            throw new Error("token endpoint said 500 for secret-42");
         },
      });
      m.handle.on("app.bad", () => () => {});
      m.load();
      m.proof();
      await settle();
      m.fromPage(undefined, envelope("auth.token.request", { id: "t1" }));
      m.fromPage(undefined, envelope("app.bad", { id: "r1", payload: {} }));
      await settle();
      const sent = JSON.stringify(m.transcript);
      expect(sent).toContain("getToken failed");
      expect(sent).not.toContain("secret-42");
      // happy-dom also logs that it does not load the iframe's page
      const logged = spy.mock.calls.filter((c) =>
         String(c[0]).startsWith("Publisher:"),
      );
      // The first is the bind's own token, the second the page's request after it.
      expect(logged.map((c) => String(c[0]))).toEqual([
         "Publisher: getToken failed",
         "Publisher: getToken failed",
         "Publisher: the reply to 'app.bad' failed",
      ]);
      expect((logged[0][1] as Error).message).toContain("secret-42");
      expect((logged[1][1] as Error).message).toContain("secret-42");
   });

   it("treats a token that is empty or not a string as a failed getToken: logged at the bind and at the request", async () => {
      for (const token of ["", 5, null]) {
         const page = bootHost();
         const spy = spyOn(page.win.console, "error").mockImplementation(
            () => {},
         );
         const m = mount(page, { getToken: (() => token) as never });
         m.load();
         m.proof();
         await settle();
         m.fromPage(undefined, envelope("auth.token.request", { id: "t1" }));
         await settle();
         expect(JSON.stringify(m.transcript)).toContain("getToken failed");
         const logged = spy.mock.calls.filter((c) =>
            String(c[0]).startsWith("Publisher:"),
         );
         expect(logged.map((c) => [token, String(c[0])])).toEqual([
            [token, "Publisher: getToken failed"],
            [token, "Publisher: getToken failed"],
         ]);
      }
   });

   it("never sends the nonce, an auth.token push or a ready, and targets the page's exact origin for every window post", async () => {
      const page = bootHost();
      const m = mount(page, { getToken: () => "tok" });
      m.handle.on("app.ask", () => 1);
      m.load();
      m.proof({ handles: ["givens.set"] });
      const sent = m.handle.send("app.ping");
      m.fromPage(undefined, envelope("auth.token.request", { id: "p0" }));
      m.fromPage(undefined, envelope("app.ask", { id: "p1" }));
      m.fromPage(undefined, envelope("nobody.ask", { id: "p2" }));
      await settle();
      const types = new Set(m.transcript.map((t) => t.type));
      for (const t of [
         "hello",
         "app.ping",
         "auth.token.request",
         "app.ask",
         "nobody.ask",
      ]) {
         expect(types.has(t)).toBe(true);
      }
      expect(types.has("auth.token")).toBe(false);
      expect(types.has("ready")).toBe(false);
      expect(JSON.stringify(m.transcript)).not.toContain(m.nonce);
      for (const t of m.transcript.filter((x) => x.via === "window")) {
         expect(t.targetOrigin).toBe(APP);
      }
      m.handle.destroy();
      await sent.catch(() => {});
   });

   it("calls getToken as a method of the options it was given", async () => {
      const page = bootHost();
      const seen: unknown[] = [];
      const m = mount(page, {
         marker: "mine",
         getToken(this: Json) {
            seen.push(this.marker);
            return "tok";
         },
      });
      m.load();
      m.proof();
      await settle();
      expect(seen).toEqual(["mine"]);
   });

   it("hands the page's events to on() listeners, with unknown fields intact, until they unsubscribe", async () => {
      const page = bootHost();
      const m = mount(page);
      const seen: Json[] = [];
      const off = m.handle.on("query.ran", (p: Json) => seen.push(plain(p)));
      m.handle.on("app.ask", () => ({ ok: 1 }));
      m.load();
      m.proof();
      const ran = {
         environment: "e",
         package: "p",
         modelPath: "m",
         givens: {},
         versionId: null,
         rowCount: 2,
         elapsedMs: 3,
         future: true,
      };
      m.fromPage(undefined, envelope("query.ran", { payload: ran }));
      await settle();
      expect(seen).toEqual([ran]);
      off();
      m.fromPage(
         undefined,
         envelope("query.ran", { payload: { ...ran, rowCount: 3 } }),
      );
      await settle();
      expect(seen).toHaveLength(1);

      m.fromPage(undefined, envelope("app.ask", { id: "p1" }));
      await settle();
      expect(m.ofType("app.ask")).toEqual([
         expect.objectContaining({
            via: "p1",
            id: "p1",
            reply: true,
            payload: { ok: 1 },
         }),
      ]);
   });

   it("ignores whatever reaches the handler of a port it has since closed, whether it was a candidate or the link", async () => {
      const page = bootHost();
      let tokens = 0;
      const m = mount(page, { getToken: () => `t${++tokens}` });
      const seen: Json[] = [];
      m.handle.on("givens.changed", (p: Json) => seen.push(plain(p)));
      const proofOn = (n: number) =>
         envelope("hello", {
            id: "x",
            payload: { nonce: m.nonce, handles: [], n },
         });
      m.load();
      for (let i = 0; i < 4; i++) m.offer(); // the fifth hello closes the oldest, unproved, port
      // a browser would drop this; the host must not rely on that
      m.pageEnd("p1").peer!.onmessage!({ data: proofOn(1) });
      await settle();
      expect(tokens).toBe(0);
      expect(m.transcript.filter((t) => t.via === "p1")).toEqual([]);

      m.proof({ port: "p2" });
      await settle();
      m.load();
      m.proof(); // the sixth hello's page: the link moves, and the second port closes
      await settle();
      expect(tokens).toBe(2);
      m.pageEnd("p2").peer!.onmessage!({
         data: envelope("givens.changed", {
            payload: { givens: { stale: 1 } },
         }),
      });
      expect(seen).toEqual([]);
      m.fromPage(
         "p6",
         envelope("givens.changed", { payload: { givens: { a: 1 } } }),
      );
      await settle();
      expect(seen).toEqual([{ givens: { a: 1 } }]);
   });

   it("still applies the legacy resize message from the iframe only", () => {
      const page = bootHost();
      const m = mount(page);
      m.fromChild({ type: "publisher:resize", height: 321 });
      expect(m.handle.iframe.style.height).toBe("321px");
      m.fromChild({ type: "publisher:resize", height: 999 }, APP, {
         postMessage() {},
      });
      expect(m.handle.iframe.style.height).toBe("321px");
   });

   it("destroy() removes the frame, stops listening, closes its ports, and rejects pending sends", async () => {
      const page = bootHost();
      let tokens = 0;
      const m = mount(page, { getToken: () => String(++tokens) });
      m.load();
      const pending = m.handle.send("app.ping").catch((e: Json) => e);
      m.handle.destroy();
      expect((await pending).message).toContain("destroyed");
      expect(page.win.document.querySelector("#slot iframe")).toBeNull();
      expect(m.ends[0].peer!.closed).toBe(true);
      m.proof();
      await settle();
      expect(tokens).toBe(0);
      expect(page.clock.pending()).toBe(0);
      await expect(m.handle.send("app.again")).rejects.toThrow("destroyed");
   });

   it("destroy() takes its load and message listeners off", () => {
      const page = bootHost();
      const m = mount(page);
      const removed: string[] = [];
      const remove = m.handle.iframe.removeEventListener.bind(m.handle.iframe);
      m.handle.iframe.removeEventListener = (type: string, fn: Json) => {
         removed.push(type);
         remove(type, fn);
      };
      m.handle.destroy();
      expect(removed).toContain("load");
      m.load();
      m.offer();
      expect(m.transcript).toEqual([]);
   });

   it("requires opts.src and a matching element", () => {
      const page = bootHost();
      expect(() => page.Publisher.embed("#missing", { src: SRC })).toThrow();
      expect(() => page.Publisher.embed("#slot", {})).toThrow();
   });

   it("refuses a blank or whitespace-only src, which would resolve against the host's own URL and trust its origin", () => {
      const page = bootHost();
      for (const src of ["", "   ", "\n\t"]) {
         expect(() => page.Publisher.embed("#slot", { src })).toThrow(
            "opts.src is required, and not blank",
         );
      }
      expect(page.win.document.querySelector("#slot iframe")).toBeNull();
   });

   it("takes a URL object for src as it did before, and still refuses what is neither a string nor a URL", () => {
      const page = bootHost();
      const handle = page.Publisher.embed("#slot", {
         src: new URL(`${SRC}?x=1#route`),
         token: "t k",
      });
      expect(handle.iframe.src).toMatch(
         /^https:\/\/app\.example\.com\/environments\/e\/packages\/p\/index\.html\?x=1&embed_token=t%20k#route&publisher-nonce=[0-9a-f]{32}$/,
      );
      handle.destroy();
      for (const src of [null, {}, 5]) {
         expect(() => page.Publisher.embed("#slot", { src })).toThrow(
            "opts.src is required, and not blank",
         );
      }
   });

   describe("shared fixture with the SDK's createDataAppBridge", () => {
      const fixture = JSON.parse(
         fs.readFileSync(
            path.join(
               __dirname,
               "../../../sdk/src/utils/dataAppBus.fixture.json",
            ),
            "utf8",
         ),
      );

      it("is about the origin these tests mount at", () => {
         expect(fixture.appOrigin).toBe(APP);
      });

      describeBusFixture(fixture, () => {
         const page = bootHost();
         return {
            mount: (options) => mount(page, options),
            advance: (ms) => page.clock.advance(ms),
            settle,
         };
      });
   });
});

// The real page runtime and each real host, in two happy-dom windows joined the way a browser joins an iframe and its
// parent: a window post is a task that arrives stamped with its origin and source, and a transferred port arrives detached.
describe("the page runtime wired to each host, through the fake channel", () => {
   const deferredToken = () => {
      let resolve!: (token: string) => void;
      const promise = new Promise<string>((r) => (resolve = r));
      return { promise, resolve };
   };

   let realChannel: typeof MessageChannel;
   beforeEach(() => {
      realChannel = globalThis.MessageChannel;
      globalThis.MessageChannel = FakeMessageChannel as never;
   });
   afterEach(() => {
      globalThis.MessageChannel = realChannel;
   });

   const hosts: [string, MountHost][] = [
      ["Publisher.embed", vanilla],
      ["createDataAppBridge", sdk],
   ];
   for (const [name, mountHost] of hosts) {
      describe(name, () => {
         it("answers the second hello with hello.seen, and the bind that waits on getToken carries the token and the host's givens, so the page's first query has both in one fetch", async () => {
            const hostPage = bootHost();
            const link = frameLink(hostPage.win, HOST, APP_ORIGIN);
            const token = deferredToken();
            const host = mountHost(hostPage, link, {
               getToken: () => token.promise,
            });
            host
               .send("givens.set", { givens: { region: "EMEA" } })
               .catch(() => {});
            const page = pageIn(link, host.src);
            page.Publisher.onGivensChange(() => {});
            page.Publisher.on("app.ping", () => "pong");
            const query = page.Publisher.query("m.malloy", "run: x");
            await settleTasks(); // the offer, the hello, the proof
            host.load(); // the iframe's load: a second hello from the same host
            const ping = host.send("app.ping"); // posted only once the page answers that hello with hello.seen
            await settleTasks();
            expect(await ping).toBe("pong");
            expect(page.fetched).toEqual([]);
            token.resolve("tok-1");
            await settleTasks();
            await query;
            expect(page.fetched).toHaveLength(1);
            expect(page.fetched[0].init.headers.Authorization).toBe(
               "Bearer tok-1",
            );
            expect(JSON.parse(page.fetched[0].init.body).givens).toEqual({
               region: "EMEA",
            });
            host.destroy();
         });

         it("applies a send queued before the proof and the same givens in the bind once: the store's listener fires once", async () => {
            const hostPage = bootHost();
            const link = frameLink(hostPage.win, HOST, APP_ORIGIN);
            const host = mountHost(hostPage, link, { getToken: () => "tok" });
            host
               .send("givens.set", { givens: { region: "EMEA" } })
               .catch(() => {});
            const page = pageIn(link, host.src);
            const seen: Json[] = [];
            page.Publisher.onGivensChange((g: Json) => seen.push(plain(g)));
            await settleTasks();
            host.load();
            await settleTasks();
            expect(seen).toEqual([{ region: "EMEA" }]);
            host.destroy();
         });

         it("keeps the host's held givens over the startup defaults of a reloaded page that registers onGivensChange after its proof", async () => {
            const hostPage = bootHost();
            const link = frameLink(hostPage.win, HOST, APP_ORIGIN);
            const host = mountHost(hostPage, link, { getToken: () => "tok" });
            const first = pageIn(link, host.src);
            first.Publisher.onGivensChange(() => {});
            await settleTasks();
            host.load();
            await settleTasks();
            await host.send("givens.set", { givens: { region: "APAC" } });
            await settleTasks();

            // a reload: a new document in the frame, which starts from its own defaults
            const page = pageIn(link, host.src);
            page.Publisher.setGivens({ region: "EMEA" });
            await settleTasks();
            host.load();
            await settleTasks();
            const seen: Json[] = [];
            page.Publisher.onGivensChange((g: Json) => seen.push(plain(g)));
            await settleTasks();
            expect(plain(page.Publisher.givens)).toEqual({ region: "APAC" });
            expect(seen.at(-1)).toEqual({ region: "APAC" });
            await page.Publisher.query("m.malloy", "run: x");
            expect(JSON.parse(page.fetched[0].init.body).givens).toEqual({
               region: "APAC",
            });
            host.destroy();
         });

         it("binds a page whose host has no getToken at once, with no token, so its first query is not left waiting", async () => {
            const hostPage = bootHost();
            const link = frameLink(hostPage.win, HOST, APP_ORIGIN);
            const host = mountHost(hostPage, link);
            const page = pageIn(link, host.src);
            const query = page.Publisher.query("m.malloy", "run: x");
            await settleTasks(); // no clock moves: only the bind can release the query
            await query;
            expect(page.fetched).toHaveLength(1);
            expect(page.fetched[0].init.headers.Authorization).toBeUndefined();
            host.destroy();
         });

         it("hears a startup report once, after the bind", async () => {
            const hostPage = bootHost();
            const link = frameLink(hostPage.win, HOST, APP_ORIGIN);
            const token = deferredToken();
            const host = mountHost(hostPage, link, {
               getToken: () => token.promise,
            });
            const heard: unknown[] = [];
            host.on("givens.changed", (p) => heard.push(plain(p)));
            const page = pageIn(link, host.src);
            page.Publisher.setGivens({ region: "EMEA" });
            await settleTasks(); // the offer, the hello, the proof; the bind waits on getToken
            host.load(); // a second hello: the page answers it with hello.seen
            await settleTasks();
            token.resolve("tok-1");
            await settleTasks();
            expect(heard).toEqual([{ givens: { region: "EMEA" } }]);
            host.destroy();
         });

         it("keeps the page's last startup givens, not its first, and without a key it removed, through its bind", async () => {
            const hostPage = bootHost();
            const link = frameLink(hostPage.win, HOST, APP_ORIGIN);
            const token = deferredToken();
            const host = mountHost(hostPage, link, {
               getToken: () => token.promise,
            });
            const page = pageIn(link, host.src);
            page.Publisher.onGivensChange(() => {});
            page.Publisher.setGivens({ region: "east" });
            page.Publisher.setGivens({ region: "west", year: 2024 });
            page.Publisher.setGivens({ year: null });
            await settleTasks();
            host.load();
            await settleTasks();
            token.resolve("tok-1");
            await settleTasks();
            expect(plain(page.Publisher.givens)).toEqual({ region: "west" });
            host.destroy();
         });

         it("hears the handles and the givens the page changed before the bind once each, the handles first", async () => {
            const hostPage = bootHost();
            const link = frameLink(hostPage.win, HOST, APP_ORIGIN);
            const token = deferredToken();
            const host = mountHost(hostPage, link, {
               getToken: () => token.promise,
            });
            const heard: unknown[] = [];
            host.on("handles.changed", (p) =>
               heard.push(["handles", plain(p)]),
            );
            host.on("givens.changed", (p) => heard.push(["givens", plain(p)]));
            const page = pageIn(link, host.src);
            await settleTasks(); // the proof is out; its bind waits on getToken
            page.Publisher.on("app.a", () => {});
            page.Publisher.setGivens({ region: "EMEA" });
            await settleTasks();
            expect(heard).toEqual([]);
            token.resolve("tok-1");
            await settleTasks();
            expect(heard).toEqual([
               ["handles", { handles: ["app.a"] }],
               ["givens", { givens: { region: "EMEA" } }],
            ]);
            host.destroy();
         });

         it("hands what the host sent to each reload's store through its bind, and hears one report of it, from the document that applied the send", async () => {
            const hostPage = bootHost();
            const link = frameLink(hostPage.win, HOST, APP_ORIGIN);
            const host = mountHost(hostPage, link, { getToken: () => "tok" });
            const heard: unknown[] = [];
            host.on("givens.changed", (p) => heard.push(plain(p)));
            const stores: unknown[] = [];
            const document = async () => {
               const page = pageIn(link, host.src);
               page.Publisher.onGivensChange(() => {});
               await settleTasks();
               host.load();
               await settleTasks();
               return page;
            };
            const first = await document();
            await host.send("givens.set", { givens: { region: "EMEA" } });
            await settleTasks();
            stores.push(plain(first.Publisher.givens));
            stores.push(plain((await document()).Publisher.givens));
            stores.push(plain((await document()).Publisher.givens)); // the third still has region: nothing the second reported wiped it
            expect(stores).toEqual([
               { region: "EMEA" },
               { region: "EMEA" },
               { region: "EMEA" },
            ]);
            expect(heard).toEqual([{ givens: { region: "EMEA" } }]);
            host.destroy();
         });

         it("holds what a listener that resets a sent given leaves: the next document's bind carries the bind's value, not the send's", async () => {
            const hostPage = bootHost();
            const link = frameLink(hostPage.win, HOST, APP_ORIGIN);
            const host = mountHost(hostPage, link, { getToken: () => "tok" });
            const heard: unknown[] = []; // every value each document's listener is handed, a reset's included
            const document = async () => {
               const page = pageIn(link, host.src);
               page.Publisher.onGivensChange((g: Json) => {
                  heard.push(g.region);
                  if (g.region === "mars")
                     page.Publisher.setGivens({ region: "west" });
               });
               await settleTasks();
               host.load();
               await settleTasks();
               return page;
            };
            await document();
            await host.send("givens.set", { givens: { region: "west" } });
            await settleTasks();
            const second = await document();
            await host.send("givens.set", { givens: { region: "mars" } });
            await settleTasks();
            expect(plain(second.Publisher.givens)).toEqual({ region: "west" });
            heard.length = 0;
            const third = await document();
            expect(heard).toEqual(["west"]);
            expect(plain(third.Publisher.givens)).toEqual({ region: "west" });
            host.destroy();
         });

         it("a page that sets a startup default and registers onGivensChange late reports its store with the host's sends in it: the next bind carries both", async () => {
            const hostPage = bootHost();
            const link = frameLink(hostPage.win, HOST, APP_ORIGIN);
            const host = mountHost(hostPage, link, { getToken: () => "tok" });
            const reports: unknown[] = [];
            const handles: unknown[] = [];
            host.on("givens.changed", (p) => reports.push(plain(p)));
            host.on("handles.changed", (p) => handles.push(plain(p)));
            host
               .send("givens.set", { givens: { region: "EMEA" } })
               .catch(() => {});

            const first = pageIn(link, host.src);
            first.Publisher.setGivens({ year: 2024 }); // a startup default
            await settleTasks();
            host.load();
            await settleTasks();
            // bound with no listener: the bind's givens wait in the seed, and the page's store is its report, which the host keeps apart
            expect(plain(first.Publisher.givens)).toEqual({ year: 2024 });
            expect(reports).toEqual([{ givens: { year: 2024 } }]);

            first.Publisher.onGivensChange(() => {});
            await settleTasks();
            expect(plain(first.Publisher.givens)).toEqual({
               year: 2024,
               region: "EMEA",
            });
            expect(reports.at(-1)).toEqual({
               givens: { year: 2024, region: "EMEA" },
            });
            expect(handles).toEqual([{ handles: ["givens.set"] }]);

            // the reload: the bind carries the store the page reported, the host's region in it
            const second = pageIn(link, host.src);
            second.Publisher.onGivensChange(() => {});
            second.Publisher.setGivens({ year: 2024 });
            await settleTasks();
            host.load();
            await settleTasks();
            expect(plain(second.Publisher.givens)).toEqual({
               year: 2024,
               region: "EMEA",
            });
            host.destroy();
         });
      });
   }

   it("delivers an emit made while a replacement bridge's proof is unanswered to that bridge, on a frame that had already loaded", async () => {
      const hostPage = bootHost();
      const link = frameLink(hostPage.win, HOST, APP_ORIGIN);
      const old = sdk(hostPage, link, { getToken: () => "tok-1" });
      const page = pageIn(link, old.src);
      await settleTasks();
      old.load();
      await settleTasks();
      await page.Publisher.query("m.malloy", "run: x");
      expect(page.fetched[0].init.headers.Authorization).toBe("Bearer tok-1");

      // a React remount: destroy, then a new bridge on the same iframe, which says hello at creation
      old.destroy();
      const token = deferredToken();
      const fresh = sdk(hostPage, link, { getToken: () => token.promise }, old);
      const heard: unknown[] = [];
      fresh.on("app.during", (p) => heard.push(p));
      fresh.on("app.after", (p) => heard.push(p));
      await settleTasks(); // the new hello reaches the page, whose proof waits on the new host's getToken
      expect(page.Publisher.emit("app.during", { n: 1 })).toBe(true);
      await settleTasks();
      expect(heard).toEqual([]);
      token.resolve("tok-2");
      await settleTasks();
      expect(heard).toEqual([{ n: 1 }]);
      page.Publisher.emit("app.after", 2); // the page is on the new port now
      await settleTasks();
      expect(heard).toEqual([{ n: 1 }, 2]);
      fresh.destroy();
   });

   describe("a remount whose getToken is slow", () => {
      // The SDK host runs on the global timers and the page on its window's clock: both move, a second at a time with the
      // messages between, as one clock would.
      async function advanceBoth(page: Boot, ms: number) {
         for (let left = ms; left > 0; left -= 1000) {
            const step = Math.min(1000, left);
            jest.advanceTimersByTime(step);
            await page.clock.advance(step);
            await settleTasks();
         }
      }
      // The SDK host logs a getToken that hangs or fails on the global console, on purpose here.
      let logged: ReturnType<typeof spyOn>;
      beforeEach(() => {
         jest.useFakeTimers();
         logged = spyOn(console, "error").mockImplementation(() => {});
      });
      afterEach(() => {
         logged.mockRestore();
         jest.useRealTimers();
      });

      // A page bound to a first host with tok-1, whose frame a new bridge takes over with a getToken that settles when told;
      // `later` is what its calls after the first return at once.
      async function remounted(later?: string) {
         const hostPage = bootHost();
         const link = frameLink(hostPage.win, HOST, APP_ORIGIN);
         const old = sdk(hostPage, link, { getToken: () => "tok-1" });
         const page = pageIn(link, old.src);
         await settleTasks();
         old.load();
         await settleTasks();
         await page.Publisher.query("m.malloy", "run: x"); // bound, with tok-1
         old.destroy();
         const token = deferredToken();
         const calls = { n: 0 };
         const fresh = sdk(
            hostPage,
            link,
            {
               getToken: () => {
                  calls.n++;
                  return calls.n > 1 && later ? later : token.promise;
               },
            },
            old,
         );
         const heard: unknown[] = [];
         fresh.on("app.during", (p) => heard.push(p));
         fresh.on("app.after", (p) => heard.push(p));
         await settleTasks(); // the new hello reaches the page, whose proof waits on the new host's getToken
         return { page, fresh, token, calls, heard };
      }

      it("delivers what the page held to a new host whose getToken never settles, which binds at its own 10 s bound without a token", async () => {
         const { page, fresh, heard } = await remounted();
         expect(page.Publisher.emit("app.during", { n: 1 })).toBe(true);
         await advanceBoth(page, 10000);
         expect(heard).toEqual([{ n: 1 }]);
         page.Publisher.emit("app.after", 2);
         await settleTasks();
         expect(heard).toEqual([{ n: 1 }, 2]);
         fresh.destroy();
      });

      it("delivers what the page held to a new host whose getToken settles just inside its 10 s bound, and queries with the token it brings", async () => {
         const { page, fresh, token, heard } = await remounted();
         expect(page.Publisher.emit("app.during", { n: 1 })).toBe(true);
         await advanceBoth(page, 9000);
         token.resolve("tok-2");
         await settleTasks();
         expect(heard).toEqual([{ n: 1 }]);
         await page.Publisher.query("m.malloy", "run: x");
         expect(page.fetched.at(-1)!.init.headers.Authorization).toBe(
            "Bearer tok-2",
         );
         fresh.destroy();
      });

      it("runs a query that got a 401 with the token the new host's bind brings, without a second getToken for the request it held", async () => {
         const { page, fresh, token, calls } = await remounted();
         page.replies.push(
            { status: 401, body: { message: "expired" } },
            rowsResult(1),
         );
         const query = page.Publisher.query("m.malloy", "run: x");
         await settleTasks(); // the 401 waits on the link's bind, then asks
         expect(page.fetched).toHaveLength(2);
         await advanceBoth(page, 9000);
         token.resolve("tok-2");
         await settleTasks();
         await query;
         expect(page.fetched).toHaveLength(3);
         expect(page.fetched[2].init.headers.Authorization).toBe(
            "Bearer tok-2",
         );
         expect(calls.n).toBe(1);
         fresh.destroy();
      });

      it("fails a query that got a 401 with that 401 when the new host's getToken hangs for the bind and again for the request", async () => {
         const { page, fresh } = await remounted();
         page.replies.push({ status: 401, body: { message: "expired" } });
         let done = false;
         const query = page.Publisher.query("m.malloy", "run: x").catch(
            (e: Json) => {
               done = true;
               return e;
            },
         );
         await settleTasks();
         await advanceBoth(page, 10000); // the bind goes without a token, and the 401 then asks the host
         expect(done).toBe(false);
         await advanceBoth(page, 10000); // the host's answer to the request is an error
         expect(done).toBe(true);
         expect((await query).status).toBe(401);
         fresh.destroy();
      });

      it("runs a query that got a 401 with the token the new host answers the request with, when its bind came without one", async () => {
         const { page, fresh, calls } = await remounted("tok-3");
         page.replies.push(
            { status: 401, body: { message: "expired" } },
            rowsResult(1),
         );
         const query = page.Publisher.query("m.malloy", "run: x");
         await settleTasks();
         await advanceBoth(page, 10000); // the bind goes without a token, and the request is asked of the host
         await query;
         expect(page.fetched).toHaveLength(3);
         expect(page.fetched[2].init.headers.Authorization).toBe(
            "Bearer tok-3",
         );
         expect(calls.n).toBe(2);
         fresh.destroy();
      });
   });
});
