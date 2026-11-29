// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import { Window } from "happy-dom";
import path from "path";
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

const SOURCE = fs.readFileSync(path.join(__dirname, "publisher.js"), "utf8");

const PAGE = "https://pub.example.com";
const HOST = "https://host.example.com";
const WILD = "https://t1.apps.example.com:8443";
const NONCE = "0123456789abcdef0123456789abcdef";
const PAGE_URL = `${PAGE}/environments/env1/packages/pkg1/index.html#publisher-nonce=${NONCE}`;
const CONTEXT = {
   v: 1,
   environment: "env1",
   package: "pkg1",
   versionId: "1.0.3",
   apiBase: "/api/v0",
   hostOrigins: ["'self'", HOST, "https://*.apps.example.com:8443"],
};
const QUERY_URL = `${PAGE}/api/v0/environments/env1/packages/pkg1/models/m.malloy/query`;

type Json = any; // eslint-disable-line @typescript-eslint/no-explicit-any
interface Posted {
   msg: Json;
   port: number;
}
interface Offer {
   msg: Json;
   targetOrigin: string;
}
interface FetchCall {
   url: string;
   init: Json;
}
type FetchReply = {
   status?: number;
   body?: Json;
   raw?: string;
};

// A MessagePort as a browser has it, enough for the bus: messages queue until onmessage is set,
// a closed port (or one whose peer closed) drops them silently, a payload that cannot be
// structured-cloned throws DataCloneError, and a transferred port is detached.
class FakePort {
   peer: FakePort | null = null;
   closed = false;
   detached = false;
   onSent: ((data: Json) => void) | null = null;
   private handler: ((e: { data: Json }) => void) | null = null;
   private inbox: Json[] = [];

   get onmessage() {
      return this.handler;
   }
   set onmessage(fn: ((e: { data: Json }) => void) | null) {
      if (this.detached || this.closed) return;
      this.handler = fn;
      if (fn) this.inbox.splice(0).forEach((data) => this.deliver(data));
   }
   postMessage(data: Json) {
      if (this.detached) return;
      const clone = structuredClone(data);
      this.onSent?.(clone);
      const target = this.peer;
      if (this.closed || !target || target.closed) return;
      target.receive(clone);
   }
   private receive(data: Json) {
      if (!this.handler) this.inbox.push(data);
      else this.deliver(data);
   }
   private deliver(data: Json) {
      queueMicrotask(() => {
         if (!this.closed && this.handler) this.handler({ data });
      });
   }
   close() {
      if (this.detached) return;
      this.closed = true;
      this.inbox = [];
   }
   // What a transfer list does: the receiving realm gets a new port, the sender's is dead.
   transfer(): FakePort {
      const moved = new FakePort();
      moved.peer = this.peer;
      if (this.peer) this.peer.peer = moved;
      this.peer = null;
      this.detached = true;
      return moved;
   }
}
class FakeMessageChannel {
   port1 = new FakePort();
   port2 = new FakePort();
   constructor() {
      this.port1.peer = this.port2;
      this.port2.peer = this.port1;
   }
}

// A virtual clock behind the window's setTimeout, so waits are advanced, not slept.
function makeClock() {
   let now = 0;
   let nextId = 1;
   const timers = new Map<number, { at: number; fn: () => void }>();
   return {
      setTimeout(fn: () => void, ms = 0) {
         const id = nextId++;
         timers.set(id, { at: now + ms, fn });
         return id;
      },
      clearTimeout(id: number) {
         timers.delete(id);
      },
      async advance(ms: number) {
         const target = now + ms;
         for (;;) {
            const due = [...timers.entries()]
               .filter(([, t]) => t.at <= target)
               .sort((a, b) => a[1].at - b[1].at)[0];
            if (!due) break;
            timers.delete(due[0]);
            now = due[1].at;
            due[1].fn();
            await flush();
         }
         now = target;
      },
      pending: () => timers.size,
      // happy-dom schedules a hashchange for history.replaceState; a browser fires none.
      runDue() {
         for (const [id, t] of [...timers]) {
            if (t.at <= now) {
               timers.delete(id);
               t.fn();
            }
         }
      },
   };
}

const flush = () => new Promise<void>((r) => setTimeout(r, 0));
const plain = (v: unknown): Json => JSON.parse(JSON.stringify(v));

function jsonResponse(reply: FetchReply) {
   const status = reply.status ?? 200;
   return {
      ok: status >= 200 && status < 300,
      status,
      statusText: status === 200 ? "OK" : "Error",
      json: async () => {
         if (reply.raw !== undefined) return JSON.parse(reply.raw);
         return reply.body;
      },
   };
}

const rowsResult = (n: number) => ({
   status: 200,
   body: {
      result: JSON.stringify(Array.from({ length: n }, (_, i) => ({ i }))),
   },
});

const envelope = (type: string, extra: Json = {}) => ({
   protocol: "publisher",
   v: 1,
   type,
   ...extra,
});

// One hello the page was handed: the host's end of its channel.
interface Hello {
   n: number;
   channel: FakeMessageChannel;
   host: FakePort;
}

interface Boot {
   win: Json;
   clock: ReturnType<typeof makeClock>;
   // What the page posted on a port, in order, and which hello's port (1-based).
   posted: Posted[];
   // What it posted to its parent as a window message: the offers.
   offers: Offer[];
   resizes: Offer[];
   fetched: FetchCall[];
   replies: FetchReply[];
   Publisher: Json;
   parent: Json;
   send(
      data: unknown,
      origin?: string,
      source?: unknown,
      ports?: unknown[],
   ): void;
   hello(opts?: {
      origin?: string;
      source?: unknown;
      ports?: unknown[];
      data?: unknown;
   }): Hello;
   // The host's reply to a proof: the bind.
   bind(h?: Hello, payload?: Json): Promise<void>;
   // The host posting on a port the page was handed.
   toPage(data: unknown, h?: Hello): Promise<void>;
   proofOf(h?: Hello): Json;
   postedOfType(type: string): Posted[];
}

function boot(
   opts: {
      url?: string;
      context?: Json | string | null;
      iframe?: boolean;
      // A window.parent that records, with window.top left as the window itself: a top-level page.
      spyParentOnly?: boolean;
      fetchReplies?: FetchReply[];
      eventSource?: boolean;
      ancestorOrigins?: string[];
      referrer?: string;
      loading?: boolean;
      noStructuredClone?: boolean;
   } = {},
): Boot {
   const win: Json = new Window({
      url: opts.url ?? PAGE_URL,
      settings: { disableIframePageLoading: true },
   });
   const clock = makeClock();
   win.setTimeout = clock.setTimeout;
   win.clearTimeout = clock.clearTimeout;
   win.MessageChannel = FakeMessageChannel;
   // happy-dom's window has none; a browser does, bar older ones.
   win.structuredClone = opts.noStructuredClone ? undefined : structuredClone;
   if (opts.ancestorOrigins) {
      Object.defineProperty(win.location, "ancestorOrigins", {
         value: opts.ancestorOrigins,
      });
   }
   if (opts.referrer !== undefined) {
      Object.defineProperty(win.document, "referrer", { value: opts.referrer });
   }
   if (opts.loading) {
      Object.defineProperty(win.document, "readyState", {
         value: "loading",
         configurable: true,
      });
   }

   // `offers` is window traffic to the parent; the legacy envelope-less resize message is kept apart in `resizes`.
   const offers: Offer[] = [];
   const resizes: Offer[] = [];
   const parent = {
      postMessage(msg: unknown, targetOrigin: string) {
         const entry = { msg: plain(msg), targetOrigin };
         if (entry.msg.protocol === "publisher") offers.push(entry);
         else if (entry.msg.type === "publisher:resize") resizes.push(entry);
      },
   };
   if (opts.iframe !== false) {
      Object.defineProperty(win, "parent", { value: parent });
      Object.defineProperty(win, "top", { value: parent });
   } else if (opts.spyParentOnly) {
      Object.defineProperty(win, "parent", { value: parent });
   }

   const context = opts.context === undefined ? CONTEXT : opts.context;
   if (context !== null) {
      const el = win.document.createElement("script");
      el.setAttribute("type", "application/json");
      el.setAttribute("id", "publisher-context");
      el.textContent =
         typeof context === "string" ? context : JSON.stringify(context);
      win.document.head.appendChild(el);
   }

   const fetched: FetchCall[] = [];
   const replies = [...(opts.fetchReplies ?? [])];
   win.fetch = async (url: string, init: Json) => {
      fetched.push({ url, init });
      return jsonResponse(replies.shift() ?? rowsResult(1));
   };
   if (opts.eventSource) {
      win.EventSource = class {
         static created: string[] = [];
         static listeners: Record<string, () => void> = {};
         constructor(url: string) {
            (win.EventSource as Json).created.push(url);
         }
         addEventListener(name: string, fn: () => void) {
            (win.EventSource as Json).listeners[name] = fn;
         }
      };
   }

   win.eval(SOURCE);
   clock.runDue();

   const posted: Posted[] = [];
   const hellos: Hello[] = [];
   const send = (
      data: unknown,
      origin = HOST,
      source: unknown = parent,
      ports: unknown[] = [],
   ) => {
      win.dispatchEvent(
         new win.MessageEvent("message", { data, origin, source, ports }),
      );
   };
   const proofOf = (h: Hello = hellos.at(-1)!) =>
      posted.find(
         (p) => p.port === h.n && p.msg.type === "hello" && !p.msg.reply,
      )?.msg;
   const toPage = async (data: unknown, h: Hello = hellos.at(-1)!) => {
      h.host.postMessage(data);
      await flush();
   };
   return {
      win,
      clock,
      posted,
      offers,
      resizes,
      fetched,
      replies,
      Publisher: win.Publisher,
      parent,
      send,
      hello: (o = {}) => {
         const channel = new FakeMessageChannel();
         const h: Hello = {
            n: hellos.length + 1,
            channel,
            host: channel.port1,
         };
         channel.port2.onSent = (msg) => posted.push({ msg, port: h.n });
         hellos.push(h);
         send(
            "data" in o ? o.data : envelope("hello"),
            o.origin ?? HOST,
            o.source ?? parent,
            o.ports ?? [channel.port2],
         );
         return h;
      },
      bind: (h = hellos.at(-1)!, payload = {}) =>
         toPage(
            envelope("hello", {
               id: proofOf(h).id,
               reply: true,
               payload,
            }),
            h,
         ),
      toPage,
      proofOf,
      postedOfType: (type: string) => posted.filter((p) => p.msg.type === type),
   };
}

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
   it("offers itself, with no payload and no nonce, to each exact origin, never to a wildcard or *", () => {
      const page = boot();
      expect(page.offers.map((o) => o.targetOrigin)).toEqual([PAGE, HOST]);
      for (const o of page.offers) {
         expect(o.msg).toEqual({ protocol: "publisher", v: 1, type: "offer" });
      }
      expect(page.posted).toEqual([]);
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

      it("is not offered to when the parent matches no pattern, or is null, and a query does not wait for it", async () => {
         for (const opts of [
            { ancestorOrigins: ["https://evil.example.com"] },
            { ancestorOrigins: ["null"] },
            { referrer: "https://evil.example.com/page" },
         ]) {
            const page = boot({ context: wild, ...opts });
            expect(page.offers).toEqual([]);
            await page.Publisher.query("m.malloy", "run: x");
            expect(page.fetched).toHaveLength(1);
         }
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
         payload: {
            nonce: NONCE,
            doc: expect.stringMatching(/^[0-9a-f]{32}$/),
            handles: [],
         },
      });
      expect(page.proofOf(h).payload.nonce).toBe(NONCE);
   });

   it("proves with the same document id on every port, and a new request id each time", () => {
      const page = boot();
      page.hello();
      page.hello();
      const [a, b] = page.posted.map((p) => p.msg);
      expect(a.payload.doc).toBe(b.payload.doc);
      expect(a.id).not.toBe(b.id);
      expect(page.posted.map((p) => p.port)).toEqual([1, 2]);
      page.hello();
      expect(page.posted[2].msg.payload.doc).toBe(a.payload.doc);
   });

   it("keeps the page's givens out of the proof", () => {
      const page = boot();
      page.Publisher.setGivens({ region: "EMEA" });
      page.hello();
      expect(Object.keys(page.posted[0].msg.payload).sort()).toEqual([
         "doc",
         "handles",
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

   it("moves what it sends onto a newer hello's port only once the host has answered the proof on it, and keeps handling the older ones", async () => {
      const page = await boundPage();
      page.Publisher.on("app.ping", () => "pong");
      await flush();
      const second = page.hello();
      page.Publisher.emit("app.event", { n: 1 });
      await page.bind(second, {});
      page.Publisher.emit("app.event", { n: 2 });
      expect(
         page.postedOfType("app.event").map((p) => [p.port, p.msg.payload]),
      ).toEqual([
         [1, { n: 1 }],
         [2, { n: 2 }],
      ]);
      page.posted.length = 0;
      // a request the host sent on the first port is still answered, there
      await page.toPage(envelope("app.ping", { id: "r1" }), page.h);
      const reply = page.posted.find((p) => p.msg.reply)!;
      expect(reply.port).toBe(1);
      expect(reply.msg.payload).toBe("pong");
      await page.toPage(envelope("app.ping", { id: "r2" }), second);
      expect(page.posted.filter((p) => p.msg.reply).at(-1)!.port).toBe(2);
   });

   it("stays on the newest proof's port when an older proof's reply comes after it", async () => {
      const page = boot();
      const first = page.hello();
      const second = page.hello();
      await page.bind(second, {});
      await page.bind(first, {});
      page.posted.length = 0;
      page.Publisher.emit("app.x", 1);
      expect(page.posted.map((p) => p.port)).toEqual([2]);
   });

   describe("an event sent before the host has answered", () => {
      const types = (page: Boot) => page.posted.map((p) => p.msg.type);
      const appEvents = (page: Boot) =>
         page.posted
            .filter((p) => p.msg.type.startsWith("app."))
            .map((p) => [p.port, p.msg.type]);

      it("is held, in order, and posted on the answered port at the first reply, ahead of what the bind applies", async () => {
         const page = boot();
         const seen: Json[] = [];
         page.Publisher.onGivensChange((g: Json) => seen.push(plain(g)));
         expect(page.Publisher.emit("app.loaded", { n: 1 })).toBe(true);
         page.Publisher.setGivens({ a: 1 });
         expect(page.Publisher.emit("app.ready", { n: 2 })).toBe(true);
         expect(page.posted).toEqual([]);
         const h = page.hello();
         expect(types(page)).toEqual(["hello"]); // the proof alone: the events wait for an answer
         expect(page.Publisher.emit("app.after-proof", 3)).toBe(true);
         expect(types(page)).toEqual(["hello"]);
         await page.bind(h, { givens: { a: 2 } });
         expect(page.posted.map((p) => [p.port, p.msg.type])).toEqual([
            [1, "hello"],
            [1, "app.loaded"],
            [1, "givens.changed"],
            [1, "app.ready"],
            [1, "app.after-proof"],
            [1, "givens.changed"], // the bind's givens, applied after the flush
         ]);
         expect(page.posted[1].msg.payload).toEqual({ n: 1 });
         expect(page.posted[2].msg.payload).toEqual({ givens: { a: 1 } });
         expect(page.posted[5].msg.payload).toEqual({ givens: { a: 2 } });
         expect(seen).toEqual([{ a: 1 }, { a: 2 }]);
      });

      it("includes a handles.changed scheduled after the proof went out", async () => {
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

      it("is not lost with the first candidate port when the host says hello again, and lands on the port that was answered", async () => {
         const page = boot();
         const first = page.hello();
         expect(page.Publisher.emit("app.early", 1)).toBe(true);
         const second = page.hello();
         first.host.close(); // the host closes the first candidate when it says hello again
         expect(page.Publisher.emit("app.late", 2)).toBe(true);
         await page.bind(second, {});
         expect(appEvents(page)).toEqual([
            [2, "app.early"],
            [2, "app.late"],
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

      it("is dropped when no bind comes in 5 s, and emit returns false until a host answers", async () => {
         const page = boot();
         expect(page.Publisher.emit("app.lost", 1)).toBe(true);
         await page.clock.advance(4999);
         expect(page.Publisher.emit("app.held", 2)).toBe(true);
         await page.clock.advance(1);
         expect(page.Publisher.emit("app.too-late", 3)).toBe(false);
         await page.bind(page.hello(), {});
         expect(appEvents(page)).toEqual([]);
         expect(page.Publisher.emit("app.now", 4)).toBe(true);
         expect(appEvents(page)).toEqual([[1, "app.now"]]);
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
      page.send(envelope("hello"), HOST, page.parent, [
         first.port2,
         second.port2,
      ]);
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

      it("lets a page listen for app.* and givens.set only", () => {
         const page = boot();
         for (const type of ["app.ping", "app.a.b", "givens.set"]) {
            expect(refusal(() => page.Publisher.on(type, () => {}))).toBe(
               "none",
            );
         }
         for (const type of [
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

   it("advertises givens.set only after onGivensChange or an own handler", async () => {
      const page = await boundPage();
      page.hello();
      expect(page.posted.at(-1)!.msg.payload.handles).toEqual([]);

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

      page.Publisher.on("givens.set", () => ({ mine: true }));
      await flush();
      expect(
         page.postedOfType("handles.changed").at(-1)!.msg.payload.handles,
      ).toEqual(["givens.set"]);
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

   it("answers givens.set unhandled, and keeps the store, until the page has called onGivensChange", async () => {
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
      off();
      page.posted.length = 0;
      await page.toPage(
         envelope("givens.set", { id: "r2", payload: { givens: { a: 3 } } }),
      );
      expect(page.posted.find((p) => p.msg.reply)!.msg.error.code).toBe(
         "unhandled",
      );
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

   it("lets a page's own givens.set handler replace the default", async () => {
      const page = await boundPage();
      page.Publisher.on("givens.set", (p: Json) => ({ got: p.givens }));
      await flush();
      page.posted.length = 0;
      await page.toPage(
         envelope("givens.set", { id: "r1", payload: { givens: { a: 1 } } }),
      );
      expect(page.posted.find((p) => p.msg.reply)!.msg.payload).toEqual({
         got: { a: 1 },
      });
      expect(plain(page.Publisher.givens)).toEqual({});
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
         await page.clock.advance(5000); // the held givens.changed went with the queue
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

      it("are not posted when the store is empty, when the reply carried givens, or at a later bind", async () => {
         const empty = boot();
         await empty.bind(empty.hello(), {});
         expect(reported(empty)).toEqual([]);

         const carried = boot();
         carried.Publisher.setGivens({ region: "EMEA" });
         await carried.clock.advance(5000);
         await carried.bind(carried.hello(), { givens: { region: "APAC" } });
         expect(reported(carried)).toEqual([]);

         const later = boot();
         later.Publisher.setGivens({ region: "EMEA" });
         await later.clock.advance(5000);
         await later.bind(later.hello(), {});
         await later.bind(later.hello(), {});
         expect(reported(later)).toHaveLength(1);
      });
   });

   it("hands the bind's givens to the page's own givens.set handler instead of the built-in", async () => {
      const page = boot();
      const got: Json[] = [];
      page.Publisher.on("givens.set", (p: Json, meta: Json) => {
         got.push({ p: plain(p), meta: plain(meta) });
      });
      const h = page.hello();
      await page.bind(h, { givens: { a: 1 } });
      expect(got).toEqual([
         {
            p: { givens: { a: 1 } },
            meta: { type: "givens.set", origin: HOST },
         },
      ]);
      expect(plain(page.Publisher.givens)).toEqual({});
   });

   it("drops the bind's givens when nothing handles givens.set", async () => {
      const page = boot();
      const h = page.hello();
      await page.bind(h, { givens: { a: 1 } });
      expect(plain(page.Publisher.givens)).toEqual({});
   });

   it("sets the token before the waiting query goes, and ignores an unusable one", async () => {
      const page = boot();
      const h = page.hello();
      const query = page.Publisher.query("m.malloy", "run: x");
      await page.bind(h, { token: 5 });
      await query;
      expect(page.fetched[0].init.headers.Authorization).toBeUndefined();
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
            payload: { token: "x" },
         }),
         h,
      );
      expect(page.fetched).toEqual([]);
      await page.clock.advance(5000);
      await query;
      expect(page.fetched[0].init.headers.Authorization).toBeUndefined();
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

   it("re-proves on a second hello without losing what the first bind gave it", async () => {
      const page = boot();
      const first = page.hello();
      await page.bind(first, { token: "tok-1" });
      const second = page.hello();
      expect(page.proofOf(second).payload.doc).toBe(
         page.proofOf(first).payload.doc,
      );
      await page.bind(second, {});
      await page.Publisher.query("m.malloy", "run: x");
      expect(page.fetched[0].init.headers.Authorization).toBe("Bearer tok-1");
      expect(page.clock.pending()).toBe(0);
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
            return jsonResponse(unauthorized);
         }
         return jsonResponse(rowsResult(1));
      };
      expect(await page.Publisher.query("m.malloy", "run: x")).toEqual([
         { i: 0 },
      ]);
      expect(page.fetched).toHaveLength(2);
      expect(page.fetched[1].init.headers.Authorization).toBe("Bearer tok-new");
      expect(page.postedOfType("auth.token.request")).toEqual([]);
      expect(page.clock.pending()).toBe(0);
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

   it("gives up with the 401 when the outstanding proof is never answered", async () => {
      const page = boot();
      page.hello();
      page.replies.push(unauthorized);
      const settled = page.Publisher.query("m.malloy", "run: x").catch(
         (e: Json) => e,
      );
      await flush();
      await page.clock.advance(5000);
      await page.clock.advance(9999);
      expect(page.fetched).toHaveLength(1);
      await page.clock.advance(1);
      expect((await settled).status).toBe(401);
      expect(page.fetched).toHaveLength(1);
      expect(page.postedOfType("auth.token.request")).toEqual([]);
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

   function bootHost() {
      const page = boot({
         iframe: false,
         context: null,
         url: "https://host.example.com/page",
      });
      const slot = page.win.document.createElement("div");
      slot.setAttribute("id", "slot");
      page.win.document.body.appendChild(slot);
      return page;
   }

   // The host, driven from the page's side of each channel it opens. `transcript` is everything the host
   // posted, in order: window messages ("window") and messages on a port ("p1" for the first hello's, ...).
   function mount(page: Boot, options: Json = {}) {
      const transcript: Json[] = [];
      const ends: FakePort[] = [];
      const child = {
         postMessage(
            msg: Json,
            targetOrigin: string,
            transfer: FakePort[] = [],
         ) {
            transcript.push({
               via: "window",
               targetOrigin,
               ...plain(msg),
               ports: transfer.length,
            });
            for (const port of transfer) {
               const end = port.transfer();
               ends.push(end);
               const via = `p${ends.length}`;
               end.onmessage = (e) => transcript.push({ via, ...e.data });
            }
         },
      };
      const handle = page.Publisher.embed("#slot", { src: SRC, ...options });
      Object.defineProperty(handle.iframe, "contentWindow", { value: child });
      const nonce = /publisher-nonce=([0-9a-f]+)$/.exec(
         handle.iframe.getAttribute("src"),
      )![1];
      const fromChild = (data: Json, origin = APP, source: unknown = child) =>
         page.win.dispatchEvent(
            new page.win.MessageEvent("message", { data, origin, source }),
         );
      const pageEnd = (label?: string) =>
         ends[label ? Number(label.slice(1)) - 1 : ends.length - 1];
      return {
         handle,
         child,
         transcript,
         ends,
         nonce,
         fromChild,
         pageEnd,
         load: () => handle.iframe.dispatchEvent(new page.win.Event("load")),
         offer: () => fromChild(envelope("offer")),
         // The page proving itself on a port (by default the latest hello's).
         proof: (o: Json = {}) => {
            const label = o.port ?? `p${ends.length}`;
            const payload: Json = {
               nonce: o.nonce === undefined ? nonce : o.nonce,
               doc: o.doc ?? "d1",
               handles: o.handles ?? [],
            };
            if (o.nonce === null) delete payload.nonce;
            pageEnd(label).postMessage(
               envelope("hello", { id: o.id ?? `proof-${label}`, payload }),
            );
         },
         fromPage: (label: string | undefined, data: Json) =>
            pageEnd(label).postMessage(data),
         ofType: (type: string) => transcript.filter((t) => t.type === type),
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

   it("ignores whatever reaches the handler of a port it has since closed, whichever document owned it", async () => {
      const page = bootHost();
      let tokens = 0;
      const m = mount(page, { getToken: () => `t${++tokens}` });
      const seen: Json[] = [];
      m.handle.on("givens.changed", (p: Json) => seen.push(plain(p)));
      const proofOn = (doc: string) =>
         envelope("hello", {
            id: "x",
            payload: { nonce: m.nonce, doc, handles: [] },
         });
      m.load();
      m.offer(); // a second hello closes the first, unproved, port
      // a browser would drop this; the host must not rely on that
      m.pageEnd("p1").peer!.onmessage!({ data: proofOn("d1") });
      await settle();
      expect(tokens).toBe(0);
      expect(m.transcript.filter((t) => t.via === "p1")).toEqual([]);

      m.proof({ doc: "d1" });
      await settle();
      m.load();
      m.proof({ doc: "d2" }); // a different document: the first one's ports close
      await settle();
      expect(tokens).toBe(2);
      m.pageEnd("p2").peer!.onmessage!({
         data: envelope("givens.changed", {
            payload: { givens: { stale: 1 } },
         }),
      });
      expect(seen).toEqual([]);
      m.fromPage(
         "p3",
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
      // "$NONCE" and "$ID" in the fixture stand for the embed's nonce and the last request's id.
      const fill = (v: unknown, subs: Record<string, string>): unknown => {
         if (typeof v === "string") return subs[v] ?? v;
         if (Array.isArray(v)) return v.map((x) => fill(x, subs));
         if (v && typeof v === "object") {
            return Object.fromEntries(
               Object.entries(v).map(([k, x]) => [k, fill(x, subs)]),
            );
         }
         return v;
      };
      const shape = (t: Json) => ({
         via: t.via,
         type: t.type,
         id: t.id,
         reply: !!t.reply,
         payload: t.payload,
         error: t.error?.code ?? t.error,
         ports: t.ports,
      });
      const refuses = async (fn: () => unknown) => {
         try {
            await fn();
         } catch (e) {
            return (e as Error).name === "TypeError";
         }
         return false;
      };

      it("is about the origin these tests mount at", () => {
         expect(fixture.appOrigin).toBe(APP);
      });

      for (const c of fixture.offers) {
         it(`offer: ${c.name}`, () => {
            const m = mount(bootHost());
            m.fromChild(
               c.message,
               c.origin,
               c.source === "iframe" ? m.child : { postMessage() {} },
            );
            expect(m.ofType("hello")).toHaveLength(c.hello ? 1 : 0);
         });
      }

      for (const [what, rules] of Object.entries(fixture.names) as [
         string,
         Json,
      ][]) {
         it(`names: host.${what} takes ${rules.allowed.join(", ")} and refuses the rest`, async () => {
            const m = mount(bootHost());
            const call = (type: string) =>
               what === "send"
                  ? m.handle.send(type, {})
                  : m.handle.on(type, () => {});
            for (const type of rules.allowed) {
               expect(() => {
                  const r = call(type) as { catch?: (f: () => void) => void };
                  if (typeof r?.catch === "function") r.catch(() => {});
               }).not.toThrow();
            }
            for (const type of rules.refused) {
               expect(await refuses(() => call(type))).toBe(true);
            }
            m.handle.destroy();
         });
      }

      for (const c of fixture.scenarios) {
         it(`scenario: ${c.name}`, async () => {
            const page = bootHost();
            let tokenCalls = 0;
            const deferred: {
               resolve: (v: string) => void;
               reject: (e: Error) => void;
            }[] = [];
            const getToken =
               c.getToken === undefined
                  ? undefined
                  : () => {
                       tokenCalls++;
                       if (c.getToken === "throws") throw new Error("no token");
                       if (c.getToken === "deferred") {
                          return new Promise<string>((resolve, reject) =>
                             deferred.push({ resolve, reject }),
                          );
                       }
                       return c.getToken;
                    };
            const m = mount(page, getToken ? { getToken } : {});
            const seen: Record<string, unknown[]> = {};
            for (const type of c.on ?? []) {
               seen[type] = [];
               m.handle.on(type, (p: unknown) => seen[type].push(plain(p)));
            }
            type Outcome = { value: unknown } | { error: Json };
            const sends: Record<string, { done: Outcome | null }> = {};
            let mark = 0;
            const lastRequestId = () =>
               [...m.transcript]
                  .reverse()
                  .find((t) => t.id !== undefined && !t.reply)?.id;
            const subs = () => ({ $NONCE: m.nonce, $ID: lastRequestId() });

            for (const step of c.steps) {
               if (step.load) m.load();
               else if (step.offer) {
                  const o = step.offer;
                  m.fromChild(
                     o.message === undefined
                        ? envelope("offer")
                        : fill(o.message, subs()),
                     o.origin ?? APP,
                     o.source === "other" ? { postMessage() {} } : m.child,
                  );
               } else if (step.proof) m.proof(step.proof);
               else if (step.fromPage) {
                  m.fromPage(
                     step.fromPage.port,
                     fill(step.fromPage.message, subs()),
                  );
               } else if (step.send) {
                  const state: { done: Outcome | null } = { done: null };
                  sends[step.as] = state;
                  const payload =
                     step.send.payload === "$UNCLONEABLE"
                        ? () => {}
                        : step.send.payload;
                  try {
                     m.handle.send(step.send.type, payload).then(
                        (value: unknown) => (state.done = { value }),
                        (error: Json) => (state.done = { error }),
                     );
                  } catch (error) {
                     state.done = { error: error as Json };
                  }
               } else if (step.advance !== undefined) {
                  await page.clock.advance(step.advance);
               } else if (step.destroy) m.handle.destroy();
               else if (step.resolveToken !== undefined) {
                  deferred
                     .splice(0)
                     .forEach((d) => d.resolve(step.resolveToken));
               } else if (step.rejectToken) {
                  deferred.splice(0).forEach((d) => d.reject(new Error("no")));
               } else if (step.forget) mark = m.transcript.length;
               await settle();

               if (step.expect) {
                  const got = m.transcript.slice(mark).map(shape);
                  mark = m.transcript.length;
                  const want = (step.expect as Json[]).map((t) => shape(t));
                  if (step.unordered) {
                     const key = (t: Json) => JSON.stringify(t);
                     expect(got.map(key).sort()).toEqual(want.map(key).sort());
                  } else {
                     expect(got).toEqual(want);
                  }
               } else if (step.result) {
                  const { done } = sends[step.result];
                  const is = step.is;
                  if (is.pending) expect(done).toBeNull();
                  else if ("resolves" in is)
                     expect(done).toEqual({ value: is.resolves });
                  else {
                     expect(done).not.toBeNull();
                     const error = (done as { error: Json }).error;
                     if (is.rejectsWithCode)
                        expect(error.code).toBe(is.rejectsWithCode);
                     if (is.rejectsWithName)
                        expect(error.name).toBe(is.rejectsWithName);
                     if (is.rejectsWith)
                        expect(error.message).toContain(is.rejectsWith);
                  }
               } else if (step.tokenCalls !== undefined) {
                  expect(tokenCalls).toBe(step.tokenCalls);
               } else if (step.seen) {
                  expect(seen[step.seen.type]).toEqual(step.seen.equals);
               } else if (step.portsClosed) {
                  for (const label of step.portsClosed) {
                     expect([label, m.pageEnd(label).peer!.closed]).toEqual([
                        label,
                        true,
                     ]);
                  }
               } else if (step.portsOpen) {
                  for (const label of step.portsOpen) {
                     expect([label, m.pageEnd(label).peer!.closed]).toEqual([
                        label,
                        false,
                     ]);
                  }
               }
            }
         });
      }
   });
});
