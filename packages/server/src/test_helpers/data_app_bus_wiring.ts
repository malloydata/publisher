// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What the runtime specs share to run the real page runtime (publisher.js) in a happy-dom window and
// to wire it to each real host (Publisher.embed, createDataAppBridge) through the fake channel:
// the page's boot, a host page, and a mount adapter per host.

import fs from "fs";
import { Window } from "happy-dom";
import path from "path";
import {
   createDataAppBridge,
   createDataAppNonce,
   withDataAppNonce,
} from "../../../sdk/src/utils/dataAppBridge";
import {
   envelope,
   FakeMessageChannel,
   type FakePort,
   type FrameLink,
   type Json,
   plain,
   settleTasks,
} from "../../../sdk/src/utils/__test__/dataAppBusHarness";

const SOURCE = fs.readFileSync(
   path.join(__dirname, "../runtime/publisher.js"),
   "utf8",
);

export const PAGE = "https://pub.example.com";
export const HOST = "https://host.example.com";
export const APP_ORIGIN = "https://app.example.com";
export const E2E_SRC = `${APP_ORIGIN}/environments/e/packages/p/index.html`;
export const NONCE = "0123456789abcdef0123456789abcdef";
const PAGE_URL = `${PAGE}/environments/env1/packages/pkg1/index.html#publisher-nonce=${NONCE}`;
export const CONTEXT = {
   v: 1,
   environment: "env1",
   package: "pkg1",
   versionId: "1.0.3",
   apiBase: "/api/v0",
   hostOrigins: ["'self'", HOST, "https://*.apps.example.com:8443"],
};

// Every window boot() has made that closeWindows() has not yet released: happy-dom keeps a window, its browser and its
// timers alive until it is closed, and win.close() does nothing to one no script opened.
const openWindows = new Set<Json>();
export async function closeWindows() {
   const wins = [...openWindows];
   openWindows.clear();
   const settled = await Promise.allSettled(
      wins.map((w) => w.happyDOM.close()),
   );
   const failed = settled.find((r) => r.status === "rejected");
   if (failed) throw (failed as PromiseRejectedResult).reason;
}

export interface Posted {
   msg: Json;
   port: number;
}
export interface Offer {
   msg: Json;
   targetOrigin: string;
}
export interface FetchCall {
   url: string;
   init: Json;
}
export type FetchReply = {
   status?: number;
   body?: Json;
   raw?: string;
};

// A virtual clock behind the window's setTimeout, so waits are advanced, not slept.
export function makeClock() {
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
      now: () => now,
      // The time of the earliest timer, null when none; a lockstep driver steps to it.
      nextAt: () =>
         timers.size === 0
            ? null
            : Math.min(...[...timers.values()].map((t) => t.at)),
      // Moves the clock forward without firing: a driver aligns every window's clock before it fires any.
      setNow(at: number) {
         now = Math.max(now, at);
      },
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

// Ports deliver one task per message, so a flush runs them all, and what they queue, before it returns.
export const flush = settleTasks;

export function fetchResponse(reply: FetchReply) {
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

export const rowsResult = (n: number) => ({
   status: 200,
   body: {
      result: JSON.stringify(Array.from({ length: n }, (_, i) => ({ i }))),
   },
});

// One hello the page was handed: the host's end of its channel. `n` numbers the port (1-based, across hosts);
// `hostId` and `seq` are the window hello's payload, { host, n }.
export interface Hello {
   n: number;
   hostId: string;
   seq: number;
   channel: FakeMessageChannel;
   host: FakePort;
}

export interface Boot {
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
   // By default a hello from host "h1", numbered in turn per host; `hostId` names another, `seq` overrides the number.
   hello(opts?: {
      origin?: string;
      source?: unknown;
      ports?: unknown[];
      data?: unknown;
      hostId?: string;
      seq?: number;
   }): Hello;
   // The host's reply to a proof: `payload` as given, whatever it is.
   proofReply(h: Hello, payload: unknown): Promise<void>;
   // The bind, { kind: "bind", givens: {}, ...payload }; a payload of its own `kind` makes it another reply.
   bind(h?: Hello, payload?: Json): Promise<void>;
   // The host posting on a port the page was handed.
   toPage(data: unknown, h?: Hello): Promise<void>;
   proofOf(h?: Hello): Json;
   postedOfType(type: string): Posted[];
}

export function boot(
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
      state?: unknown;
      // A window.parent that delivers, for a page wired to a host (see frameLink).
      parent?: Json;
   } = {},
): Boot {
   const win: Json = new Window({
      url: opts.url ?? PAGE_URL,
      settings: { disableIframePageLoading: true },
   });
   openWindows.add(win);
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
   const parent = opts.parent ?? {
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
      return fetchResponse(replies.shift() ?? rowsResult(1));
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

   // The session history entry's state, as a reload of that entry finds it.
   if (opts.state !== undefined) {
      win.history.replaceState(opts.state, "", win.location.href);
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
         const hostId = o.hostId ?? "h1";
         const h: Hello = {
            n: hellos.length + 1,
            hostId,
            seq: o.seq ?? hellos.filter((x) => x.hostId === hostId).length + 1,
            channel,
            host: channel.port1,
         };
         channel.port2.onSent = (msg) => posted.push({ msg, port: h.n });
         hellos.push(h);
         send(
            "data" in o
               ? o.data
               : envelope("hello", { payload: { host: h.hostId, n: h.seq } }),
            o.origin ?? HOST,
            o.source ?? parent,
            o.ports ?? [channel.port2],
         );
         return h;
      },
      proofReply: (h, payload) =>
         toPage(
            envelope("hello", { id: proofOf(h).id, reply: true, payload }),
            h,
         ),
      bind: (h = hellos.at(-1)!, payload = {}) =>
         toPage(
            envelope("hello", {
               id: proofOf(h).id,
               reply: true,
               payload: { kind: "bind", givens: {}, ...payload },
            }),
            h,
         ),
      toPage,
      proofOf,
      postedOfType: (type: string) => posted.filter((p) => p.msg.type === type),
   };
}

// A host page that has loaded publisher.js, with a slot to embed in.
export function bootHost() {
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

// A page document loaded in the frame: a reload is another of these on the same link.
export function pageIn(
   link: FrameLink,
   src: string,
   opts: { loading?: boolean } = {},
) {
   const page = boot({
      url: src,
      parent: link.parent,
      ancestorOrigins: [HOST],
      loading: opts.loading,
   });
   link.pageWin = page.win;
   return page;
}

export interface E2eHost {
   iframe: Json;
   nonce: string;
   src: string;
   send(type: string, payload?: unknown): Promise<unknown>;
   on(type: string, fn: (payload: unknown) => unknown): () => void;
   destroy(): void;
   load(): void;
}
export type MountHost = (
   hostPage: Boot,
   link: FrameLink,
   options?: Json,
   again?: E2eHost,
) => E2eHost;

export const vanilla: MountHost = (hostPage, link, options = {}) => {
   const handle = hostPage.Publisher.embed("#slot", {
      src: E2E_SRC,
      ...options,
   });
   Object.defineProperty(handle.iframe, "contentWindow", {
      value: link.child,
   });
   const src = handle.iframe.getAttribute("src");
   return {
      iframe: handle.iframe,
      nonce: /publisher-nonce=([0-9a-f]+)$/.exec(src)![1],
      src,
      send: handle.send,
      on: handle.on,
      destroy: handle.destroy,
      load: () => handle.iframe.dispatchEvent(new hostPage.win.Event("load")),
   };
};

// Given `again`, a bridge created anew on the frame that host had: a remount.
export const sdk: MountHost = (hostPage, link, options = {}, again) => {
   const iframe =
      again?.iframe ?? hostPage.win.document.createElement("iframe");
   const nonce = again?.nonce ?? createDataAppNonce();
   if (!again) {
      iframe.setAttribute("src", withDataAppNonce(E2E_SRC, nonce));
      Object.defineProperty(iframe, "contentWindow", { value: link.child });
   }
   const bridge = createDataAppBridge(iframe, {
      src: E2E_SRC,
      nonce,
      ...options,
   });
   return {
      iframe,
      nonce,
      src: iframe.getAttribute("src"),
      send: (type, payload) => bridge.send(type as never, payload as never),
      on: (type, fn) => bridge.on(type as never, fn as never),
      destroy: () => bridge.destroy(),
      load: () => iframe.dispatchEvent(new hostPage.win.Event("load")),
   };
};
