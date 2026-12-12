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
import {
   type BusHost,
   describeBusFixture,
   envelope,
   fakeFrame,
   FakeMessageChannel,
   type Json,
   plain,
   settleTasks as settle,
} from "./__test__/dataAppBusHarness";
import {
   createDataAppBridge,
   createDataAppNonce,
   type DataAppBridge,
   type DataAppBridgeOptions,
   PublisherBridgeError,
   type PublisherHelloReply,
   type PublisherPayloads,
   type PublisherReply,
   withDataAppNonce,
} from "./dataAppBridge";
import fixture from "./dataAppBus.fixture.json";

const APP = fixture.appOrigin;
const SRC = `${APP}/environments/e/packages/p/index.html`;

const advance = (ms: number) =>
   (
      jest as unknown as { advanceTimersByTime(ms: number): void }
   ).advanceTimersByTime(ms);
// What a promise has settled to once the microtasks have run. One that may not settle reads as pending and fails its
// assertion by name, where awaiting it would fail only at the test timeout.
async function outcome(promise: Promise<unknown>): Promise<Json> {
   let result: Json = { pending: true };
   promise.then(
      (value) => (result = { value }),
      (error) => (result = { error }),
   );
   await settle();
   return result;
}

// The iframe a bridge is created on, and the frame the page's end of each channel hangs off. A
// remount creates a second bridge on the same one.
function frameEl(iframeSrc?: string) {
   const el = {
      iframe: document.createElement("iframe"),
      bridge: undefined as DataAppBridge | undefined,
      frame: undefined as unknown as ReturnType<typeof fakeFrame>,
   };
   el.frame = fakeFrame(() => el.bridge!.nonce);
   // The DOM's own contentWindow would check origins and stamp source and origin itself.
   Object.defineProperty(el.iframe, "contentWindow", { value: el.frame.child });
   if (iframeSrc !== undefined) el.iframe.setAttribute("src", iframeSrc);
   return el;
}

let live: DataAppBridge[] = [];
const realChannel = globalThis.MessageChannel;

// A bridge on an iframe whose contentWindow is the fake frame; messages for the host's window are hand-built MessageEvents.
function mount(
   opts: DataAppBridgeOptions = { src: SRC },
   iframeSrc?: string,
   el = frameEl(iframeSrc),
) {
   const bridge = (el.bridge = createDataAppBridge(el.iframe, opts));
   live.push(bridge);
   const fromChild = (
      data: unknown,
      origin: string = APP,
      source: unknown = el.frame.child,
   ) =>
      window.dispatchEvent(
         new MessageEvent("message", {
            data,
            origin,
            source: source as Window,
         }),
      );
   // The generic send and on take only the names the types allow, and the specs also drive the ones they refuse.
   const host: BusHost = {
      ...el.frame,
      nonce: bridge.nonce,
      send: (type, payload) => bridge.send(type as never, payload as never),
      on: (type, fn) => bridge.on(type as never, fn as never),
      destroy: () => bridge.destroy(),
      fromChild,
      load: () => el.iframe.dispatchEvent(new Event("load")),
   };
   return { ...host, bridge, iframe: el.iframe };
}

beforeEach(() => {
   jest.useFakeTimers();
   globalThis.MessageChannel = FakeMessageChannel as never;
});
afterEach(() => {
   live.forEach((b) => b.destroy());
   live = [];
   globalThis.MessageChannel = realChannel;
   jest.useRealTimers();
});

describe("createDataAppBridge", () => {
   it("needs an origin, and one a post can name", () => {
      const iframe = document.createElement("iframe");
      expect(() => createDataAppBridge(iframe)).toThrow(TypeError);
      expect(() =>
         createDataAppBridge(iframe, { src: "data:text/html,hi" }),
      ).toThrow("http(s) origin");
      for (const src of [
         "ftp://files.example.com/p",
         "ws://app.example.com/p",
      ]) {
         expect(() => createDataAppBridge(iframe, { src })).toThrow(
            "http(s) origin",
         );
      }
      expect(() =>
         createDataAppBridge(iframe, {
            src: "blob:https://app.example.com/0d5c1d2e",
         }).destroy(),
      ).not.toThrow();
      // there is no isolate option: it neither relaxes the origin nor makes a post go to "*"
      expect(() =>
         createDataAppBridge(iframe, { isolate: true } as DataAppBridgeOptions),
      ).toThrow(TypeError);
   });

   it("refuses a blank src or origin, which would resolve against the host's own URL and trust its origin", () => {
      const iframe = document.createElement("iframe");
      for (const opts of [
         { src: "" },
         { src: "   " },
         { origin: "" },
         { origin: "\n" },
         { src: SRC, origin: "" },
         { src: "", origin: APP },
      ]) {
         expect(() => createDataAppBridge(iframe, opts)).toThrow(TypeError);
      }
      expect(live).toEqual([]);
   });

   it("takes a URL for src as it takes a string, and still refuses an object that is neither", () => {
      const m = mount({ src: new URL(SRC) });
      m.load();
      expect(m.transcript[0].targetOrigin).toBe(APP);
      expect(() =>
         createDataAppBridge(document.createElement("iframe"), {
            src: {} as never,
         }),
      ).toThrow(TypeError);
   });

   it("resolves a relative src or origin against the host document's base URI, as the iframe itself would", () => {
      const base = document.createElement("base");
      base.setAttribute("href", `${APP}/dir/`);
      document.head.appendChild(base);
      try {
         for (const opts of [
            { src: "environments/e/packages/p/index.html" },
            { origin: "/elsewhere" },
         ]) {
            const m = mount(opts);
            m.load();
            expect(m.transcript[0].targetOrigin).toBe(APP);
         }
      } finally {
         base.remove();
      }
   });

   it("takes the origin from src or from origin, and posts only to it", () => {
      const a = mount({ src: SRC });
      const b = mount({ origin: `${APP}/ignored/path` });
      for (const m of [a, b]) {
         m.load();
         expect(m.transcript).toHaveLength(1);
         expect(m.transcript[0].targetOrigin).toBe(APP);
      }
   });

   it("never includes the nonce, an auth.token push or a ready, and targets the page's exact origin for every window post", async () => {
      const m = mount({ src: SRC, getToken: () => "tok" });
      m.bridge.on("app.ask", () => 1);
      m.load();
      m.proof({ handles: ["givens.set"] });
      const sent = m.bridge.send("app.ping");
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
      m.bridge.destroy();
      await sent.catch(() => {});
   });
});

describe("the nonce", () => {
   it("is a fresh random value per bridge, or the one it is given", () => {
      const a = mount();
      const b = mount();
      expect(a.bridge.nonce).toMatch(/^[0-9a-f]{32}$/);
      expect(a.bridge.nonce).not.toBe(b.bridge.nonce);
      expect(mount({ src: SRC, nonce: "fixed" }).bridge.nonce).toBe("fixed");
   });

   it("refuses a blank or non-string nonce at creation, which a same-origin document could match without ever seeing the real one", () => {
      const iframe = document.createElement("iframe");
      const listen = spyOn(window, "addEventListener");
      try {
         for (const nonce of ["", "   ", "\n", null, 0, 5, {}, ["n"]]) {
            expect(() =>
               createDataAppBridge(iframe, { src: SRC, nonce } as never),
            ).toThrow(TypeError);
         }
         expect(listen).not.toHaveBeenCalled();
      } finally {
         listen.mockRestore();
      }
   });

   it("createDataAppNonce is random hex", () => {
      expect(createDataAppNonce()).toMatch(/^[0-9a-f]{32}$/);
      expect(createDataAppNonce()).not.toBe(createDataAppNonce());
   });

   it("withDataAppNonce keeps every other fragment byte and replaces an old nonce", () => {
      expect(withDataAppNonce(SRC, "n1")).toBe(`${SRC}#publisher-nonce=n1`);
      expect(withDataAppNonce(`${SRC}#/route`, "n1")).toBe(
         `${SRC}#/route&publisher-nonce=n1`,
      );
      expect(
         withDataAppNonce(`${SRC}?x=1#a=1&publisher-nonce=old&b=2`, "n1"),
      ).toBe(`${SRC}?x=1#a=1&b=2&publisher-nonce=n1`);
      expect(withDataAppNonce(`${SRC}#publisher-nonce=old`, "n1")).toBe(
         `${SRC}#publisher-nonce=n1`,
      );
   });

   it("withDataAppNonce encodes the nonce, so a stray character cannot end the parameter or the fragment", () => {
      const odd = "a b&c#d=e%f";
      const url = withDataAppNonce(SRC, odd);
      expect(url).toBe(`${SRC}#publisher-nonce=a%20b%26c%23d%3De%25f`);
      const read = /[#&]publisher-nonce=([^&]*)/.exec(new URL(url).hash)![1];
      expect(decodeURIComponent(read)).toBe(odd);
   });
});

describe("a frame that had already loaded, and a remount", () => {
   it("is greeted at creation, and a frame with no src, or still on about:blank, is not", () => {
      const loaded = mount({ src: SRC }, `${SRC}#publisher-nonce=n`);
      expect(loaded.transcript).toEqual([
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
      expect(mount({ src: SRC }).transcript).toEqual([]);
      expect(mount({ src: SRC }, "").transcript).toEqual([]);
      expect(mount({ src: SRC }, "about:blank").transcript).toEqual([]);
   });

   it("says hello once at creation and once more on each load, and never retries", () => {
      const m = mount({ src: SRC }, `${SRC}#publisher-nonce=n`);
      advance(10000);
      expect(m.ofType("hello")).toHaveLength(1);
      m.load();
      expect(m.ofType("hello")).toHaveLength(2);
   });

   it("is proved to afresh by a page whose bridge was created again on the same iframe with the same nonce, and binds it", async () => {
      const nonce = createDataAppNonce();
      const src = withDataAppNonce(SRC, nonce);
      const el = frameEl(src);
      const first = mount(
         { src, nonce, getToken: () => "tok-1" },
         undefined,
         el,
      );
      first.proof({ handles: ["givens.set"] });
      await settle();
      first.destroy();
      expect(el.frame.ends[0].peer!.closed).toBe(true);

      const mark = el.frame.transcript.length;
      const second = mount(
         { src, nonce, getToken: () => "tok-2" },
         undefined,
         el,
      );
      expect(second.nonce).toBe(first.nonce);
      second.proof({ handles: ["givens.set"] }); // the same page, proving to its new host
      await settle();
      const since = el.frame.transcript.slice(mark);
      expect(since.map((t) => [t.via, t.type, !!t.reply])).toEqual([
         ["window", "hello", false],
         ["p2", "hello", true],
      ]);
      expect(since[1].payload).toEqual({
         kind: "bind",
         token: "tok-2",
         givens: {},
      });
      expect(since[0].payload.host).not.toBe(
         el.frame.transcript[0].payload.host,
      );
      expect(await outcome(second.bridge.ready)).toEqual({
         value: { handles: ["givens.set"] },
      });
   });
});

describe("what a host may send and listen for", () => {
   it("throws a TypeError at once, with no promise made, for a type that is not a string or not allowed", () => {
      const m = mount();
      for (const type of [5, undefined, null, {}, "", "app", "app.", "hello"]) {
         // a block body: toThrow waits for a promise the callback returns, and a send wrongly accepted settles only in 5 s
         expect(() => {
            m.bridge.send(type as never).catch(() => {});
         }).toThrow(TypeError);
         expect(() => m.bridge.on(type as never, () => {})).toThrow(TypeError);
      }
      expect(m.transcript).toEqual([]);
   });

   it("lets send take app.* and givens.set, and on take app.* and the page's four events", () => {
      const m = mount();
      for (const type of ["app.x", "givens.set"]) {
         // a block body: toThrow waits for a promise the callback returns, and this one only settles in 5 s
         expect(() => {
            m.bridge.send(type as never).catch(() => {});
         }).not.toThrow();
      }
      for (const type of [
         "app.x",
         "query.ran",
         "givens.changed",
         "version.unavailable",
         "handles.changed",
      ]) {
         expect(() => m.bridge.on(type as never, () => {})).not.toThrow();
      }
      expect(() => m.bridge.on("givens.set" as never, () => {})).toThrow(
         TypeError,
      );
   });

   it("types send and on to the names they take, and still throws for an untyped caller", () => {
      const m = mount();
      m.bridge.send("givens.set", { givens: { a: 1 } }).catch(() => {});
      m.bridge.send("app.x").catch(() => {});
      m.bridge.on("query.ran", (p) => p.rowCount);
      m.bridge.on("givens.changed", (p) => p.givens);
      m.bridge.on("version.unavailable", (p) => p.reason);
      m.bridge.on("handles.changed", (p) => p.handles);
      m.bridge.on("app.x", () => {});
      expect(() => {
         // @ts-expect-error hello is Publisher's, not a name a host may send
         m.bridge.send("hello").catch(() => {});
      }).toThrow(TypeError);
      expect(() => {
         // @ts-expect-error givens.changed is the page's event, not a host's
         m.bridge.send("givens.changed").catch(() => {});
      }).toThrow(TypeError);
      // @ts-expect-error givens.set goes to the page; a host does not listen for it
      expect(() => m.bridge.on("givens.set", () => {})).toThrow(TypeError);
      // @ts-expect-error auth.token.request is answered by the bridge itself
      expect(() => m.bridge.on("auth.token.request", () => {})).toThrow(
         TypeError,
      );
   });

   it("types a hello by what it carries: the window hello {host, n}, the proof, and the bind, whose givens are always there", () => {
      // @ts-expect-error a reply with no kind is not a bind
      const unkinded: PublisherHelloReply = { token: "t", givens: {} };
      // @ts-expect-error a bind always carries givens
      const noGivens: PublisherHelloReply = { kind: "bind" };
      // Parameters, so that nothing is narrowed by an assignment before the check.
      const narrows = (hello: PublisherPayloads["hello"]) => {
         // @ts-expect-error a window hello or a proof has no token: the bind is a reply, not a request
         void hello.token;
      };
      narrows({ host: "h", n: 1 });
      // @ts-expect-error the bind is the reply to the proof, not a hello a host or a page sends
      narrows({ kind: "bind", givens: {} });
      expect([unkinded, noGivens].length).toBe(2);
   });

   it("types a reply by what answers its request: the token, the applied givens and the bind", () => {
      const head = { protocol: "publisher", v: 1, id: 1, reply: true } as const;
      const token: PublisherReply<"auth.token.request"> = {
         ...head,
         type: "auth.token.request",
         payload: { token: "t" },
      };
      const applied: PublisherReply<"givens.set"> = {
         ...head,
         type: "givens.set",
         payload: { applied: true, givens: { a: 1 } },
      };
      const bind: PublisherReply<"hello"> = {
         ...head,
         type: "hello",
         payload: { kind: "bind", token: "t", givens: {} },
      };
      const custom: PublisherReply<"app.x"> = {
         ...head,
         type: "app.x",
         payload: { anything: 1 },
      };
      const noToken: PublisherReply<"auth.token.request"> = {
         ...head,
         type: "auth.token.request",
         // @ts-expect-error a token reply carries a token
         payload: {},
      };
      const proof: PublisherReply<"hello"> = {
         ...head,
         type: "hello",
         // @ts-expect-error the proof is a request's payload, not a reply's
         payload: { nonce: "n", handles: [], n: 1 },
      };
      expect([token, applied, bind, custom, noToken, proof]).toHaveLength(6);
   });
});

describe("ready and handles", () => {
   it("resolves with the first proof's handles once the nonce is proven, and not before", async () => {
      const m = mount();
      let settled = false;
      m.bridge.ready.then(() => (settled = true));
      m.load();
      m.proof({ nonce: "wrong", handles: ["app.no"] });
      await settle();
      expect(settled).toBe(false);
      expect(m.bridge.handles()).toEqual([]);
      m.proof({ handles: ["app.x", "givens.set"] });
      await settle();
      expect(settled).toBe(true);
      const first = { value: { handles: ["app.x", "givens.set"] } };
      expect(await outcome(m.bridge.ready)).toEqual(first);
      // a later proof does not change what it resolved with
      m.load();
      m.proof({ handles: [] });
      await settle();
      expect(await outcome(m.bridge.ready)).toEqual(first);
   });

   it("reports what the page last said it handles, as a copy", async () => {
      const m = mount();
      expect(m.bridge.handles()).toEqual([]);
      m.load();
      m.proof({ handles: ["app.x"] });
      await settle();
      expect(m.bridge.handles()).toEqual(["app.x"]);
      const copy = m.bridge.handles();
      copy.push("mutated");
      expect(m.bridge.handles()).toEqual(["app.x"]);
      m.fromPage(
         undefined,
         envelope("handles.changed", { payload: { handles: ["app.y"] } }),
      );
      await settle();
      expect(m.bridge.handles()).toEqual(["app.y"]);
   });

   it("rejects ready when destroyed first, with no unhandled rejection for a host that never awaits it", async () => {
      const m = mount();
      const ready = outcome(m.bridge.ready);
      m.bridge.destroy();
      const err = (await ready).error as Json;
      expect(err).toBeInstanceOf(PublisherBridgeError);
      expect(err.message).toContain("destroyed");
      mount().bridge.destroy();
      await settle();
   });

   it("leaves a settled ready alone on destroy", async () => {
      const m = mount();
      m.load();
      m.proof();
      await settle();
      m.bridge.destroy();
      expect(await outcome(m.bridge.ready)).toEqual({ value: { handles: [] } });
   });
});

describe("the token", () => {
   it("is asked of getToken through the options on every call, so a swapped one is heard", async () => {
      const seen: unknown[] = [];
      const opts: Json = {
         src: SRC,
         marker: "mine",
         getToken(this: Json) {
            seen.push(this.marker);
            return "tok-first";
         },
      };
      const m = mount(opts);
      m.load();
      m.proof();
      await settle();
      expect(m.ofType("hello").find((t) => t.reply)!.payload).toEqual({
         kind: "bind",
         token: "tok-first",
         givens: {},
      });
      expect(seen).toEqual(["mine"]);

      opts.getToken = () => "tok-swapped";
      m.fromPage(undefined, envelope("auth.token.request", { id: "r1" }));
      await settle();
      expect(m.ofType("auth.token.request")[0].payload).toEqual({
         token: "tok-swapped",
      });
   });

   it("is not asked for at all by a bridge with no getToken, and the page's request is unhandled", async () => {
      const m = mount();
      m.load();
      m.proof();
      m.fromPage(undefined, envelope("auth.token.request", { id: "r1" }));
      await settle();
      expect(m.ofType("hello").find((t) => t.reply)!.payload).toEqual({
         kind: "bind",
         givens: {},
      });
      expect(m.ofType("auth.token.request")[0].error.code).toBe("unhandled");
   });
});

describe("a port the host has closed", () => {
   it("is ignored if something still reaches its handler, whether it was a candidate or the link", async () => {
      let tokens = 0;
      const m = mount({ src: SRC, getToken: () => `t${++tokens}` });
      const seen: Json[] = [];
      m.bridge.on("givens.changed", (p) => seen.push(plain(p)));
      const proofOn = (n: number) =>
         envelope("hello", {
            id: "x",
            payload: { nonce: m.nonce, handles: [], n },
         });
      m.load();
      for (let i = 0; i < 4; i++) m.fromChild(envelope("offer")); // the fifth hello closes the oldest, unproved, port
      // a browser would drop this; the host must not rely on that
      m.ends[0].peer!.onmessage!({ data: proofOn(1) });
      await settle();
      expect(tokens).toBe(0);
      expect(m.transcript.filter((t) => t.via === "p1")).toEqual([]);

      m.proof({ port: "p2" });
      await settle();
      m.load();
      m.proof(); // the sixth hello's page: the link moves, and the second port closes
      await settle();
      expect(tokens).toBe(2);
      m.ends[1].peer!.onmessage!({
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
});

describe("a handler that throws", () => {
   it("is reported with console.error when the page sent an event, and the other handlers still run", async () => {
      const spy = spyOn(console, "error").mockImplementation(() => {});
      try {
         const m = mount();
         const seen: Json[] = [];
         m.bridge.on("app.x", () => {
            throw new Error("bad handler");
         });
         m.bridge.on("app.x", (p) => seen.push(plain(p)));
         m.load();
         m.proof();
         await settle();
         m.fromPage("p1", envelope("app.x", { payload: { n: 1 } }));
         await settle();
         expect(seen).toEqual([{ n: 1 }]);
         expect(spy).toHaveBeenCalledTimes(1);
         expect(String(spy.mock.calls[0][0])).toBe(
            "Publisher: a handler for 'app.x' threw",
         );
         expect((spy.mock.calls[0][1] as Error).message).toBe("bad handler");
      } finally {
         spy.mockRestore();
      }
   });
});

describe("what the host tells the page and keeps for itself", () => {
   it("logs a failed getToken and a reply it cannot send with console.error, naming the cause only on the host", async () => {
      const spy = spyOn(console, "error").mockImplementation(() => {});
      try {
         const m = mount({
            src: SRC,
            getToken: () => {
               throw new Error("token endpoint said 500 for secret-42");
            },
         });
         m.bridge.on("app.bad", () => () => {});
         m.load();
         m.proof();
         await settle();
         m.fromPage("p1", envelope("auth.token.request", { id: "t1" }));
         m.fromPage("p1", envelope("app.bad", { id: "r1", payload: {} }));
         await settle();
         const sent = JSON.stringify(m.transcript);
         expect(sent).toContain("getToken failed");
         expect(sent).not.toContain("secret-42");
         // The first is the bind's own token, the second the page's request after it.
         expect(spy.mock.calls.map((c) => String(c[0]))).toEqual([
            "Publisher: getToken failed",
            "Publisher: getToken failed",
            "Publisher: the reply to 'app.bad' failed",
         ]);
         expect((spy.mock.calls[0][1] as Error).message).toContain("secret-42");
         expect((spy.mock.calls[1][1] as Error).message).toContain("secret-42");
      } finally {
         spy.mockRestore();
      }
   });
});

describe("a token that is not a string or is empty", () => {
   it("is a failed getToken: logged at the bind and at the request, answered generically", async () => {
      for (const token of ["", 5, null]) {
         const spy = spyOn(console, "error").mockImplementation(() => {});
         try {
            const m = mount({ src: SRC, getToken: (() => token) as never });
            m.load();
            m.proof();
            await settle();
            m.fromPage("p1", envelope("auth.token.request", { id: "t1" }));
            await settle();
            expect(JSON.stringify(m.transcript)).toContain("getToken failed");
            expect(spy.mock.calls.map((c) => [token, String(c[0])])).toEqual([
               [token, "Publisher: getToken failed"],
               [token, "Publisher: getToken failed"],
            ]);
         } finally {
            spy.mockRestore();
         }
      }
   });
});

describe("send after destroy", () => {
   it("rejects with a PublisherBridgeError, and destroy is idempotent", async () => {
      const m = mount();
      m.bridge.destroy();
      const err = (await outcome(m.bridge.send("app.again"))).error as Json;
      expect(err).toBeInstanceOf(PublisherBridgeError);
      expect(err.message).toContain("destroyed");
      m.bridge.destroy();
   });
});

describe("what the host accepts and does, from the shared fixture", () => {
   it("is about the origin these tests mount at", () => {
      expect(fixture.appOrigin).toBe(APP);
   });

   describeBusFixture(fixture, () => ({
      mount: (options) => mount({ src: SRC, ...options }),
      advance: async (ms) => {
         advance(ms);
         await settle();
      },
      settle,
   }));
});
