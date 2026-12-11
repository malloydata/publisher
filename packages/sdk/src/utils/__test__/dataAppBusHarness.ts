// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What the host specs share: a fake MessagePort with a browser's semantics, the task queue the ports
// and windows deliver through (and the hook that picks which source's task runs next), the frame a
// host is mounted on, the link between a page's window and its host's, and the runner of
// utils/dataAppBus.fixture.json, so the SDK's createDataAppBridge and the vanilla Publisher.embed
// are held to one list of steps. Imported by dataAppBridge.spec.ts and, by relative path, the
// server's runtime specs. It sits under __test__ so the build, the declaration emit and the bundle
// leave it out.

import { expect, it } from "bun:test";

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type Json = any;

export const plain = (v: unknown): Json => JSON.parse(JSON.stringify(v));

export const envelope = (type: string, extra: Json = {}) => ({
   protocol: "publisher",
   v: 1,
   type,
   ...extra,
});

// A browser runs each delivered message as its own task, and a timer's fake clock does not own
// tasks, so they ride a real MessageChannel the specs' fake timers leave alone.
const RealMessageChannel = globalThis.MessageChannel;
const hop = () =>
   new Promise<void>((resolve) => {
      const c = new RealMessageChannel();
      c.port1.onmessage = () => {
         c.port1.close();
         resolve();
      };
      c.port2.postMessage(null);
   });

interface Task {
   source: unknown;
   run: () => void;
}
const tasks: Task[] = [];

// Picks which source's head task runs next when more than one source has one: given those sources, in the
// order their heads were queued, the index to run. Unset, the first-queued task runs.
export type TaskChooser = (sources: readonly unknown[]) => number;
let chooser: TaskChooser | null = null;
export function chooseTasks(next: TaskChooser | null) {
   chooser = next;
}

// Queues `run` as a task of `source`, and drains one task per real macrotask.
export function queueTask(source: unknown, run: () => void) {
   tasks.push({ source, run });
   void hop().then(() => {
      const heads = tasks.filter(
         (t, i) => tasks.findIndex((o) => o.source === t.source) === i,
      );
      const next =
         heads.length > 1 && chooser
            ? heads[chooser(heads.map((t) => t.source))]
            : tasks[0];
      if (!next) return;
      tasks.splice(tasks.indexOf(next), 1);
      next.run();
   });
}

// Runs every queued task, and what they queue in turn, and the microtasks between them.
export async function settleTasks() {
   for (let quiet = 0; quiet < 2; ) {
      await hop();
      quiet = tasks.length === 0 ? quiet + 1 : 0;
   }
}

// A MessagePort as a browser has it, enough for the bus: messages queue until onmessage is set and
// are then delivered one task each, a closed port (or one whose peer closed) drops them silently, a
// payload that cannot be structured-cloned throws DataCloneError, and a transferred port is
// detached, taking what it had queued with it.
export class FakePort {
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
      if (fn) this.inbox.forEach(() => this.schedule());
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
      this.inbox.push(data);
      if (this.handler) this.schedule();
   }
   private schedule() {
      queueTask(this, () => {
         if (this.closed || !this.handler || this.inbox.length === 0) return;
         this.handler({ data: this.inbox.shift() });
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
      moved.inbox = this.inbox;
      this.inbox = [];
      if (this.peer) this.peer.peer = moved;
      this.peer = null;
      this.detached = true;
      return moved;
   }
}
export class FakeMessageChannel {
   port1 = new FakePort();
   port2 = new FakePort();
   constructor() {
      this.port1.peer = this.port2;
      this.port2.peer = this.port1;
   }
}

// The frame a host is mounted on, driven from the page's side of each channel the host opens.
// `transcript` is everything the host posted, in order: window messages ("window") and messages
// on a port ("p1" for the first hello's, ...). `nonceOf` is read when the page proves itself.
export interface BusFrame {
   child: {
      postMessage(msg: Json, targetOrigin: string, transfer?: FakePort[]): void;
   };
   transcript: Json[];
   // The page's end of each channel the host opened, in order.
   ends: FakePort[];
   // The labels of channels the host posted on after closing its end: a host only ever speaks on its link's port.
   postedOnClosed: string[];
   pageEnd(label?: string): FakePort;
   ofType(type: string): Json[];
   // The page proving itself on a port (by default the latest hello's), naming the newest hello it has seen (by default the latest's).
   proof(o?: Json): void;
   fromPage(label: string | undefined, data: Json): void;
}

export function fakeFrame(nonceOf: () => string): BusFrame {
   const transcript: Json[] = [];
   const ends: FakePort[] = [];
   const postedOnClosed: string[] = [];
   const child = {
      postMessage(msg: Json, targetOrigin: string, transfer: FakePort[] = []) {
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
            const hostEnd = end.peer!;
            // FakePort calls onSent before its closed check, so a post that is dropped is still seen here.
            hostEnd.onSent = () => {
               if (hostEnd.closed) postedOnClosed.push(via);
            };
         }
      },
   };
   const pageEnd = (label?: string) =>
      ends[label ? Number(label.slice(1)) - 1 : ends.length - 1];
   return {
      child,
      transcript,
      ends,
      postedOnClosed,
      pageEnd,
      ofType: (type) => transcript.filter((t) => t.type === type),
      proof: (o = {}) => {
         const label = o.port ?? `p${ends.length}`;
         const hellos = transcript.filter(
            (t) => t.via === "window" && t.type === "hello",
         );
         const payload: Json = {
            nonce: o.nonce === undefined ? nonceOf() : o.nonce,
            handles: o.handles ?? [],
            n: o.n === undefined ? hellos.at(-1)?.payload.n : o.n,
         };
         if (o.nonce === null) delete payload.nonce;
         if (o.n === null) delete payload.n;
         pageEnd(label).postMessage(
            envelope("hello", { id: o.id ?? `proof-${label}`, payload }),
         );
      },
      fromPage: (label, data) => pageEnd(label).postMessage(data),
   };
}

// The page's window and the host's, joined as a browser joins an iframe and its parent: a window post is
// a task of the receiving window's own source, arriving stamped with its origin and source, and a
// transferred port arrives detached. A message goes to the window the frame held when it was posted, and is
// dropped if another has replaced it by delivery, as a browser drops one for a document that navigated away.
export interface FrameLink {
   pageWin: Json | null;
   // Navigates away: closes the ports the current page window holds, as tearing the document down does.
   unload(): void;
   // What the host sees as iframe.contentWindow, and what the page sees as window.parent.
   child: Json;
   parent: Json;
}
export function frameLink(
   hostWin: Json,
   hostOrigin: string,
   pageOrigin: string,
): FrameLink {
   const toPage = Symbol("window messages to the page");
   const toHost = Symbol("window messages to the host");
   const held: FakePort[] = [];
   const link: FrameLink = {
      pageWin: null,
      child: null,
      parent: null,
      unload() {
         held.splice(0).forEach((port) => port.close());
         link.pageWin = null;
      },
   };
   link.child = {
      postMessage(msg: Json, targetOrigin: string, transfer: FakePort[] = []) {
         const ports = transfer.map((port) => port.transfer());
         const data = structuredClone(msg);
         const win = link.pageWin;
         queueTask(toPage, () => {
            if (!win || win !== link.pageWin) return;
            if (targetOrigin !== "*" && targetOrigin !== pageOrigin) return;
            held.push(...ports);
            win.dispatchEvent(
               new win.MessageEvent("message", {
                  data,
                  origin: hostOrigin,
                  source: link.parent,
                  ports,
               }),
            );
         });
      },
   };
   link.parent = {
      postMessage(msg: Json, targetOrigin: string) {
         const data = structuredClone(msg);
         queueTask(toHost, () => {
            if (targetOrigin !== "*" && targetOrigin !== hostOrigin) return;
            hostWin.dispatchEvent(
               new hostWin.MessageEvent("message", {
                  data,
                  origin: pageOrigin,
                  source: link.child,
               }),
            );
         });
      },
   };
   return link;
}

// A host under test: the frame it is mounted on, and the API both hosts share.
export interface BusHost extends BusFrame {
   nonce: string;
   send(type: string, payload?: unknown): Promise<unknown>;
   on(type: string, fn: (payload: unknown) => unknown): () => void;
   destroy(): void;
   // A window message the host's window receives; by default from the frame, at the app origin.
   fromChild(data: Json, origin?: string, source?: unknown): void;
   // The frame's load event.
   load(): void;
}

// One test's world: a fresh host per mount, and the clock and the microtasks it runs on.
export interface BusFixtureEnv {
   mount(options: { getToken?: () => string | Promise<string> }): BusHost;
   advance(ms: number): Promise<void>;
   settle(): Promise<void>;
}

// "$NONCE", "$HOST" and "$ID" in the fixture stand for the host's nonce, its hello `host` id and the last request's id.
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
// A payload's "$UNCLONEABLE" (a function), "$BIGINT", "$UNDEFINED", "$DATE", "$NAN", "$INFINITY", "$SPARSE", "$INSTANCE", "$TOJSON" (an object whose non-enumerable toJSON returns a string), "$CYCLE" (an object holding itself) and "$DEEP" (objects nested too deep for the stack to walk), whatever its depth: values a host's givens.set refuses, though most can be cloned. "$SHARED" is one object that every "$SHARED" stands for, which a host accepts.
const shared = { n: 1 };
const nonJson = (v: unknown): unknown => {
   if (v === "$SHARED") return shared;
   if (v === "$DEEP") {
      let deep: Json = { leaf: true };
      for (let i = 0; i < 200_000; i++) deep = { d: deep };
      return deep;
   }
   if (v === "$UNCLONEABLE") return () => {};
   if (v === "$BIGINT") return 1n;
   if (v === "$UNDEFINED") return undefined;
   if (v === "$DATE") return new Date(0);
   if (v === "$NAN") return NaN;
   if (v === "$INFINITY") return Infinity;
   if (v === "$SPARSE") return new Array(2);
   if (v === "$INSTANCE") return new (class Given {})();
   if (v === "$TOJSON") {
      return Object.defineProperty({ a: 1 }, "toJSON", { value: () => "text" });
   }
   if (v === "$CYCLE") {
      const loop: Json = {};
      loop.self = loop;
      return loop;
   }
   if (Array.isArray(v)) return v.map(nonJson);
   if (v && typeof v === "object") {
      return Object.fromEntries(
         Object.entries(v).map(([k, x]) => [k, nonJson(x)]),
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
   errorMessage: t.errorMessage ?? t.error?.message,
   ports: t.ports,
   targetOrigin: t.targetOrigin,
});
// Whether `fn` throws a TypeError at once. A promise it returns, rejected or not, is not a refusal:
// the contract is a synchronous throw, before a request exists.
const refuses = (fn: () => unknown) => {
   try {
      const result = fn() as { catch?: (f: () => void) => void } | undefined;
      result?.catch?.(() => {});
   } catch (e) {
      return (e as Error).name === "TypeError";
   }
   return false;
};

// Registers a test for every offer, every name rule and every scenario of the fixture.
export function describeBusFixture(fixture: Json, newEnv: () => BusFixtureEnv) {
   for (const c of fixture.offers) {
      it(`offer: ${c.name}`, () => {
         const host = newEnv().mount({});
         host.fromChild(
            c.message,
            c.origin,
            c.source === "iframe" ? host.child : { postMessage() {} },
         );
         expect(host.ofType("hello")).toHaveLength(c.hello ? 1 : 0);
      });
   }

   it("hello: each host instance names itself with a fresh random id, and numbers its hellos from 1", () => {
      const env = newEnv();
      const hosts = [env.mount({}), env.mount({})];
      for (const host of hosts) {
         host.load();
         host.load();
      }
      const payloads = hosts.map((host) =>
         host.ofType("hello").map((t) => t.payload),
      );
      for (const [i, list] of payloads.entries()) {
         expect(list.map((p) => p.n)).toEqual([1, 2]);
         expect(list[0].host).toMatch(/^[0-9a-f]{32}$/);
         expect(list[1].host).toBe(list[0].host);
         hosts[i].destroy();
      }
      expect(payloads[0][0].host).not.toBe(payloads[1][0].host);
   });

   for (const [what, rules] of Object.entries(fixture.names) as [
      string,
      Json,
   ][]) {
      it(`names: host.${what} takes ${rules.allowed.join(", ")} and refuses the rest`, () => {
         const host = newEnv().mount({});
         const call = (type: string) =>
            what === "send" ? host.send(type, {}) : host.on(type, () => {});
         for (const type of rules.allowed) {
            expect(() => {
               const r = call(type) as { catch?: (f: () => void) => void };
               if (typeof r?.catch === "function") r.catch(() => {});
            }).not.toThrow();
         }
         for (const type of rules.refused) {
            expect(refuses(() => call(type))).toBe(true);
         }
         host.destroy();
      });
   }

   for (const c of fixture.scenarios) {
      it(`scenario: ${c.name}`, async () => {
         const env = newEnv();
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
                    if (c.getToken === "throws") {
                       throw new Error("token endpoint said 500 for secret-42");
                    }
                    if (c.getToken === "empty") return "";
                    if (c.getToken === "number") return 5 as never;
                    if (c.getToken === "deferred") {
                       return new Promise<string>((resolve, reject) =>
                          deferred.push({ resolve, reject }),
                       );
                    }
                    return c.getToken as string;
                 };
         const m = env.mount(getToken ? { getToken } : {});
         const seen: Record<string, unknown[]> = {};
         for (const type of c.on ?? []) {
            seen[type] = [];
            m.on(type, (p: unknown) => {
               seen[type].push(plain(p));
               return type in (c.returns ?? {})
                  ? nonJson(c.returns[type])
                  : undefined;
            });
         }
         type Outcome = { value: unknown } | { error: Json };
         const sends: Record<string, { done: Outcome | null }> = {};
         let mark = 0;
         const lastRequestId = () =>
            [...m.transcript]
               .reverse()
               .find((t) => t.id !== undefined && !t.reply)?.id;
         const subs = () => ({
            $NONCE: m.nonce,
            $HOST: m.transcript.find(
               (t) => t.via === "window" && t.type === "hello",
            )?.payload.host,
            $ID: lastRequestId(),
         });

         for (const step of c.steps) {
            if (step.load) m.load();
            else if (step.offer) {
               const o = step.offer;
               m.fromChild(
                  o.message === undefined
                     ? envelope("offer")
                     : fill(o.message, subs()),
                  o.origin,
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
               const payload = nonJson(step.send.payload);
               const apply = () => {
                  for (const { path, to } of step.send.afterSend ?? []) {
                     let at = payload as Json;
                     for (const key of path.slice(0, -1)) at = at[key];
                     at[path[path.length - 1]] = nonJson(to);
                  }
               };
               try {
                  m.send(step.send.type, payload).then(
                     (value: unknown) => (state.done = { value }),
                     (error: Json) => (state.done = { error }),
                  );
               } catch (error) {
                  state.done = { error: error as Json };
               }
               apply();
            } else if (step.advance !== undefined) {
               await env.advance(step.advance);
            } else if (step.destroy) m.destroy();
            else if (step.resolveToken !== undefined) {
               deferred.splice(0).forEach((d) => d.resolve(step.resolveToken));
            } else if (step.rejectToken) {
               deferred.splice(0).forEach((d) => d.reject(new Error("no")));
            } else if (step.forget) mark = m.transcript.length;
            await env.settle();
            expect(m.postedOnClosed).toEqual([]);

            if (step.expect) {
               const got = m.transcript.slice(mark).map(shape);
               mark = m.transcript.length;
               // A window post is expected at the app origin unless the step names another.
               const want = (fill(step.expect, subs()) as Json[]).map((t) =>
                  shape(
                     t.via === "window"
                        ? { targetOrigin: fixture.appOrigin, ...t }
                        : t,
                  ),
               );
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
}
