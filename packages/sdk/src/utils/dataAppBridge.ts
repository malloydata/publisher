// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Host side of the data-app event bus, for React hosts that own their iframe.
//
// A deliberate duplicate of `Publisher.embed` in packages/server/src/runtime/publisher.js, which
// cannot import TypeScript: the functions share its names, so the two read side by side. Both
// specs run utils/dataAppBus.fixture.json, which is what keeps the two on one protocol.
//
// Window messages carry only the handshake: the page posts `offer`, the host answers every offer
// and every iframe load with `hello`, transferring a fresh MessagePort. All else rides the port.
// The page proves the nonce on it with the request `hello`, and the host sends nothing on a port
// until that checks out, so a document that navigated into the frame gets nothing. The reply to
// the proof is the bind { kind: "bind", token?, givens? }, once per document per host; a later proof
// of that document is answered the ack { kind: "ack" }, which only tells the page the host holds that
// port too. A page binds only on a bind and takes any other reply for an ack.

/** Payload of each known event type. */
export interface PublisherPayloads {
   offer: undefined;
   hello: PublisherHelloProof | PublisherHelloReply | PublisherHelloAck;
   "handles.changed": HandlesPayload;
   "givens.set": PublisherGivensPayload;
   "givens.changed": PublisherGivensPayload;
   "auth.token.request": Record<string, never>;
   "version.unavailable": {
      versionId: string;
      reason: "VERSION_NOT_FOUND" | "VERSION_ARCHIVED";
   };
   "query.ran": PublisherQueryRan;
}

/** An envelope's `type`: the known events, or `app.*` for what a page and its host agree on. */
export type PublisherEventType = keyof PublisherPayloads | `app.${string}`;

/** What the page's first proof and each of its `handles.changed` events carry. */
export interface HandlesPayload {
   /** Event types the page has handlers for. */
   handles: string[];
}

/** The page's request `hello`: it proves the nonce, names the document, and lists its handles. */
export interface PublisherHelloProof extends HandlesPayload {
   nonce: string;
   doc: string;
}

/** The host's reply to the proof, the bind: what the new document starts with. */
export interface PublisherHelloReply {
   kind: "bind";
   token?: string;
   givens?: Record<string, unknown>;
}

/** The host's reply to a proof of a document it already bound: the host holds this port too, and nothing else. */
export interface PublisherHelloAck {
   kind: "ack";
}

export interface PublisherGivensPayload {
   givens: Record<string, unknown>;
}

export interface PublisherQueryRan {
   environment: string;
   package: string;
   modelPath: string;
   sourceName?: string;
   queryName?: string;
   /** Query text, truncated by the runtime. */
   query?: string;
   givens: Record<string, unknown>;
   versionId: string | null;
   rowCount: number | null;
   elapsedMs: number;
}

export type PublisherPayload<T extends PublisherEventType> =
   T extends keyof PublisherPayloads ? PublisherPayloads[T] : unknown;

/** A request or event, in either direction. An `id` makes it a request. */
export interface PublisherEnvelope<
   T extends PublisherEventType = PublisherEventType,
> {
   protocol: "publisher";
   v: 1;
   type: T;
   id?: string | number;
   payload?: PublisherPayload<T>;
}

export type PublisherErrorCode = "unhandled" | "handler_error" | (string & {});

/** The answer to a request: the same `type` and `id`, with a payload or an error. */
export interface PublisherReply<
   T extends PublisherEventType = PublisherEventType,
> extends PublisherEnvelope<T> {
   id: string | number;
   reply: true;
   error?: { code: PublisherErrorCode; message: string };
}

export interface PublisherMessageMeta {
   type: string;
   id?: string | number;
}

/** A handler may return a value (or a promise) to answer a request; events ignore it. */
export type PublisherHandler<
   T extends PublisherEventType = PublisherEventType,
> = (payload: PublisherPayload<T>, meta: PublisherMessageMeta) => unknown;

export interface DataAppBridgeOptions {
   /** The page's URL. Its origin is the only one the bridge accepts and posts to. */
   src?: string;
   /** The page's origin, when `src` is not at hand. */
   origin?: string;
   /**
    * The bearer token for the page: the bind carries it, and the reply to the page's
    * `auth.token.request` does again. It is read from these options on every call, so a
    * host may swap it. Without it that request is answered `unhandled`, so the page's 401
    * fails at once instead of waiting. A call that has not settled in 10 s is dropped: the
    * bind goes without a token, and a late result is ignored.
    */
   getToken?: () => string | Promise<string>;
   /**
    * Defaults to a fresh random value. Pass the nonce the iframe's `src` already carries
    * when the bridge is created again for the same iframe (a React effect that re-runs):
    * the page reads its nonce once, so a new random one would never match it.
    */
   nonce?: string;
}

export interface DataAppBridge {
   nonce: string;
   /**
    * A request to the page, taking `app.*` and `givens.set`; any other type throws a
    * TypeError before a request exists. Waits for a document that has proved the nonce;
    * rejects after 5 s.
    */
   send<T extends "givens.set" | `app.${string}`>(
      type: T,
      payload?: PublisherPayload<T>,
   ): Promise<unknown>;
   /**
    * Listens for the page's events and requests, of `app.*`, `query.ran`, `givens.changed`,
    * `version.unavailable` and `handles.changed`; any other type throws a TypeError.
    * Returns the unsubscribe.
    */
   on<
      T extends
         | "query.ran"
         | "givens.changed"
         | "version.unavailable"
         | "handles.changed"
         | `app.${string}`,
   >(
      type: T,
      fn: PublisherHandler<T>,
   ): () => void;
   /** Resolves when a page first proves the nonce; rejects if the bridge is destroyed first. */
   ready: Promise<HandlesPayload>;
   /** Event types the page last said it handles. */
   handles(): string[];
   destroy(): void;
}

/** The rejection of `send` when the page answers with an error, or never answers. */
export class PublisherBridgeError extends Error {
   code?: PublisherErrorCode;
}

const SEND_TIMEOUT_MS = 5000;
const TOKEN_WAIT_MS = 10000;
const SEND_TYPES = ["givens.set"];
const ON_TYPES = [
   "query.ran",
   "givens.changed",
   "version.unavailable",
   "handles.changed",
];

/** A fresh random nonce. Make it before the iframe's `src`, and hand the same one to `createDataAppBridge`. */
export function createDataAppNonce(): string {
   const bytes = new Uint8Array(16);
   crypto.getRandomValues(bytes);
   return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

/**
 * `src` with the nonce in its fragment, merged with any fragment it already has (an old
 * nonce is replaced). The iframe must load this URL: the page reads the nonce from it.
 */
export function withDataAppNonce(src: string, nonce: string): string {
   const hash = src.indexOf("#");
   const base = hash === -1 ? src : src.slice(0, hash);
   const fragment =
      hash === -1
         ? ""
         : src
              .slice(hash + 1)
              .replace(/(^|&)publisher-nonce=[^&]*/g, "")
              .replace(/^&/, "");
   return `${base}#${fragment ? `${fragment}&` : ""}publisher-nonce=${encodeURIComponent(nonce)}`;
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
   return typeof v === "object" && v !== null && !Array.isArray(v);
}

function isEnvelope(m: unknown): m is PublisherEnvelope & {
   reply?: unknown;
   error?: { code?: string; message?: string };
} {
   if (!isPlainObject(m)) return false;
   return (
      m.protocol === "publisher" &&
      m.v === 1 &&
      typeof m.type === "string" &&
      m.type !== "" &&
      (m.id === undefined ||
         typeof m.id === "string" ||
         typeof m.id === "number")
   );
}

// The types a local call may name: app.* and the few Publisher types its caller may use. The rest is Publisher's.
function checkType(type: unknown, allowed: string[], api: string): void {
   if (
      typeof type === "string" &&
      ((type.startsWith("app.") && type.length > 4) || allowed.includes(type))
   ) {
      return;
   }
   throw new TypeError(
      `${api}: type must be 'app.<name>'${allowed.length ? ` or one of ${allowed.join(", ")}` : ""}`,
   );
}

// extra: { id?, reply?, error? }
function makeEnvelope(
   type: string,
   payload?: unknown,
   extra?: {
      id?: string | number;
      reply?: boolean;
      error?: { code: string; message: string };
   },
) {
   const msg: Record<string, unknown> = { protocol: "publisher", v: 1, type };
   if (extra?.id !== undefined) msg.id = extra.id;
   if (extra?.reply) msg.reply = true;
   if (extra?.error) msg.error = extra.error;
   if (payload !== undefined) msg.payload = payload;
   return msg;
}

function givensOf(p: unknown): Record<string, unknown> | undefined {
   const givens = (p as { givens?: unknown } | null | undefined)?.givens;
   return isPlainObject(givens) ? givens : undefined;
}

function handlesOf(p: unknown): string[] {
   const h = (p as { handles?: unknown } | null | undefined)?.handles;
   return Array.isArray(h)
      ? h.filter((x): x is string => typeof x === "string")
      : [];
}

/**
 * The host side of one iframe's bus. One bridge per iframe at a time: destroy the old one
 * before creating the next, and pass the same `nonce` (and `src`) on a remount, so the page,
 * which read its nonce once, proves itself to the new bridge as it did to the old.
 */
export function createDataAppBridge(
   iframe: HTMLIFrameElement,
   opts: DataAppBridgeOptions = {},
): DataAppBridge {
   const win = iframe.ownerDocument.defaultView ?? window;
   const given = [opts.origin, opts.src].filter((v) => v !== undefined);
   // A blank URL resolves against the host's own, whose origin the bridge would then trust.
   if (
      given.length === 0 ||
      given.some((v) => typeof v !== "string" || v.trim() === "")
   ) {
      throw new TypeError(
         "createDataAppBridge: opts.src or opts.origin is required, and not blank",
      );
   }
   const pageOrigin = new URL(
      opts.origin ?? opts.src!,
      iframe.ownerDocument.baseURI,
   ).origin;
   if (pageOrigin === "null") {
      throw new TypeError(
         "createDataAppBridge: the page needs an http(s) origin",
      );
   }
   const nonce = opts.nonce ?? createDataAppNonce();

   const pending = new Map<
      string,
      {
         resolve: (v: unknown) => void;
         reject: (e: Error) => void;
         timer: ReturnType<typeof setTimeout>;
      }
   >();
   const handlers = new Map<string, PublisherHandler[]>();
   let queued: (() => void)[] = [];
   let seq = 0;
   // The host's end of the latest hello's channel, until its proof arrives.
   let candidate: MessagePort | null = null;
   // The document that proved last: its ports (kept until another proves), its handles, whether its bind has gone out, and whether it has had the held givens.
   let doc: {
      id: string;
      ports: MessagePort[];
      handles: string[];
      bound: boolean;
      delivered: boolean;
   } | null = null;
   // The givens the host holds for the page: what it sent with givens.set (merged) and what earlier documents left, apart
   // from the current document's own latest report, which lies under them until the document has been given the held ones.
   let heldGivens: Record<string, unknown> = {};
   let docReport: Record<string, unknown> | null = null;
   let tokenFlight: Promise<unknown> | null = null;
   let gone = false;
   let readySettled = false;
   let resolveReady: (p: HandlesPayload) => void = () => {};
   let rejectReady: (e: Error) => void = () => {};
   const ready = new Promise<HandlesPayload>((resolve, reject) => {
      resolveReady = resolve;
      rejectReady = reject;
   });
   // A host that never awaits `ready` must not see an unhandled rejection on destroy.
   ready.catch(() => {});

   // false when nothing was posted; a payload that cannot be cloned throws DataCloneError, which `onError` gets.
   function hostPost(
      port: MessagePort,
      type: string,
      payload?: unknown,
      extra?: Parameters<typeof makeEnvelope>[2],
      onError?: (err: unknown) => void,
   ): boolean {
      try {
         port.postMessage(makeEnvelope(type, payload, extra));
         return true;
      } catch (err) {
         onError?.(err);
         return false;
      }
   }

   function newestPort(): MessagePort {
      return doc!.ports[doc!.ports.length - 1];
   }

   // A fresh channel per hello: the page's end rides the message, ours is the candidate until it proves the nonce.
   function sayHello() {
      if (gone) return;
      const channel = new MessageChannel();
      candidate?.close();
      candidate = channel.port1;
      const port = candidate;
      port.onmessage = (e) => onPortMessage(port, e);
      try {
         iframe.contentWindow!.postMessage(makeEnvelope("hello"), pageOrigin, [
            channel.port2,
         ]);
      } catch {
         candidate = null;
         port.close();
         channel.port2.close();
      }
   }

   function holdGivens(payload: unknown) {
      const patch = givensOf(payload);
      if (!patch) return;
      const next = { ...heldGivens };
      for (const [k, v] of Object.entries(patch)) {
         if (v === null) delete next[k];
         else next[k] = v;
      }
      heldGivens = next;
   }

   // The document's report, which lay under the held givens, becomes part of them.
   function foldReport() {
      heldGivens = { ...docReport, ...heldGivens };
      docReport = null;
   }

   // The held givens, once per document and only once it handles givens.set (a push sooner would be dropped unheard).
   function takeGivens(): Record<string, unknown> | undefined {
      if (!doc || doc.delivered || !doc.handles.includes("givens.set")) {
         return undefined;
      }
      doc.delivered = true;
      foldReport();
      return Object.keys(heldGivens).length > 0 ? heldGivens : undefined;
   }

   function setHandles(handles: string[]) {
      doc!.handles = handles;
      // A bind still waiting takes the givens itself when it is built.
      if (!doc!.bound) return;
      const givens = takeGivens();
      if (givens) hostPost(newestPort(), "givens.set", { givens });
   }

   // One getToken at a time, shared by the bind and the page's auth.token.request. One that has not settled in
   // TOKEN_WAIT_MS is dropped and its late result ignored, so a hung getToken does not block the next ask.
   function fetchToken(): Promise<unknown> {
      if (!tokenFlight) {
         const flight = (tokenFlight = new Promise<unknown>(
            (resolve, reject) => {
               const timer = setTimeout(
                  () => reject(new Error("getToken did not settle")),
                  TOKEN_WAIT_MS,
               );
               // Called through the options, not detached from them, so a host that swaps getToken is heard.
               Promise.resolve()
                  .then(() => opts.getToken?.())
                  .then(
                     (token) => {
                        clearTimeout(timer);
                        resolve(token);
                     },
                     (err) => {
                        clearTimeout(timer);
                        reject(err);
                     },
                  );
            },
         ));
         const done = () => {
            if (tokenFlight === flight) tokenFlight = null;
         };
         flight.then(done, done);
      }
      return tokenFlight;
   }

   // The reply to the page's auth.token.request; a getToken that fails answers with handler_error.
   function answerTokenRequest() {
      return fetchToken().then((token) => {
         if (!token) throw new Error("no token");
         return { token: String(token) };
      });
   }

   // The bind: the reply to a new document's proof, with the token (a failing getToken sends none) and the givens held for it.
   function bindReply(
      port: MessagePort,
      id: string | number,
      forDoc: NonNullable<typeof doc>,
   ) {
      Promise.resolve(
         opts.getToken ? fetchToken().catch(() => undefined) : undefined,
      ).then((token) => {
         if (gone || doc !== forDoc) return;
         const state: PublisherHelloReply = { kind: "bind" };
         if (token) state.token = String(token);
         const givens = takeGivens();
         if (givens) state.givens = givens;
         forDoc.bound = true;
         hostPost(port, "hello", state, { id, reply: true });
      });
   }

   function takePending(id: string | number | undefined) {
      const waiting = id === undefined ? undefined : pending.get(String(id));
      if (waiting) {
         pending.delete(String(id));
         clearTimeout(waiting.timer);
      }
      return waiting;
   }

   // The page's proof, on the candidate port. Until the nonce checks out the host sends nothing on it.
   function onProof(
      port: MessagePort,
      m: PublisherEnvelope & { id: string | number },
   ) {
      const p = m.payload as Partial<PublisherHelloProof> | undefined;
      if (
         !isPlainObject(p) ||
         p.nonce !== nonce ||
         typeof p.doc !== "string" ||
         p.doc === ""
      ) {
         return;
      }
      candidate = null;
      const fresh = !doc || doc.id !== p.doc;
      if (fresh) {
         doc?.ports.forEach((old) => old.close());
         foldReport();
         doc = {
            id: p.doc,
            ports: [port],
            handles: handlesOf(p),
            bound: false,
            delivered: false,
         };
      } else {
         doc!.ports.push(port);
      }
      if (!readySettled) {
         readySettled = true;
         resolveReady({ handles: doc!.handles.slice() });
      }
      queued.splice(0).forEach((go) => go());
      if (fresh) {
         bindReply(port, m.id, doc!);
      } else {
         // The bind goes once per document per host; a later proof gets only the word that the host holds this port too.
         const ack: PublisherHelloAck = { kind: "ack" };
         hostPost(port, "hello", ack, { id: m.id, reply: true });
         setHandles(handlesOf(p));
      }
   }

   // Runs an inbound message's handlers; a request is answered through reply(payload, extra) with the first defined result, "unhandled", or handler_error.
   function dispatchMessage(
      list: PublisherHandler[],
      m: PublisherEnvelope,
      meta: PublisherMessageMeta,
      reply: (
         payload?: unknown,
         extra?: { error: { code: string; message: string } },
      ) => void,
   ) {
      const isRequest = m.id !== undefined;
      if (list.length === 0) {
         if (isRequest) {
            reply(undefined, {
               error: {
                  code: "unhandled",
                  message: `No handler for '${m.type}'`,
               },
            });
         }
         return;
      }
      const results = list.map((fn) => {
         try {
            return Promise.resolve(fn(m.payload as never, meta));
         } catch (err) {
            return Promise.reject(err);
         }
      });
      if (!isRequest) {
         results.forEach((r) => r.catch(() => {}));
         return;
      }
      Promise.all(results).then(
         (values) => {
            const answer = values.find((v) => v !== undefined);
            reply(answer === undefined ? null : answer);
         },
         (err) =>
            reply(undefined, {
               error: {
                  code: "handler_error",
                  message: String(err?.message ?? err),
               },
            }),
      );
   }

   // Only the latest hello's port can prove; once a document has, only its ports are heard.
   function onPortMessage(port: MessagePort, e: MessageEvent) {
      const m = e.data;
      if (gone || !isEnvelope(m)) return;
      if (port === candidate) {
         if (m.type === "hello" && m.id !== undefined && !m.reply) {
            onProof(port, m as PublisherEnvelope & { id: string | number });
         }
         return;
      }
      if (!doc || !doc.ports.includes(port)) return;
      if (m.reply) {
         const waiting = takePending(m.id);
         if (!waiting) return;
         if (m.error) {
            const err = new PublisherBridgeError(
               `Publisher bridge: ${m.error.message ?? m.type}`,
            );
            err.code = m.error.code;
            waiting.reject(err);
         } else {
            waiting.resolve(m.payload);
         }
         return;
      }
      const isRequest = m.id !== undefined;
      if (m.type === "givens.changed") {
         const report = givensOf(m.payload);
         // Until the document has been given the held givens, its report is only its startup defaults, and they lose to them.
         if (report) {
            if (doc.delivered) heldGivens = { ...report };
            else docReport = { ...report };
         }
      }
      if (m.type === "handles.changed") setHandles(handlesOf(m.payload));
      const list = (handlers.get(m.type) ?? []).slice();
      if (m.type === "auth.token.request" && isRequest && opts.getToken) {
         list.unshift(answerTokenRequest);
      }
      dispatchMessage(list, m, { type: m.type, id: m.id }, (payload, extra) => {
         if (!gone) {
            hostPost(port, m.type, payload, {
               id: m.id,
               reply: true,
               ...extra,
            });
         }
      });
   }

   // The offer that starts a handshake
   function onMessage(e: MessageEvent) {
      const frame = iframe.contentWindow;
      if (!frame || e.source !== frame || e.origin !== pageOrigin) return;
      if (isEnvelope(e.data) && e.data.type === "offer") sayHello();
   }
   win.addEventListener("message", onMessage);
   // A (re)load is a fresh document that has not proved itself yet.
   iframe.addEventListener("load", sayHello);
   // Created after the frame loaded (a remount): no load event is coming, so greet it now.
   const loaded = iframe.getAttribute("src");
   if (loaded && loaded !== "about:blank") sayHello();

   function cleanup() {
      gone = true;
      win.removeEventListener("message", onMessage);
      iframe.removeEventListener("load", sayHello);
      candidate?.close();
      doc?.ports.forEach((port) => port.close());
      candidate = null;
      doc = null;
      pending.forEach((waiting) => {
         clearTimeout(waiting.timer);
         waiting.reject(
            new PublisherBridgeError("Publisher bridge: destroyed"),
         );
      });
      pending.clear();
      queued = [];
      if (!readySettled) {
         readySettled = true;
         rejectReady(new PublisherBridgeError("Publisher bridge: destroyed"));
      }
   }

   return {
      nonce,
      send(type, payload) {
         checkType(type, SEND_TYPES, "DataAppBridge.send");
         return new Promise((resolve, reject) => {
            if (gone) {
               reject(new PublisherBridgeError("Publisher bridge: destroyed"));
               return;
            }
            const id = `h${++seq}`;
            if (type === "givens.set") holdGivens(payload);
            const timer = setTimeout(() => {
               pending.delete(id);
               const at = queued.indexOf(go);
               if (at !== -1) queued.splice(at, 1);
               reject(
                  new PublisherBridgeError(
                     `Publisher bridge: no reply to '${type}' in 5 s`,
                  ),
               );
            }, SEND_TIMEOUT_MS);
            pending.set(id, { resolve, reject, timer });
            function go() {
               if (!pending.has(id)) return;
               hostPost(newestPort(), type, payload, { id }, (err) => {
                  takePending(id)?.reject(err as Error);
               });
            }
            if (doc && !candidate) go();
            else queued.push(go);
         });
      },
      on(type, fn) {
         checkType(type, ON_TYPES, "DataAppBridge.on");
         const list = handlers.get(type) ?? [];
         list.push(fn as PublisherHandler);
         handlers.set(type, list);
         return () => {
            const i = list.indexOf(fn as PublisherHandler);
            if (i !== -1) list.splice(i, 1);
         };
      },
      ready,
      handles: () => (doc ? doc.handles.slice() : []),
      destroy() {
         if (!gone) cleanup();
      },
   };
}
