// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Host side of the data-app event bus, for React hosts that own their iframe.
//
// A deliberate duplicate of `Publisher.embed` in packages/server/src/runtime/publisher.js, which
// cannot import TypeScript: the functions share its names, so the two read side by side. Both
// specs run utils/dataAppBus.fixture.json, which is what keeps the two on one protocol.
//
// Window messages carry only the handshake: the page posts `offer`, the host answers every offer
// and every iframe load with `hello` { host, n } (its instance and its hello count), transferring a
// fresh MessagePort. All else rides the port. The page keeps one link, to one host, and proves the
// nonce on the port of its newest hello with the request `hello` { nonce, handles, n }; the host sends
// nothing on a port until that checks out, so a document that navigated into the frame gets nothing.
// The one reply to the proof is the bind { kind: "bind", token?, givens }, whose givens are what the host holds: what a page
// that takes givens.set last reported (what a page reported before it did becomes held then), with the host's own
// givens.set sends the page has not answered yet over it; until the page reports, the bind's givens stand for its report,
// and until it takes givens.set, held is the sends merged. A givens.set that fails or times out stays held until the next
// rebuild: the page's next report, or its successful answer to another givens.set. The page posts its report before its
// reply, so a report that arrives while a send is unanswered includes it or predates it. A page with no
// givens listener keeps the bind's givens, and each givens.set, in a seed it applies at its first listener; the host never
// pushes them.
// A later hello the page sees from this host is answered with the event `hello.seen` { n }, which releases the host's sends.

/** Payload of each known event type. */
export interface PublisherPayloads {
   offer: undefined;
   hello: PublisherHello | PublisherHelloProof;
   "hello.seen": PublisherHelloSeen;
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

/** The host's window `hello`: this host instance, and how many hellos it has posted, this one included. */
export interface PublisherHello {
   host: string;
   n: number;
}

/** The page's request `hello`: it proves the nonce, lists its handles, and names the newest hello it has seen. */
export interface PublisherHelloProof extends HandlesPayload {
   nonce: string;
   n: number;
}

/** The host's reply to the proof, the bind: what the page starts with. */
export interface PublisherHelloReply {
   kind: "bind";
   token?: string;
   givens: Record<string, unknown>;
}

/** The page's event on the link: it has seen this host's hello number `n`. */
export interface PublisherHelloSeen {
   n: number;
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

/** The payload of the reply to each request type whose answer differs from its request; any other type's reply carries its request's payload type. */
export interface PublisherReplyPayloads {
   "auth.token.request": { token: string };
   "givens.set": { applied: boolean; givens: Record<string, unknown> };
   hello: PublisherHelloReply;
}

export type PublisherReplyPayload<T extends PublisherEventType> =
   T extends keyof PublisherReplyPayloads
      ? PublisherReplyPayloads[T]
      : PublisherPayload<T>;

/** The answer to a request: the same `type` and `id`, with a payload or an error. */
export interface PublisherReply<
   T extends PublisherEventType = PublisherEventType,
> extends Omit<PublisherEnvelope<T>, "payload"> {
   id: string | number;
   reply: true;
   payload?: PublisherReplyPayload<T>;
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
   /** The page's URL, as a string or a `URL`. Its origin is the only one the bridge accepts and posts to. */
   src?: string | URL;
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
    * the page reads its nonce once, so a new random one would never match it. A blank or
    * non-string value throws a TypeError.
    */
   nonce?: string;
}

export interface DataAppBridge {
   nonce: string;
   /**
    * A request to the page, taking `app.*` and `givens.set`; any other type throws a
    * TypeError before a request exists. Queued until a proved page has seen the latest
    * hello; rejected after 5 s. A `givens.set`'s `givens` is an object carrying only
    * strings, finite numbers, booleans, `null`, and dense arrays and plain objects of them:
    * `undefined` (the page's own `setGivens` drops it), a `Date`, `Map` or class instance, a
    * sparse array, `NaN`, a bigint, a function, a cycle, a `toJSON` at any level of the
    * patch, a patch nested too deep to walk, or `givens` as an array or a scalar rejects
    * with a TypeError at once, and the bridge holds nothing of it. The patch is copied at
    * the call.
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
const MAX_CANDIDATES = 4;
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

// A plain object: no prototype, or one whose own prototype is none. Not a test against this realm's Object.prototype, which an iframe's objects do not share.
function hasPlainPrototype(v: object): boolean {
   const proto = Object.getPrototypeOf(v);
   return proto === null || Object.getPrototypeOf(proto) === null;
}

// What JSON carries as it is: strings, finite numbers, booleans, null, and dense arrays and plain objects of them, none with a toJSON. The page copies the givens it receives through JSON, so a value that is not would not reach it as sent. `ancestors` holds the objects being walked, so a cycle is refused and an object under two keys is not.
function isJson(v: unknown, ancestors: Set<object>): boolean {
   if (v === null || typeof v === "string" || typeof v === "boolean") {
      return true;
   }
   if (typeof v === "number") return Number.isFinite(v);
   if (
      typeof v !== "object" ||
      ancestors.has(v) ||
      typeof (v as { toJSON?: unknown }).toJSON === "function"
   ) {
      return false;
   }
   ancestors.add(v);
   let ok: boolean;
   if (Array.isArray(v)) {
      ok = true;
      for (let i = 0; ok && i < v.length; i++) {
         ok = i in v && isJson(v[i], ancestors);
      }
   } else {
      ok =
         hasPlainPrototype(v) &&
         Object.values(v).every((x) => isJson(x, ancestors));
   }
   ancestors.delete(v);
   return ok;
}

// The JSON copy of a givens.set's `givens`; undefined unless it is a JSON object. The walk is inside the try: one too deep for the stack is refused like any other value.
function jsonObjectCopy(v: unknown): Record<string, unknown> | undefined {
   try {
      if (!isPlainObject(v) || !isJson(v, new Set())) return undefined;
      const json = JSON.stringify(v) as string | undefined;
      const copy: unknown = json === undefined ? undefined : JSON.parse(json);
      return isPlainObject(copy) ? copy : undefined;
   } catch {
      return undefined;
   }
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
   // A URL object is taken as its href.
   const src =
      opts.src &&
      typeof opts.src === "object" &&
      typeof opts.src.href === "string"
         ? opts.src.href
         : opts.src;
   const given = [opts.origin, src].filter((v) => v !== undefined);
   // A blank URL resolves against the host's own, whose origin the bridge would then trust.
   if (
      given.length === 0 ||
      given.some((v) => typeof v !== "string" || v.trim() === "")
   ) {
      throw new TypeError(
         "createDataAppBridge: opts.src or opts.origin is required, and not blank",
      );
   }
   const pageOrigin = new URL(opts.origin ?? src!, iframe.ownerDocument.baseURI)
      .origin;
   // The origin, not the URL's scheme: a blob: URL of an https page has an https origin.
   if (!/^https?:/.test(pageOrigin)) {
      throw new TypeError(
         "createDataAppBridge: the page needs an http(s) origin",
      );
   }
   const nonce = opts.nonce === undefined ? createDataAppNonce() : opts.nonce;
   // A blank nonce is one a same-origin document in the frame could send without ever having seen the real one.
   if (typeof nonce !== "string" || nonce.trim() === "") {
      throw new TypeError("createDataAppBridge: opts.nonce must not be blank");
   }

   // `patch` is a givens.set's givens, and `link` the one the request was posted to, null while it waits to be.
   const pending = new Map<
      string,
      {
         resolve: (v: unknown) => void;
         reject: (e: Error) => void;
         timer: ReturnType<typeof setTimeout>;
         type: string;
         patch?: Record<string, unknown>;
         link: Link | null;
      }
   >();
   const handlers = new Map<string, PublisherHandler[]>();
   let queued: (() => void)[] = [];
   let seq = 0;
   const hostId = createDataAppNonce();
   let helloN = 0; // hellos posted; the page names the newest it has seen
   // The host's end of each hello's channel, by hello number, until its proof arrives.
   const candidates = new Map<number, MessagePort>();
   // The page's link: the port of the proof that was adopted, the newest hello it has seen, its handles, whether it takes
   // givens (its handles have ever listed givens.set), and the last givens it reported, or the bind's until it does.
   type Link = {
      port: MessagePort;
      seen: number;
      handles: string[];
      takes: boolean;
      report: Record<string, unknown> | null;
   };
   let link: Link | null = null;
   // What the host holds for the page, and puts in every bind (see rebuildHeld). It outlives the document.
   let heldGivens: Record<string, unknown> = Object.create(null);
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

   // A fresh channel per hello: the page's end rides the message, ours is a candidate until it proves the nonce.
   function sayHello() {
      if (gone) return;
      const channel = new MessageChannel();
      const port = channel.port1;
      const n = helloN + 1;
      port.onmessage = (e) => onPortMessage(port, n, e);
      try {
         const hello: PublisherHello = { host: hostId, n };
         iframe.contentWindow!.postMessage(
            makeEnvelope("hello", hello),
            pageOrigin,
            [channel.port2],
         );
      } catch {
         port.close();
         channel.port2.close();
         return;
      }
      helloN = n;
      candidates.set(n, port);
      if (candidates.size > MAX_CANDIDATES) {
         const oldest = candidates.keys().next().value!;
         candidates.get(oldest)!.close();
         candidates.delete(oldest);
      }
   }

   // Posts the sends that waited for the page to have seen the newest hello.
   function flushQueued() {
      queued.splice(0).forEach((go) => go());
   }

   function holdGivens(patch: Record<string, unknown>) {
      const next: Record<string, unknown> = Object.assign(
         Object.create(null),
         heldGivens,
      );
      for (const [k, v] of Object.entries(patch)) {
         if (v === null) delete next[k];
         else next[k] = v;
      }
      heldGivens = next;
   }

   // Held is the link's last report with the patches of the sends it has not answered over it, in send order: those posted
   // to this link or not posted yet, since an earlier document's bind carried the rest. Until the page reports, the bind's
   // givens stand in for the report (the page reports only what differs from them), and sends merged before the bind are part
   // of them. The page posts its report before its reply, so a report that arrives while a send is unanswered includes it or
   // predates it: the patch over it keeps the send's keys, and holds its value over a key the page's listener reset until the
   // reply. Until the link takes givens, held is only what send merged.
   function rebuildHeld() {
      if (!link!.takes || !link!.report) return;
      heldGivens = link!.report;
      for (const waiting of pending.values()) {
         if (
            waiting.patch &&
            (waiting.link === null || waiting.link === link)
         ) {
            holdGivens(waiting.patch);
         }
      }
   }

   // A link takes givens once its handles have listed givens.set; what it reported before then becomes held.
   function noteHandles(handles: string[]) {
      link!.handles = handles;
      if (link!.takes || !handles.includes("givens.set")) return;
      link!.takes = true;
      rebuildHeld();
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
                        // A token that is empty or not a string is a getToken that failed, not a token.
                        if (typeof token !== "string" || token === "") {
                           reject(new Error("getToken returned no token"));
                        } else resolve(token);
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

   // The reply to the page's auth.token.request; a getToken that fails answers with handler_error, whose message is
   // generic, since the page is not the host's to tell what the token service said.
   function answerTokenRequest() {
      return fetchToken().then(
         (token) => ({ token }),
         (err) => {
            console.error("Publisher: getToken failed", err);
            throw new Error("getToken failed");
         },
      );
   }

   // The bind: the one reply to a proof, with the token (a failing getToken sends none) and the givens held for it.
   function bindReply(id: string | number, forLink: Link) {
      Promise.resolve(
         opts.getToken
            ? fetchToken().catch((err) => {
                 console.error("Publisher: getToken failed", err);
              })
            : undefined,
      ).then((token) => {
         if (gone || link !== forLink) return;
         const state: Partial<PublisherHelloReply> = { kind: "bind" };
         if (token) state.token = token as string;
         state.givens = heldGivens;
         forLink.report = heldGivens;
         hostPost(forLink.port, "hello", state, { id, reply: true });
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

   // The page's proof, on candidate `k`'s port. Until the nonce checks out the host sends nothing on it.
   function onProof(
      port: MessagePort,
      k: number,
      m: PublisherEnvelope & { id: string | number },
   ) {
      const p = m.payload as Partial<PublisherHelloProof> | undefined;
      if (!isPlainObject(p) || p.nonce !== nonce) return;
      // The newest hello the page says it has seen; a number that cannot be one counts as the proof's own.
      const n = Number.isInteger(p.n) && p.n! >= k && p.n! <= helloN ? p.n! : k;
      link?.port.close();
      candidates.delete(k);
      for (const [num, other] of candidates) {
         if (num <= n) {
            other.close();
            candidates.delete(num);
         }
      }
      link = { port, seen: n, handles: [], takes: false, report: null };
      noteHandles(handlesOf(p));
      if (!readySettled) {
         readySettled = true;
         resolveReady({ handles: link.handles.slice() });
      }
      if (link.seen === helloN) flushQueued();
      bindReply(m.id, link);
   }

   // The page has seen hello `n` of this host.
   function onHelloSeen(payload: unknown) {
      const n = (payload as Partial<PublisherHelloSeen> | undefined)?.n;
      if (!Number.isInteger(n) || n! <= link!.seen || n! > helloN) return;
      link!.seen = n!;
      candidates.get(n!)?.close();
      candidates.delete(n!);
      if (n === helloN) flushQueued();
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
         // An event has no reply to carry the error, so it is reported here.
         results.forEach((r) =>
            r.catch((err) =>
               console.error(`Publisher: a handler for '${m.type}' threw`, err),
            ),
         );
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

   // Candidates take only a proof; the link's port is the one the page is heard on.
   function onPortMessage(port: MessagePort, k: number, e: MessageEvent) {
      const m = e.data;
      if (gone || !isEnvelope(m)) return;
      if (!link || port !== link.port) {
         if (
            candidates.get(k) === port &&
            m.type === "hello" &&
            m.id !== undefined &&
            !m.reply
         ) {
            onProof(port, k, m as PublisherEnvelope & { id: string | number });
         }
         return;
      }
      if (m.type === "hello.seen") {
         onHelloSeen(m.payload);
         return;
      }
      if (m.reply) {
         // Only the reply to a request of that type, posted to this link, settles it.
         const asked =
            m.id === undefined ? undefined : pending.get(String(m.id));
         if (!asked || asked.type !== m.type || asked.link !== link) return;
         const waiting = takePending(m.id)!;
         if (m.error) {
            const err = new PublisherBridgeError(
               `Publisher bridge: ${m.error.message ?? m.type}`,
            );
            err.code = m.error.code;
            waiting.reject(err);
         } else {
            waiting.resolve(m.payload);
            if (m.type === "givens.set") rebuildHeld();
         }
         return;
      }
      const isRequest = m.id !== undefined;
      if (m.type === "givens.changed") {
         const report = givensOf(m.payload);
         // A page that never takes givens.set reports only startup defaults, which must not replace what the host holds.
         if (report) {
            link.report = Object.assign(Object.create(null), report);
            rebuildHeld();
         }
      }
      if (m.type === "handles.changed") noteHandles(handlesOf(m.payload));
      const list = (handlers.get(m.type) ?? []).slice();
      if (m.type === "auth.token.request" && isRequest && opts.getToken) {
         list.unshift(answerTokenRequest);
      }
      dispatchMessage(list, m, { type: m.type, id: m.id }, (payload, extra) => {
         // A newer proof may have closed this port while the handler ran.
         if (!gone && link && port === link.port) {
            hostPost(
               port,
               m.type,
               payload,
               { id: m.id, reply: true, ...extra },
               (err) => {
                  // A reply the port cannot carry is answered as an error, not left for the page to wait out.
                  console.error(
                     `Publisher: the reply to '${m.type}' failed`,
                     err,
                  );
                  hostPost(port, m.type, undefined, {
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
      candidates.forEach((port) => port.close());
      candidates.clear();
      link?.port.close();
      link = null;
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
            let patch: Record<string, unknown> | undefined;
            if (type === "givens.set") {
               // One copy, held and posted alike, so a change the caller makes after the send reaches neither.
               const copy = jsonObjectCopy(
                  isPlainObject(payload) ? payload.givens : undefined,
               );
               if (!copy) {
                  reject(
                     new TypeError(
                        "DataAppBridge.send: givens.set needs givens, a JSON object",
                     ),
                  );
                  return;
               }
               payload = {
                  ...(payload as object),
                  givens: copy,
               } as typeof payload;
               patch = copy;
               holdGivens(copy);
            }
            const id = `h${++seq}`;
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
            pending.set(id, {
               resolve,
               reject,
               timer,
               type,
               patch,
               link: null,
            });
            function go() {
               const waiting = pending.get(id);
               if (!waiting) return;
               waiting.link = link;
               hostPost(link!.port, type, payload, { id }, (err) => {
                  takePending(id)?.reject(err as Error);
               });
            }
            if (link && link.seen === helloN) go();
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
      handles: () => (link ? link.handles.slice() : []),
      destroy() {
         if (!gone) cleanup();
      },
   };
}
