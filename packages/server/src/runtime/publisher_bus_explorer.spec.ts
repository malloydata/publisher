// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, describe, expect, it } from "bun:test";
import {
   chooseTasks,
   FakeMessageChannel,
   frameLink,
   type FrameLink,
   type Json,
   plain,
   queueTask,
   settleTasks,
} from "../../../sdk/src/utils/__test__/dataAppBusHarness";
import {
   APP_ORIGIN,
   type Boot,
   bootHost,
   closeWindows,
   type E2eHost,
   HOST,
   type MountHost,
   pageIn,
   sdk,
   vanilla,
} from "../test_helpers/data_app_bus_wiring";

/**
 * The order explorer for the data-app bus. A browser has one task source per receiving window and one per
 * MessagePort, and nothing orders a message on one against a message on another. Each scenario below runs the
 * real page runtime wired to each real host, under many orderings of those sources, and four invariants are
 * checked at rest. The expected values come from a reference model of the contract that reads only the
 * scenario's own steps, never anything the run produced.
 *
 *   BUS_EXPLORE_CAP      complete schedules explored depth-first per scenario and host (default 300)
 *   BUS_EXPLORE_SAMPLES  seeded random schedules past the cap, when the space is larger (default 150)
 *   BUS_EXPLORE_SEED     the sampling seed (default 1837)
 *   BUS_EXPLORE_REPLAY   "<scenario id>|<host id>|<choice vector>": runs that one schedule
 *   BUS_EXPLORE_REPORT   set to print schedules explored and sampled, and the time, per scenario
 */

const intFromEnv = (name: string, fallback: number) => {
   const n = Number(process.env[name]);
   return Number.isInteger(n) && n > 0 ? n : fallback;
};
const CAP = intFromEnv("BUS_EXPLORE_CAP", 300);
const SAMPLES = intFromEnv("BUS_EXPLORE_SAMPLES", 150);
const SEED = intFromEnv("BUS_EXPLORE_SEED", 1837);
const REPLAY = process.env.BUS_EXPLORE_REPLAY;
const REPORT = !!process.env.BUS_EXPLORE_REPORT;

// ---------------------------------------------------------------------------------------------------------------
// The explorer: every choice of which source's task runs next, depth-first, then seeded samples past the cap.

interface Choice {
   pick: number;
   of: number;
}
interface Violation {
   invariant: string;
   expected: unknown;
   seen: unknown;
}
interface Red {
   vector: number[];
   how: string;
   violations: Violation[];
}
interface Exploration {
   explored: number;
   sampled: number;
   exhausted: boolean;
   reds: Red[];
}

// A schedule is read back as a prefix of picks, the rest taking the first source: trailing zeros carry nothing.
const trimmed = (picks: number[]) => {
   const out = [...picks];
   while (out.length > 0 && out[out.length - 1] === 0) out.pop();
   return out;
};

function mulberry32(seed: number) {
   let a = seed >>> 0;
   return () => {
      a = (a + 0x6d2b79f5) >>> 0;
      let t = a;
      t = Math.imul(t ^ (t >>> 15), t | 1);
      t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
   };
}

// The next schedule depth-first: the deepest choice that has an untried source, everything after it back to the first.
function nextPrefix(trace: Choice[]): number[] | null {
   for (let i = trace.length - 1; i >= 0; i--) {
      if (trace[i].pick + 1 < trace[i].of) {
         return [...trace.slice(0, i).map((c) => c.pick), trace[i].pick + 1];
      }
   }
   return null;
}

async function runSchedule(
   run: () => Promise<Violation[]>,
   prefix: number[],
   random?: () => number,
) {
   const trace: Choice[] = [];
   let diverged = false;
   chooseTasks((sources) => {
      const at = trace.length;
      let pick =
         at < prefix.length
            ? prefix[at]
            : random
              ? Math.floor(random() * sources.length)
              : 0;
      if (pick >= sources.length) {
         diverged = true;
         pick = sources.length - 1;
      }
      trace.push({ pick, of: sources.length });
      return pick;
   });
   let violations: Violation[];
   try {
      violations = await run();
   } catch (e) {
      violations = [
         { invariant: "run", expected: "no error", seen: String(e) },
      ];
   } finally {
      chooseTasks(null);
      await settleTasks();
   }
   if (diverged) {
      violations.push({
         invariant: "replay",
         expected: "the choice vector to fit the schedule",
         seen: "a choice past the sources then queued",
      });
   }
   return { trace, vector: trimmed(trace.map((c) => c.pick)), violations };
}

async function explore(
   run: () => Promise<Violation[]>,
   cap: number,
   samples: number,
   seed: number,
): Promise<Exploration> {
   const result: Exploration = {
      explored: 0,
      sampled: 0,
      exhausted: false,
      reds: [],
   };
   let prefix: number[] | null = [];
   while (prefix && result.explored < cap) {
      const done = await runSchedule(run, prefix);
      result.explored++;
      if (done.violations.length > 0) {
         result.reds.push({
            vector: done.vector,
            how: `depth-first schedule ${result.explored}`,
            violations: done.violations,
         });
      }
      prefix = nextPrefix(done.trace);
   }
   result.exhausted = prefix === null;
   if (!result.exhausted) {
      for (let i = 0; i < samples; i++) {
         const done = await runSchedule(run, [], mulberry32(seed + i));
         result.sampled++;
         if (done.violations.length > 0) {
            result.reds.push({
               vector: done.vector,
               how: `sample ${i} of seed ${seed}`,
               violations: done.violations,
            });
         }
      }
   }
   return result;
}

// ---------------------------------------------------------------------------------------------------------------
// A scenario: what a page and a host do, in order. Only settle, token and advance let the browser run tasks, so the
// steps between two of them happen in one turn and what they post is what the schedule may reorder.

type TokenMode = "none" | "sync" | "deferred" | "throws" | "hang";
type Step =
   | { t: "mount"; token?: TokenMode; again?: true; deaf?: true }
   | { t: "page"; loading?: true }
   | { t: "set"; patch: Json }
   | { t: "register"; via: "onGivensChange" | "on" | "silent" }
   | { t: "handle"; type: string }
   | { t: "emit"; name: string }
   | { t: "send"; patch: Json }
   | { t: "load" }
   | { t: "dcl" }
   | { t: "destroy" }
   // The host sends `patch` when it hears the page now handles givens.set, from inside host.on("handles.changed").
   | { t: "sendOnHandles"; patch: Json }
   // `binds`: the page's bind reaches it during this step. The model takes it at the step's end, so an advance that
   // spans the bind (a host's 10 s bound) is the length of that wait and no more.
   | { t: "settle"; binds?: true }
   | { t: "token"; binds?: true }
   | { t: "advance"; ms: number; binds?: true };

interface HostKind {
   id: string;
   name: string;
   mount: MountHost;
}
const EMBED: HostKind = {
   id: "embed",
   name: "Publisher.embed",
   mount: vanilla,
};
const BRIDGE: HostKind = {
   id: "bridge",
   name: "createDataAppBridge",
   mount: sdk,
};

interface Scenario {
   id: string;
   name: string;
   // Vanilla Publisher.embed owns its iframe and nonce, so a bridge on a frame again is the bridge's alone.
   hosts?: HostKind[];
   steps: Step[];
   // The store at rest, spelled out; the model has to agree with it.
   store?: Json;
}

const s = {
   mount: (token: TokenMode = "none", o: { again?: true; deaf?: true } = {}) =>
      ({ t: "mount", token, ...o }) as Step,
   page: (o: { loading?: true } = {}) => ({ t: "page", ...o }) as Step,
   set: (patch: Json) => ({ t: "set", patch }) as Step,
   register: (via: "onGivensChange" | "on" | "silent" = "onGivensChange") =>
      ({ t: "register", via }) as Step,
   handle: (type: string) => ({ t: "handle", type }) as Step,
   emit: (name: string) => ({ t: "emit", name }) as Step,
   sendOnHandles: (patch: Json) => ({ t: "sendOnHandles", patch }) as Step,
   send: (patch: Json) => ({ t: "send", patch }) as Step,
   load: { t: "load" } as Step,
   dcl: { t: "dcl" } as Step,
   destroy: { t: "destroy" } as Step,
   settle: { t: "settle" } as Step,
   bound: { t: "settle", binds: true } as Step,
   token: { t: "token", binds: true } as Step,
   advance: (ms: number, binds?: true) => ({ t: "advance", ms, binds }) as Step,
};

// ---------------------------------------------------------------------------------------------------------------
// The reference model: what the contract says the page and the host end with, from the steps alone. A page applies
// givens patches in the order it takes them: its own setGivens when made, the bind's givens at the bind when it has a
// givens handler, the host's sends on arrival once it has one. Before it has one it keeps the bind's givens and each
// givens.set, merged in arrival order (a null stays a tombstone), and applies them all when it first takes givens.set.
// The host holds what it sent, merged, and a report from a page that handles givens.set replaces that whole.
// A page reports only a store it has set (its own setGivens, or the built-in handler's); one whose own givens.set handler
// keeps what it is given elsewhere ("silent") leaves the store and the host's held alone, and is not told back what a bind
// carried to it.

type Exemption = "i" | "ii" | "iii" | "iv";
interface Expectation {
   store: Json;
   // The page is bound to a live host at rest, which then has heard the store (or handed it out in the bind).
   hostHears: boolean;
   bindGivens: Json;
   // Why an emit (by step index) need not arrive: the four reasons the contract gives.
   exempt: Record<number, Exemption>;
   // What each emit returns: true when posted or queued, false when nothing could carry it.
   returns: Record<number, boolean>;
   // A reload at rest, whose new document takes givens, starts with the previous document's store.
   carries: boolean;
   previousStore: Json;
   // The store was set, by the page or by the built-in handler: only then does the host owe a report of it.
   touched: boolean;
   // The page has a silent handler; what it last was given (a push, or the bind's givens), null when nothing.
   silentGot?: Json | null;
   // The host hears no report from this document: its store was never set, or its handler took the bind's givens and no setGivens followed the bind.
   quiet: boolean;
}

const apply = (base: Json, patch: Json): Json => {
   const next = { ...base };
   for (const [k, v] of Object.entries(patch)) {
      if (v === null) delete next[k];
      else next[k] = v;
   }
   return next;
};

const BIND_WAIT_MS = 5000;
const PROOF_WAIT_MS = 15000;
// Events a page holds for a bind; the next emit returns false.
const EVENT_LIMIT = 100;

interface ModelHost {
   held: Json;
   bindGivens: Json | null;
   deaf: boolean;
   gone: boolean;
   // Its hello is on the way to the page, and has reached it.
   helloDue: boolean;
   live: boolean;
   proofAt?: number;
}
interface ModelDoc {
   store: Json;
   seed: Json;
   registered: boolean;
   silent: boolean;
   touched: boolean;
   got: Json | null;
   boundTo: ModelHost | null;
   // Its host was destroyed while it was bound, and none has said hello since: what it posts goes to a closed port.
   orphaned: boolean;
   startAt: number;
   released: boolean;
   helloAt?: number;
   sets: number;
   // A setGivens made since the latest bind: a silent handler's page reports from then on.
   setAfterBind: boolean;
   // Had its own givens.set handler when the latest bind came, so that bind's givens went to it and nothing was reported back.
   silentAtBind: boolean;
   // What the page last told its link, and whether it has told it anything since the latest bind: the host keeps a report from a link that does not take givens yet.
   told: Json;
   reported: boolean;
}

function reference(steps: readonly Step[]): Expectation {
   // I3 counts arrivals by name across every host, so a name stands for one emit.
   const emitNames = steps.flatMap((x) => (x.t === "emit" ? [x.name] : []));
   if (new Set(emitNames).size !== emitNames.length) {
      throw new Error(`a scenario's emit names must be unique: ${emitNames}`);
   }
   let time = 0;
   let doc = null as ModelDoc | null;
   let host = null as ModelHost | null;
   let dirty = false;
   // At the last reload, the previous document was bound, handled givens.set, and was at rest.
   let reloadAtRest = false;
   let previousStore: Json = {};
   let reaction: Json | null = null;
   const sends: Json[] = [];
   // An emit not yet resolved, by step; true when it was made while bound and goes out at the next drain.
   const waiting = new Map<number, boolean>();
   const exempt: Record<number, Exemption> = {};
   const returns: Record<number, boolean> = {};
   const isBound = () => !!doc && !!host && doc.boundTo === host && !host.gone;
   const excuse = (why: Exemption, only?: (madeBound: boolean) => boolean) => {
      for (const [i, madeBound] of waiting) {
         if (only && !only(madeBound)) continue;
         exempt[i] = why;
         waiting.delete(i);
      }
   };
   // A drain runs every queued task: the host's hello reaches the page, which proves; the host's sends arrive ahead of
   // the bind; the bind, when this step is the one it arrives in; then what was emitted goes through.
   const drain = (binds: boolean) => {
      dirty = false;
      if (doc && host?.helloDue) {
         host.helloDue = false;
         if (!host.deaf && !host.gone) {
            host.live = true;
            doc.orphaned = false;
            doc.helloAt ??= time;
            if (doc.released) host.proofAt ??= time;
         }
      }
      if (!doc || !host?.live || host.proofAt === undefined) return;
      for (const patch of sends.splice(0)) {
         if (doc.silent) {
            doc.got = patch;
         } else if (doc.registered) {
            doc.store = apply(doc.store, patch);
            doc.touched = true;
            if (isBound()) host.held = { ...doc.store };
         } else {
            doc.seed = { ...doc.seed, ...patch };
         }
      }
      if (binds) {
         doc.boundTo = host;
         doc.setAfterBind = false;
         doc.silentAtBind = doc.silent;
         host.bindGivens = { ...host.held };
         doc.told = { ...host.held };
         doc.reported = false;
         const carried = Object.keys(host.held).length > 0;
         if (doc.silent) {
            // The handler takes a carried bind, and nothing is reported back; with none the page's own store is told.
            if (carried) doc.got = { ...host.held };
            else if (doc.touched) {
               host.held = { ...doc.store };
               doc.told = { ...doc.store };
               doc.reported = true;
            }
         } else if (doc.registered) {
            doc.store = apply(doc.store, host.held);
            if (carried) doc.touched = true;
            host.held = { ...doc.store };
         } else {
            doc.seed = { ...doc.seed, ...host.held };
            // No handler to take the bind's givens, so the page tells the host a store that differs from them.
            if (doc.touched && canon(doc.store) !== canon(doc.told)) {
               doc.told = { ...doc.store };
               doc.reported = true;
            }
         }
         if (time - host.proofAt >= PROOF_WAIT_MS) excuse("ii");
      }
      if (isBound()) waiting.clear();
   };
   // What passing time does: a page with no hello in 5 s drops what it held; a proof with no bind in 15 s does too.
   const elapse = () => {
      if (
         doc &&
         doc.helloAt === undefined &&
         time >= doc.startAt + BIND_WAIT_MS
      ) {
         excuse("i");
      }
      if (
         doc &&
         host &&
         !isBound() &&
         host.proofAt !== undefined &&
         time - host.proofAt >= PROOF_WAIT_MS
      ) {
         excuse("ii");
      }
   };

   steps.forEach((step, i) => {
      switch (step.t) {
         case "mount":
            host = {
               held: {},
               bindGivens: null,
               deaf: !!step.deaf,
               gone: false,
               helloDue: !!doc,
               live: false,
            };
            dirty = true;
            break;
         case "page": {
            if (waiting.size > 0) excuse("iv");
            // A silent page's store does not speak for what the host holds: I1 checks the next document against held.
            reloadAtRest =
               !!doc && isBound() && doc.registered && !dirty && !doc.silent;
            previousStore = doc ? doc.store : {};
            doc = {
               store: {},
               seed: {},
               registered: false,
               silent: false,
               touched: false,
               got: null,
               boundTo: null,
               orphaned: false,
               startAt: time,
               released: !step.loading,
               sets: 0,
               setAfterBind: false,
               silentAtBind: false,
               told: {},
               reported: false,
            };
            if (host) {
               host.live = false;
               host.proofAt = undefined;
               host.helloDue = true;
            }
            dirty = true;
            break;
         }
         case "set":
            doc!.sets++;
            if (isBound()) doc!.setAfterBind = true;
            doc!.touched = true;
            doc!.store = apply(doc!.store, step.patch);
            if (isBound() && canon(doc!.store) !== canon(doc!.told)) {
               doc!.told = { ...doc!.store };
               doc!.reported = true;
            }
            if (isBound() && doc!.registered) host!.held = { ...doc!.store };
            dirty = true;
            break;
         case "register":
            if (step.via === "silent") {
               const first = !doc!.registered;
               doc!.registered = true;
               doc!.silent = true;
               // Only the first handler changes the handles, which promote the link's last report, if it made one, to what the host holds.
               if (first && isBound() && doc!.reported) {
                  host!.held = { ...doc!.store };
               }
               // The handler is handed the whole seed, tombstones too.
               if (Object.keys(doc!.seed).length > 0) doc!.got = doc!.seed;
               doc!.seed = {};
            } else if (!doc!.registered) {
               doc!.registered = true;
               // Only a seed that changes the store sets it: a tombstone on a key it lacks does nothing.
               const seeded = apply(doc!.store, doc!.seed);
               if (canon(seeded) !== canon(doc!.store)) doc!.touched = true;
               doc!.store = seeded;
               doc!.seed = {};
               if (isBound()) {
                  host!.held = { ...doc!.store };
                  // The host answers the handles it hears at this registration; scenarios arm the reaction only with the page bound.
                  if (reaction) {
                     host!.held = apply(host!.held, reaction);
                     sends.push(reaction);
                     reaction = null;
                  }
               }
            }
            dirty = true;
            break;
         case "sendOnHandles":
            reaction = step.patch;
            break;
         case "handle":
            dirty = true;
            break;
         case "emit": {
            const d = doc!;
            if (d.helloAt === undefined && time >= d.startAt + BIND_WAIT_MS) {
               exempt[i] = "i";
               returns[i] = false;
            } else if (d.orphaned) {
               exempt[i] = "iii";
               returns[i] = true;
            } else if (
               host?.proofAt !== undefined &&
               !isBound() &&
               time - host.proofAt >= PROOF_WAIT_MS
            ) {
               returns[i] = false;
            } else if (
               !isBound() &&
               [...waiting.values()].filter((madeBound) => !madeBound).length >=
                  EVENT_LIMIT
            ) {
               returns[i] = false;
            } else {
               // Queued or posted: only the link's 15 s wait from the proof, or the cap, makes it false.
               waiting.set(i, isBound());
               returns[i] = true;
            }
            dirty = true;
            break;
         }
         case "send":
            host!.held = apply(host!.held, step.patch);
            sends.push(step.patch);
            dirty = true;
            break;
         case "load":
            if (doc && host && !host.gone) host.helloDue = true;
            dirty = true;
            break;
         case "dcl":
            doc!.released = true;
            if (host?.live) host.proofAt ??= time;
            dirty = true;
            break;
         case "destroy":
            // An emit bound to this host that had not gone out is lost with its port; one queued for a bind goes to the next host's.
            if (doc) doc.orphaned = isBound();
            host!.gone = true;
            host!.live = false;
            sends.length = 0;
            excuse("iii", (madeBound) => madeBound);
            dirty = true;
            break;
         case "settle":
         case "token":
            drain(!!step.binds);
            elapse();
            break;
         case "advance":
            // What was queued runs before any timer fires.
            drain(false);
            time += step.ms;
            drain(!!step.binds);
            elapse();
            break;
      }
   });
   drain(false);
   time += 120000;
   elapse();
   if (waiting.size > 0) {
      throw new Error(
         `the model has no fate for the emit at step ${[...waiting.keys()][0]}`,
      );
   }
   steps.forEach((step, i) => {
      if (step.t === "emit" && returns[i] === undefined) {
         throw new Error(`the model has no return for the emit at step ${i}`);
      }
   });
   return {
      store: doc!.store,
      hostHears: isBound(),
      bindGivens: host?.bindGivens ?? {},
      exempt,
      returns,
      carries: reloadAtRest && doc!.registered && isBound() && doc!.sets === 0,
      previousStore,
      touched: doc!.touched,
      silentGot: doc!.silent ? doc!.got : undefined,
      quiet:
         doc!.silentAtBind &&
         !doc!.setAfterBind &&
         Object.keys(host?.bindGivens ?? {}).length > 0,
   };
}

// ---------------------------------------------------------------------------------------------------------------
// Running a scenario: the real page and the real host, two clocks moved in lockstep, and what each shows at rest.

interface Sighting {
   givens: Json[];
   handles: Json[];
}
interface World {
   hostPage: Boot;
   link: FrameLink;
   kind: HostKind;
   page: Boot | null;
   pages: Boot[];
   host: { api: E2eHost; seen: Sighting } | null;
   hosts: { api: E2eHost; seen: Sighting }[];
   deferred: ((token: string) => void)[];
   time: number;
   emitted: Map<number, { name: string; returned: boolean }>;
   arrivals: string[];
   // Armed by sendOnHandles: the host's next handles.changed that lists givens.set answers with this send.
   reaction: Json | null;
   // How many givens reports the current host had heard when the current document or host began.
   mark: number;
   // What the current document's silent givens.set handler was given, in order.
   got: Json[];
}

const canon = (v: unknown): string =>
   JSON.stringify(v, (_k, x) =>
      x && typeof x === "object" && !Array.isArray(x)
         ? Object.fromEntries(
              Object.entries(x).sort(([a], [b]) => (a < b ? -1 : 1)),
           )
         : x,
   );

// Both windows' clocks, one timer at a time in time order, with the tasks between them under the schedule.
async function moveTo(w: World, at: number) {
   const clocks = [w.page?.clock, w.hostPage.clock].filter((c) => !!c);
   w.time = at;
   clocks.forEach((c) => c.setNow(at));
   for (const clock of clocks) await clock.advance(0);
}
function nextTimer(w: World) {
   const due = [w.page?.clock.nextAt(), w.hostPage.clock.nextAt()].filter(
      (t): t is number => typeof t === "number",
   );
   return due.length > 0 ? Math.min(...due) : null;
}
async function advanceTo(w: World, target: number) {
   // A browser runs what is queued before it fires a timer.
   await settleTasks();
   for (;;) {
      const next = nextTimer(w);
      if (next === null || next > target) break;
      await moveTo(w, Math.max(next, w.time));
   }
   await moveTo(w, target);
}

function mountHost(
   w: World,
   step: Extract<Step, { t: "mount" }>,
   names: string[],
) {
   const options: Json = {};
   const token = step.token ?? "none";
   if (token === "sync") options.getToken = () => "tok";
   if (token === "deferred") {
      options.getToken = () =>
         new Promise<string>((resolve) => w.deferred.push(resolve));
   }
   if (token === "throws") {
      options.getToken = () => {
         throw new Error("no token");
      };
   }
   if (token === "hang") options.getToken = () => new Promise<string>(() => {});
   // A deaf host's frame is not the page's: the page's offers and the host's hellos reach nobody.
   const link = step.deaf
      ? frameLink(w.hostPage.win, HOST, APP_ORIGIN)
      : w.link;
   const api = w.kind.mount(
      w.hostPage,
      link,
      options,
      step.again ? w.host?.api : undefined,
   );
   const seen: Sighting = { givens: [], handles: [] };
   api.on("givens.changed", (p) => seen.givens.push(plain(p)));
   api.on("handles.changed", (p) => {
      const heard = plain(p);
      seen.handles.push(heard);
      if (w.reaction && heard.handles.includes("givens.set")) {
         const patch = w.reaction;
         w.reaction = null;
         api.send("givens.set", { givens: patch }).catch(() => {});
      }
   });
   for (const name of names) {
      api.on(name, () => w.arrivals.push(name));
   }
   w.host = { api, seen };
   w.hosts.push(w.host);
   w.mark = 0;
}

async function doStep(w: World, step: Step, at: number, names: string[]) {
   switch (step.t) {
      case "mount":
         mountHost(w, step, names);
         break;
      case "page": {
         // The runtime sets its timers as it loads, on a clock that starts at 0.
         if (w.time !== 0) throw new Error("a page loads before time moves");
         w.mark = w.host?.seen.givens.length ?? 0;
         w.got = [];
         // The old document is gone: its port ends close, and a hello aimed at it lands nowhere.
         if (w.page) w.link.unload();
         const page = pageIn(w.link, w.host!.api.src, {
            loading: step.loading,
         });
         // happy-dom fires the window's load event itself, in real time, and the runtime answers it with a resize post;
         // a schedule must not depend on when.
         const dispatch = page.win.dispatchEvent.bind(page.win);
         page.win.dispatchEvent = (e: Event) =>
            e.type === "load" ? true : dispatch(e);
         w.page = page;
         w.pages.push(page);
         break;
      }
      case "set":
         w.page!.Publisher.setGivens(step.patch);
         break;
      case "register":
         if (step.via === "onGivensChange") {
            w.page!.Publisher.onGivensChange(() => {});
         } else if (step.via === "silent") {
            w.page!.Publisher.on("givens.set", (p: Json) => {
               w.got.push(plain(p.givens));
            });
         } else {
            const { Publisher } = w.page!;
            Publisher.on("givens.set", (p: Json) =>
               Publisher.setGivens(p.givens),
            );
         }
         break;
      case "handle":
         w.page!.Publisher.on(step.type, () => {});
         break;
      case "emit": {
         const returned = w.page!.Publisher.emit(step.name, { at });
         w.emitted.set(at, { name: step.name, returned });
         break;
      }
      case "send":
         w.host!.api.send("givens.set", { givens: step.patch }).catch(() => {});
         break;
      case "load":
         w.host!.api.load();
         break;
      case "dcl": {
         const doc = w.page!.win.document;
         Object.defineProperty(doc, "readyState", {
            value: "interactive",
            configurable: true,
         });
         doc.dispatchEvent(new w.page!.win.Event("DOMContentLoaded"));
         break;
      }
      case "destroy":
         w.host!.api.destroy();
         break;
      case "sendOnHandles":
         w.reaction = step.patch;
         break;
      case "settle":
         await settleTasks();
         break;
      case "token":
         w.deferred.splice(0).forEach((resolve) => resolve("tok-1"));
         await settleTasks();
         break;
      case "advance":
         await advanceTo(w, w.time + step.ms);
         break;
   }
}

function check(w: World, want: Expectation): Violation[] {
   const out: Violation[] = [];
   const store = plain(w.page!.Publisher.givens);
   // I1: at rest the page's store is the store the model computes, and the host last heard it.
   if (canon(store) !== canon(want.store)) {
      out.push({ invariant: "I1 store", expected: want.store, seen: store });
   }
   if (want.hostHears && w.host) {
      // Only what this host heard from this document counts.
      const since = w.host.seen.givens.slice(w.mark);
      if (!want.touched || want.quiet) {
         if (since.length > 0) {
            out.push({
               invariant: "I1 host",
               expected:
                  "no report: the store was never set, or its handler took the bind's givens",
               seen: since,
            });
         }
      } else if (since.length > 0) {
         const last = since[since.length - 1].givens;
         if (canon(last) !== canon(want.store)) {
            out.push({
               invariant: "I1 host",
               expected: want.store,
               seen: last,
            });
         }
      } else if (canon(want.bindGivens) !== canon(want.store)) {
         out.push({
            invariant: "I1 host",
            expected: want.store,
            seen: `nothing heard from this document; the model's bind givens ${canon(want.bindGivens)}`,
         });
      }
   }
   // I5: a silent handler is handed what the host held, so a reload does not lose it.
   if (want.silentGot !== undefined) {
      const got = w.got.length > 0 ? w.got[w.got.length - 1] : null;
      if (canon(got) !== canon(want.silentGot)) {
         out.push({
            invariant: "I5 handler",
            expected: want.silentGot,
            seen: got,
         });
      }
   }
   // I2: one host instance never hears the same snapshot twice running.
   for (const [n, h] of w.hosts.entries()) {
      for (const kind of ["givens", "handles"] as const) {
         const heard = h.seen[kind];
         for (let i = 1; i < heard.length; i++) {
            if (canon(heard[i]) === canon(heard[i - 1])) {
               out.push({
                  invariant: `I2 ${kind}.changed`,
                  expected: `no repeat of ${canon(heard[i])} to host ${n + 1}`,
                  seen: `${heard.length} heard, #${i} and #${i + 1} equal`,
               });
               break;
            }
         }
      }
   }
   // I3: an emit that returned true arrives once unless the contract excuses it, one that returned false never.
   for (const [at, e] of w.emitted) {
      const count = w.arrivals.filter((n) => n === e.name).length;
      const returns = want.returns[at];
      if (returns !== undefined && e.returned !== returns) {
         out.push({
            invariant: "I3 emit return",
            expected: returns,
            seen: e.returned,
         });
      }
      if (!e.returned) {
         if (count > 0) {
            out.push({
               invariant: "I3 emit delivery",
               expected: `${e.name} returned false and never arrives`,
               seen: `arrived ${count}x`,
            });
         }
      } else if (count > 1) {
         out.push({
            invariant: "I3 emit delivery",
            expected: `${e.name} at most once`,
            seen: `arrived ${count}x`,
         });
      } else if (count === 0 && !want.exempt[at]) {
         out.push({
            invariant: "I3 emit delivery",
            expected: `${e.name} once`,
            seen: "never arrived",
         });
      }
   }
   // I4: a reload at rest starts with the store the model had for the previous document.
   if (want.carries && canon(store) !== canon(want.previousStore)) {
      out.push({
         invariant: "I4 reload",
         expected: want.previousStore,
         seen: store,
      });
   }
   return out;
}

// The schedule the chooser is steering: runs the scenario once and returns what broke.
async function execute(
   scenario: Scenario,
   kind: HostKind,
   want: Expectation,
): Promise<Violation[]> {
   const realChannel = globalThis.MessageChannel;
   const realSetTimeout = globalThis.setTimeout;
   const realClearTimeout = globalThis.clearTimeout;
   const hostPage = bootHost();
   const w: World = {
      hostPage,
      link: frameLink(hostPage.win, HOST, APP_ORIGIN),
      kind,
      page: null,
      pages: [],
      host: null,
      hosts: [],
      deferred: [],
      time: 0,
      emitted: new Map(),
      arrivals: [],
      reaction: null,
      mark: 0,
      got: [],
   };
   const names = [
      ...new Set(
         scenario.steps.flatMap((x) => (x.t === "emit" ? [x.name] : [])),
      ),
   ];
   // The bridge has no window to take a clock from, so it runs on the host window's.
   globalThis.MessageChannel = FakeMessageChannel as never;
   globalThis.setTimeout = hostPage.clock.setTimeout as never;
   globalThis.clearTimeout = hostPage.clock.clearTimeout as never;
   try {
      for (const [at, step] of scenario.steps.entries()) {
         await doStep(w, step, at, names);
      }
      await settleTasks();
      for (let limit = w.time + 120000; ; ) {
         const next = nextTimer(w);
         if (next === null || next > limit) break;
         await moveTo(w, Math.max(next, w.time));
      }
      await settleTasks();
      return check(w, want);
   } finally {
      globalThis.MessageChannel = realChannel;
      globalThis.setTimeout = realSetTimeout;
      globalThis.clearTimeout = realClearTimeout;
      await closeWindows();
   }
}

// ---------------------------------------------------------------------------------------------------------------
// The scenarios. Each is a sentence, runs through both hosts unless it needs a remount, and names the model's store
// where the order of its steps is the point.

const SCENARIOS: Scenario[] = [
   {
      id: "overwrite-and-remove",
      name: "a page that overwrites and removes givens before delivery ends with the last of them, though several reports and an async getToken are in flight",
      steps: [
         s.mount("deferred"),
         s.page(),
         s.register(),
         s.set({ region: "east" }),
         s.set({ region: "west", year: 2024 }),
         s.set({ year: null }),
         s.settle,
         s.load,
         s.settle,
         s.token,
      ],
      store: { region: "west" },
   },
   {
      id: "late-registration-on-givens-change",
      name: "a page that registers onGivensChange after its bind takes the givens the host handed it, under its own",
      steps: [
         s.mount(),
         s.send({ region: "EMEA" }),
         s.page(),
         s.set({ year: 2024 }),
         s.bound,
         s.register("onGivensChange"),
         s.settle,
      ],
      store: { region: "EMEA", year: 2024 },
   },
   {
      id: "late-registration-on-givens-set",
      name: "a page that registers Publisher.on('givens.set') after its bind takes the givens the host handed it, under its own",
      steps: [
         s.mount(),
         s.send({ region: "EMEA" }),
         s.page(),
         s.set({ year: 2024 }),
         s.bound,
         s.register("on"),
         s.settle,
      ],
      store: { region: "EMEA", year: 2024 },
   },
   {
      id: "send-before-late-registration",
      name: "a host send between the bind and a late registration reaches the page once it registers",
      steps: [
         s.mount(),
         s.page(),
         s.set({ region: "east" }),
         s.bound,
         s.send({ year: 2025 }),
         s.settle,
         s.register(),
         s.settle,
      ],
      store: { region: "east", year: 2025 },
   },
   {
      id: "send-between-handles-and-report",
      name: "a host send made from inside its handles.changed, when the page takes givens.set at late registration, converges on one store",
      steps: [
         s.mount(),
         s.send({ region: "EMEA" }),
         s.page(),
         s.bound,
         s.sendOnHandles({ year: 2025 }),
         s.register(),
         s.settle,
      ],
      store: { region: "EMEA", year: 2025 },
   },
   {
      id: "set-bind-set-register",
      name: "a page set before the bind loses to the host's givens on their keys, and one set after the bind and before late registration loses to them too",
      steps: [
         s.mount(),
         s.send({ region: "EMEA" }),
         s.page(),
         s.set({ region: "east", tier: "a" }),
         s.bound,
         s.set({ region: "west", plan: "pro" }),
         s.register(),
         s.settle,
      ],
      store: { region: "EMEA", tier: "a", plan: "pro" },
   },
   {
      id: "reload-at-rest",
      name: "a reloaded page that takes givens starts with the store the previous document ended with",
      steps: [
         s.mount("sync"),
         s.page(),
         s.register(),
         s.set({ region: "APAC", year: 2024 }),
         s.bound,
         s.page(),
         s.load,
         s.register(),
         s.bound,
      ],
      store: { region: "APAC", year: 2024 },
   },
   {
      id: "reload-at-rest-late-registration",
      name: "a reloaded page that registers after its bind still gets the store the previous document ended with",
      steps: [
         s.mount("sync"),
         s.page(),
         s.register(),
         s.set({ region: "APAC" }),
         s.bound,
         s.page(),
         s.load,
         s.bound,
         s.register(),
         s.settle,
      ],
      store: { region: "APAC" },
   },
   {
      id: "reload-during-bind",
      name: "a page reloaded while its bind is pending starts from what the host holds, not from the lost document's sets",
      steps: [
         s.mount("deferred"),
         s.send({ tier: "gold" }),
         s.page(),
         s.register(),
         s.set({ region: "APAC" }),
         s.settle,
         s.load,
         s.settle,
         s.page(),
         s.load,
         s.register(),
         s.settle,
         s.token,
      ],
      store: { tier: "gold" },
   },
   {
      id: "custom-handler-across-reloads",
      name: "a page whose own givens.set handler keeps what it is given and never calls setGivens is handed the host's givens by each reload's bind, and reports none of them back",
      steps: [
         s.mount("sync"),
         s.send({ region: "EMEA" }),
         s.page(),
         s.register("silent"),
         s.bound,
         s.page(),
         s.load,
         s.register("silent"),
         s.bound,
         s.page(),
         s.load,
         s.register("silent"),
         s.bound,
      ],
      store: {},
   },
   {
      id: "custom-handler-set-after-bind",
      name: "a page whose own givens.set handler took a bind's givens reports the store a later setGivens makes",
      steps: [
         s.mount("sync"),
         s.send({ region: "EMEA" }),
         s.page(),
         s.register("silent"),
         s.bound,
         s.set({ year: 2024 }),
         s.settle,
      ],
      store: { year: 2024 },
   },
   {
      id: "seed-tombstone",
      name: "a null the host sends while the page has no givens handler removes the page's own key when it registers",
      steps: [
         s.mount(),
         s.page(),
         s.set({ a: 1 }),
         s.bound,
         s.send({ a: null }),
         s.settle,
         s.register(),
         s.settle,
      ],
      store: {},
   },
   {
      id: "custom-handler-replaces-held",
      name: "a page with its own givens.set handler that also calls setGivens replaces held with its store: the host's sends are not in the next bind",
      steps: [
         s.mount("sync"),
         s.send({ region: "EMEA" }),
         s.page(),
         s.set({ year: 2024 }),
         s.bound,
         s.register("silent"),
         s.settle,
         s.page(),
         s.load,
         s.set({ year: 2024 }),
         s.bound,
      ],
      store: { year: 2024 },
   },
   {
      id: "late-silent-handler-after-a-report",
      name: "a page whose own givens.set handler registers after it reported its store at the bind does not report it again",
      steps: [
         s.mount("sync"),
         s.send({ region: "EMEA" }),
         s.page(),
         s.set({ year: 2024 }),
         s.bound,
         s.register("silent"),
         s.settle,
      ],
   },
   {
      id: "silent-handler-keeps-a-send-after-it-reported",
      name: "a page whose own givens.set handler keeps a host send after the page reported its store: the next document's bind carries the send as well as the report",
      steps: [
         s.mount("sync"),
         s.page(),
         s.set({ year: 2024 }),
         s.bound,
         s.register("silent"),
         s.settle,
         s.send({ region: "EMEA" }),
         s.settle,
         s.page(),
         s.load,
         s.register(),
         s.bound,
      ],
   },
   {
      id: "second-silent-handler-promotes-nothing",
      name: "a second own givens.set handler changes no handles, so it does not promote the page's report over what the host has sent since",
      steps: [
         s.mount("sync"),
         s.page(),
         s.set({ year: 2024 }),
         s.bound,
         s.register("silent"),
         s.settle,
         s.send({ region: "EMEA" }),
         s.settle,
         s.register("silent"),
         s.settle,
         s.page(),
         s.load,
         s.register(),
         s.bound,
      ],
   },
   {
      id: "late-silent-handler-after-no-report",
      name: "a page whose store equals what its bind carried never reported, so a late own givens.set handler promotes nothing: the host's later send stays held for the next bind",
      steps: [
         s.mount("sync"),
         s.send({ region: "EMEA" }),
         s.page(),
         s.set({ region: "EMEA" }),
         s.bound,
         s.send({ tier: "gold" }),
         s.settle,
         s.register("silent"),
         s.settle,
         s.page(),
         s.load,
         s.register(),
         s.bound,
      ],
   },
   {
      id: "custom-handler-remount-after-set",
      name: "a page whose own givens.set handler set the store after a bind does not tell a remounted host that store when the new bind carries givens",
      hosts: [BRIDGE],
      steps: [
         s.mount("sync"),
         s.page(),
         s.register("silent"),
         s.bound,
         s.set({ year: 2024 }),
         s.settle,
         s.destroy,
         s.mount("sync", { again: true }),
         s.send({ region: "EMEA" }),
         s.bound,
      ],
      store: { year: 2024 },
   },
   {
      id: "custom-handler-remount",
      name: "a page whose own givens.set handler took a bind's givens does not tell a remounted host the store it set earlier, until its next setGivens",
      hosts: [BRIDGE],
      steps: [
         s.mount("sync"),
         s.page(),
         s.register("silent"),
         s.set({ year: 2024 }),
         s.bound,
         s.destroy,
         s.mount("sync", { again: true }),
         s.send({ region: "EMEA" }),
         s.bound,
      ],
      store: { year: 2024 },
   },
   {
      id: "remount-after-bind",
      name: "a page whose bridge is destroyed and made again on the same frame tells the new bridge its givens",
      hosts: [BRIDGE],
      steps: [
         s.mount("sync"),
         s.page(),
         s.register(),
         s.set({ region: "EMEA" }),
         s.bound,
         s.emit("app.during"),
         s.settle,
         s.destroy,
         s.emit("app.gap"),
         s.mount("sync", { again: true }),
         s.bound,
      ],
      store: { region: "EMEA" },
   },
   {
      id: "remount-with-emit-in-flight",
      name: "an emit made while a replacement bridge's proof is unanswered reaches that bridge once it binds",
      hosts: [BRIDGE],
      steps: [
         s.mount("sync"),
         s.page(),
         s.bound,
         s.destroy,
         s.mount("deferred", { again: true }),
         s.settle,
         s.emit("app.during"),
         s.settle,
         s.token,
      ],
   },
   {
      id: "strict-mode-create-destroy-create",
      name: "a bridge created, destroyed and created again before the page loads binds the page once",
      hosts: [BRIDGE],
      steps: [
         s.mount("sync"),
         s.destroy,
         s.mount("sync", { again: true }),
         s.page(),
         s.register(),
         s.set({ region: "EMEA" }),
         s.bound,
         s.emit("app.after"),
         s.settle,
      ],
      store: { region: "EMEA" },
   },
   {
      id: "send-then-remount-then-register",
      name: "a givens.set from the first bridge survives a remount to a second, and the page takes it when it registers",
      hosts: [BRIDGE],
      steps: [
         s.mount("sync"),
         s.page(),
         s.bound,
         s.send({ region: "EMEA" }),
         s.settle,
         s.destroy,
         s.mount("sync", { again: true }),
         s.bound,
         s.register(),
         s.settle,
      ],
      store: { region: "EMEA" },
   },
   {
      id: "two-hellos-before-the-proof",
      name: "a page that gets a hello from the offer and another from the iframe's load before it proves binds once, with its givens",
      steps: [
         s.mount("deferred"),
         s.page({ loading: true }),
         s.set({ region: "EMEA" }),
         s.register(),
         s.settle,
         s.load,
         s.settle,
         s.dcl,
         s.settle,
         s.token,
      ],
      store: { region: "EMEA" },
   },
   {
      id: "slow-get-token",
      name: "a getToken that settles after other traffic still binds the page with the host's givens",
      steps: [
         s.mount("deferred"),
         s.page(),
         s.register(),
         s.set({ region: "EMEA" }),
         s.emit("app.early"),
         s.settle,
         s.load,
         s.send({ year: 2025 }),
         s.settle,
         s.token,
         s.emit("app.late"),
         s.settle,
      ],
      store: { region: "EMEA", year: 2025 },
   },
   {
      id: "hung-get-token",
      name: "a getToken that never settles binds the page without a token at the host's 10 s bound",
      steps: [
         s.mount("hang"),
         s.page(),
         s.register(),
         s.set({ region: "EMEA" }),
         s.emit("app.early"),
         s.settle,
         s.send({ year: 2025 }),
         s.advance(10000, true),
         s.emit("app.late"),
         s.settle,
      ],
      store: { region: "EMEA", year: 2025 },
   },
   {
      id: "throwing-get-token",
      name: "a getToken that throws binds the page without a token at once",
      steps: [
         s.mount("throws"),
         s.page(),
         s.register(),
         s.set({ region: "EMEA" }),
         s.emit("app.early"),
         s.send({ year: 2025 }),
         s.bound,
         s.emit("app.late"),
         s.settle,
      ],
      store: { region: "EMEA", year: 2025 },
   },
   {
      id: "early-hello-late-dom-content-loaded",
      name: "an emit made before 5 s, and one made at 6 s, reach the host once when the page's hello came early but DOMContentLoaded comes after 5 s",
      steps: [
         s.mount("sync"),
         s.page({ loading: true }),
         s.set({ region: "EMEA" }),
         s.register(),
         s.settle,
         s.emit("app.early"),
         s.advance(6000),
         s.emit("app.six"),
         s.dcl,
         s.bound,
      ],
      store: { region: "EMEA" },
   },
   {
      id: "emit-before-any-timer",
      name: "an emit made at load, with the hello and the bind still queued, is delivered once when 6 s pass in one step",
      steps: [
         s.mount("sync"),
         s.page(),
         s.emit("app.x"),
         s.advance(6000, true),
      ],
      store: {},
   },
   {
      id: "emit-survives-a-remount",
      name: "an emit made while the first bridge's proof is unanswered reaches the replacement bridge once, though the first is destroyed",
      hosts: [BRIDGE],
      steps: [
         s.mount("deferred"),
         s.page(),
         s.settle,
         s.emit("app.held"),
         s.destroy,
         s.mount("deferred", { again: true }),
         s.settle,
         s.token,
      ],
      store: {},
   },
   {
      id: "no-hello-within-5s",
      name: "an emit made before 5 s with no hello may be lost, and one made after 5 s with still no hello returns false and never arrives",
      steps: [
         s.mount("sync", { deaf: true }),
         s.page(),
         s.set({ region: "EMEA" }),
         s.emit("app.early"),
         s.advance(6000),
         s.emit("app.late"),
         s.settle,
      ],
      store: { region: "EMEA" },
   },
   {
      id: "emit-cap",
      name: "the 101st emit made before a bind returns false and never arrives, and the first 100 each arrive once",
      steps: [
         s.mount("deferred"),
         s.page(),
         s.settle,
         ...Array.from({ length: EVENT_LIMIT + 1 }, (_, i) =>
            s.emit(`app.cap-${i}`),
         ),
         s.token,
      ],
      store: {},
   },
   {
      id: "duplicate-snapshots",
      name: "a startup report made while the host's second hello is out is heard once, after the bind",
      steps: [
         s.mount("deferred"),
         s.page(),
         s.set({ region: "EMEA" }),
         s.settle,
         s.load,
         s.settle,
         s.token,
      ],
      store: { region: "EMEA" },
   },
   {
      id: "duplicate-handles-and-givens",
      name: "the handles and the givens a page held for the bind are each heard once",
      steps: [
         s.mount("deferred"),
         s.page(),
         s.settle,
         s.handle("app.a"),
         s.set({ region: "EMEA" }),
         s.settle,
         s.load,
         s.settle,
         s.token,
      ],
      store: { region: "EMEA" },
   },
];

// ---------------------------------------------------------------------------------------------------------------

const stats: string[] = [];

function describeReds(
   scenario: Scenario,
   kind: HostKind,
   result: Exploration,
): string {
   const lines = [
      `"${scenario.name}", through ${kind.name} (${scenario.id}, ${kind.id}): ${result.reds.length} of ${result.explored + result.sampled} schedules broke an invariant`,
   ];
   const byInvariant = new Map<
      string,
      { n: number; first: Red; v: Violation }
   >();
   for (const red of result.reds) {
      for (const v of red.violations) {
         const seen = byInvariant.get(v.invariant);
         if (seen) seen.n++;
         else byInvariant.set(v.invariant, { n: 1, first: red, v });
      }
   }
   for (const [invariant, { n, first, v }] of byInvariant) {
      lines.push(
         `  ${invariant} (${n} schedules): expected ${JSON.stringify(v.expected)}, saw ${JSON.stringify(v.seen)}`,
         `    first: ${first.how}; replay with BUS_EXPLORE_REPLAY='${scenario.id}|${kind.id}|${first.vector.join(",") || "-"}'`,
      );
   }
   return lines.join("\n");
}

describe("the data-app bus, under every order of the browser's task sources", () => {
   const replay = REPLAY
      ? (() => {
           const [id, host, vector = ""] = REPLAY.split("|");
           return {
              id,
              host,
              picks:
                 vector === "-" || vector === ""
                    ? []
                    : vector.split(",").map(Number),
           };
        })()
      : null;
   // A hook that stopped offering choices leaves every scenario one schedule long and green: some scenario must branch.
   const coverage = new Map<string, { ran: number; branched: number }>();
   afterAll(() => {
      if (REPORT) console.log(stats.join("\n"));
      if (replay) return;
      for (const [host, { ran, branched }] of coverage) {
         const total = SCENARIOS.filter((s) =>
            (s.hosts ?? [EMBED, BRIDGE]).some((k) => k.id === host),
         ).length;
         // A filtered run holds no claim about the whole.
         if (ran === total) {
            expect([host, branched > 0]).toEqual([host, true]);
         }
      }
   });

   for (const scenario of SCENARIOS) {
      for (const kind of scenario.hosts ?? [EMBED, BRIDGE]) {
         if (replay && (replay.id !== scenario.id || replay.host !== kind.id)) {
            continue;
         }
         it(`${scenario.name}, through ${kind.name}`, async () => {
            const want = reference(scenario.steps);
            if (scenario.store && canon(want.store) !== canon(scenario.store)) {
               throw new Error(
                  `the model's store ${canon(want.store)} is not the one the scenario spells out, ${canon(scenario.store)}`,
               );
            }
            const run = () => execute(scenario, kind, want);
            const t0 = performance.now();
            let result: Exploration;
            if (replay) {
               const done = await runSchedule(run, replay.picks);
               result = {
                  explored: 1,
                  sampled: 0,
                  exhausted: false,
                  reds:
                     done.violations.length > 0
                        ? [
                             {
                                vector: done.vector,
                                how: "the replayed schedule",
                                violations: done.violations,
                             },
                          ]
                        : [],
               };
            } else {
               result = await explore(run, CAP, SAMPLES, SEED);
            }
            const seen = coverage.get(kind.id) ?? { ran: 0, branched: 0 };
            seen.ran++;
            if (result.explored > 1 || !result.exhausted) seen.branched++;
            coverage.set(kind.id, seen);
            stats.push(
               `${scenario.id} | ${kind.id} | explored ${result.explored}${result.exhausted ? " (all)" : ""} | sampled ${result.sampled} | ${Math.round(performance.now() - t0)} ms | ${result.reds.length} red`,
            );
            if (result.reds.length > 0) {
               throw new Error(describeReds(scenario, kind, result));
            }
         }, 300000);
      }
   }
});

describe("the explorer's reference model", () => {
   it("refuses a scenario whose emit names repeat, which I3 would count together", () => {
      expect(() =>
         reference([s.mount(), s.page(), s.emit("app.a"), s.emit("app.a")]),
      ).toThrow("unique");
   });
});

describe("the explorer's own schedule enumeration", () => {
   // Two sources with two tasks each, queued at once: the heads of both are due until one drains.
   const A = {};
   const B = {};
   const order: string[] = [];
   const queueFour = async () => {
      order.length = 0;
      for (const [source, name] of [
         [A, "a1"],
         [A, "a2"],
         [B, "b1"],
         [B, "b2"],
      ] as const) {
         queueTask(source, () => order.push(name));
      }
      await settleTasks();
      return [];
   };

   it("runs the first-queued task when no schedule is chosen", async () => {
      await queueFour();
      expect(order).toEqual(["a1", "a2", "b1", "b2"]);
   });

   it("visits each of the six interleavings of two sources once, each source in its own order, and replays one by its vector", async () => {
      const seen: { order: string; vector: number[] }[] = [];
      const run = async () => {
         const v = await queueFour();
         return v;
      };
      let prefix: number[] | null = [];
      while (prefix) {
         const done = await runSchedule(run, prefix);
         seen.push({ order: order.join(""), vector: done.vector });
         prefix = nextPrefix(done.trace);
      }
      expect(seen).toHaveLength(6);
      expect(new Set(seen.map((x) => x.order)).size).toBe(6);
      for (const { order: o } of seen) {
         expect(o.indexOf("a1")).toBeLessThan(o.indexOf("a2"));
         expect(o.indexOf("b1")).toBeLessThan(o.indexOf("b2"));
      }
      const fourth = seen[3];
      await runSchedule(run, fourth.vector);
      expect(order.join("")).toBe(fourth.order);
   });

   it("stops at the cap and samples the same schedules from the same seed", async () => {
      const orders: string[] = [];
      const record = async () => {
         await queueFour();
         orders.push(order.join(""));
         return [];
      };
      const first = await explore(record, 3, 4, 7);
      const second = await explore(record, 3, 4, 7);
      expect(first.exhausted).toBe(false);
      expect([first.explored, first.sampled]).toEqual([3, 4]);
      expect([second.explored, second.sampled]).toEqual([3, 4]);
      expect(orders.slice(0, 7)).toEqual(orders.slice(7));
   });
});
