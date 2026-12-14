// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { withSessionScope } from "../service/sessions/scope";
import { SchemaRefetches } from "./schema_refetch";

/** A stand-in for a Malloy connection's protected schema cache. */
function connection(entries: Record<string, unknown> = {}) {
   return { schemaCache: { ...entries } as Record<string, unknown> };
}

/** A clock the test moves by hand. */
function clock(start = 1000) {
   let now = start;
   return { now: () => now, set: (to: number) => (now = to) };
}

describe("SchemaRefetches", () => {
   it("drops the connection's entry before a refetch, whatever its timestamp says", async () => {
      // Stored under a clock since stepped back: a timestamp comparison
      // would judge it current and skip the refetch.
      const conn = connection({ t: { timestamp: Number.MAX_SAFE_INTEGER } });
      const seen: [string[], boolean][] = [];
      const refetches = new SchemaRefetches<string>(60_000, clock().now);
      const answers = await refetches.fetch(conn, ["t"], 0, async (keys) => {
         seen.push([keys, "t" in conn.schemaCache]);
         return new Map([["t", "fresh"]]);
      });
      expect(seen).toEqual([[["t"], false]]);
      expect(answers.get("t")).toBe("fresh");
   });

   it("leaves no entry behind when the refetch fails, as for a dropped table", async () => {
      const conn = connection({ t: { timestamp: 1 } });
      const refetches = new SchemaRefetches<{ error: string }>(
         60_000,
         clock().now,
      );
      const answers = await refetches.fetch(
         conn,
         ["t"],
         0,
         async () => new Map([["t", { error: "Table not found" }]]),
      );
      expect(answers.get("t")).toEqual({ error: "Table not found" });
      // The connection caches no error, so the next read asks the warehouse.
      expect("t" in conn.schemaCache).toBe(false);
   });

   it("answers a load requested before a refetch from that refetch, not from the connection's cache", async () => {
      const conn = connection({ t: "stale" });
      const time = clock(1000);
      const refetches = new SchemaRefetches<string>(60_000, time.now);
      const calls: string[][] = [];
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      const refetch = async (keys: string[]) => {
         calls.push(keys);
         if (calls.length === 1) await gate;
         return new Map(keys.map((k) => [k, `fresh-${calls.length}`]));
      };

      // Two loads requested at 900 and 950; the first refetches at 1000.
      const first = refetches.fetch(conn, ["t", "u"], 900, refetch);
      time.set(1001);
      const second = refetches.fetch(conn, ["t"], 950, refetch);
      // An older, unrefreshed fetch writes the old schema back meanwhile.
      conn.schemaCache.t = "stale";
      release();
      const [a, b] = await Promise.all([first, second]);
      expect(calls).toEqual([["t", "u"]]);
      expect(a.get("t")).toBe("fresh-1");
      expect(b.get("t")).toBe("fresh-1");

      // A load requested after that refetch began refetches for itself.
      time.set(2000);
      const third = await refetches.fetch(conn, ["t"], 1500, refetch);
      expect(calls.at(-1)).toEqual(["t"]);
      expect(third.get("t")).toBe("fresh-2");
   });

   it("gives a load sharing a refetch that failed the same failure", async () => {
      const conn = connection();
      const time = clock(1000);
      const refetches = new SchemaRefetches<string>(60_000, time.now);
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      const first = refetches.fetch(conn, ["t"], 900, async () => {
         await gate;
         throw new Error("warehouse unreachable");
      });
      const second = refetches.fetch(conn, ["t"], 950, async () => {
         throw new Error("not called");
      });
      release();
      const settled = await Promise.allSettled([first, second]);
      expect(
         settled.map((r) =>
            r.status === "rejected" ? (r.reason as Error).message : r.status,
         ),
      ).toEqual(["warehouse unreachable", "warehouse unreachable"]);
   });

   it("forgets refetches older than its window", async () => {
      const conn = connection();
      const time = clock(1000);
      const refetches = new SchemaRefetches<string>(100, time.now);
      let calls = 0;
      const refetch = async (keys: string[]) => {
         calls += 1;
         return new Map(keys.map((k) => [k, "x"]));
      };
      await refetches.fetch(conn, ["t"], 900, refetch);
      time.set(1200);
      // Requested before the old refetch, but it is past the window.
      await refetches.fetch(conn, ["t"], 950, refetch);
      expect(calls).toBe(2);
   });

   it("reads a key again, once, for the loads that shared a refetch another load's cancel stopped", async () => {
      const conn = connection();
      const time = clock();
      const refetches = new SchemaRefetches<string>(60_000, time.now);
      const owner = new AbortController();
      let reads = 0;
      // The owner's read answers only as a cancelled statement does, once
      // its load is cancelled; every read after it answers fresh.
      const read = (signal: AbortSignal | undefined) => async () => {
         reads += 1;
         if (reads === 1) {
            await new Promise((r) =>
               signal!.addEventListener("abort", () => r(undefined)),
            );
            return new Map([["t", "canceling statement due to user request"]]);
         }
         return new Map([["t", "fresh"]]);
      };
      const fetchUnder = (signal: AbortSignal) =>
         withSessionScope({ signal }, () =>
            refetches.fetch(conn, ["t"], 0, read(signal)),
         );
      const owning = fetchUnder(owner.signal);
      // Two loads requested before the owner's refetch began share it.
      const sharing = [
         fetchUnder(new AbortController().signal),
         fetchUnder(new AbortController().signal),
      ];
      expect(reads).toBe(1);
      owner.abort(new Error("client disconnected"));
      expect((await owning).get("t")).toBe(
         "canceling statement due to user request",
      );
      for (const answers of await Promise.all(sharing)) {
         expect(answers.get("t")).toBe("fresh");
      }
      // One read again, which the second sharer joined.
      expect(reads).toBe(2);
   });

   it("reads nothing again for a sharer cancelled as well, and leaves its entry for the next load", async () => {
      const conn = connection();
      const time = clock();
      const refetches = new SchemaRefetches<string>(60_000, time.now);
      const owner = new AbortController();
      const sharer = new AbortController();
      let reads = 0;
      const read = (signal: AbortSignal) => async () => {
         reads += 1;
         if (reads === 1) {
            await new Promise((r) =>
               signal.addEventListener("abort", () => r(undefined)),
            );
            return new Map([["t", "canceling statement due to user request"]]);
         }
         return new Map([["t", "fresh"]]);
      };
      const fetchUnder = (signal: AbortSignal) =>
         withSessionScope({ signal }, () =>
            refetches.fetch(conn, ["t"], 0, read(signal)),
         );
      const owning = fetchUnder(owner.signal);
      const sharing = fetchUnder(sharer.signal);
      const why = new Error("client disconnected");
      sharer.abort(why);
      owner.abort(new Error("client disconnected"));
      await owning;
      await expect(sharing).rejects.toBe(why);
      expect(reads).toBe(1);
      // A later load is not handed a read under a cancelled signal.
      const later = await fetchUnder(new AbortController().signal);
      expect(later.get("t")).toBe("fresh");
      expect(reads).toBe(2);
   });

   it("refuses a fetch for a load already cancelled", async () => {
      const refetches = new SchemaRefetches<string>(60_000, clock().now);
      const cancelled = new AbortController();
      const why = new Error("cancelled");
      cancelled.abort(why);
      let reads = 0;
      await expect(
         withSessionScope({ signal: cancelled.signal }, () =>
            refetches.fetch(connection(), ["t"], 0, async () => {
               reads += 1;
               return new Map([["t", "fresh"]]);
            }),
         ),
      ).rejects.toBe(why);
      expect(reads).toBe(0);
   });
});

describe("SchemaRefetches, a sharer of a read whose owner stopped", () => {
   it("reads again as soon as the owner is cancelled, without waiting for the owner's read", async () => {
      const conn = connection();
      const time = clock();
      const refetches = new SchemaRefetches<string>(60_000, time.now);
      const owner = new AbortController();
      let reads = 0;
      // The owner's read ignores its cancel and never settles.
      const read = async () => {
         reads += 1;
         if (reads === 1) return new Promise<Map<string, string>>(() => {});
         return new Map([["t", "fresh"]]);
      };
      void withSessionScope({ signal: owner.signal }, () =>
         refetches.fetch(conn, ["t"], 0, read),
      ).catch(() => undefined);
      const sharing = withSessionScope(
         { signal: new AbortController().signal },
         () => refetches.fetch(conn, ["t"], 0, read),
      );
      expect(reads).toBe(1);
      owner.abort(new Error("deadline"));
      const answer = await Promise.race([
         sharing.then((m) => m.get("t")),
         new Promise((r) => setTimeout(() => r("still waiting"), 500)),
      ]);
      expect(answer).toBe("fresh");
      expect(reads).toBe(2);
   });
});

describe("SchemaRefetches, a sharer of a read that settles", () => {
   it("stops listening for the owner's cancel once the read settles", async () => {
      const conn = connection();
      const refetches = new SchemaRefetches<string>(60_000, clock().now);
      const owner = new AbortController();
      const added: unknown[] = [];
      const removed: unknown[] = [];
      const add = owner.signal.addEventListener.bind(owner.signal);
      const remove = owner.signal.removeEventListener.bind(owner.signal);
      owner.signal.addEventListener = ((
         type: string,
         fn: unknown,
         o?: unknown,
      ) => {
         added.push(fn);
         add(type, fn as EventListener, o as AddEventListenerOptions);
      }) as typeof owner.signal.addEventListener;
      owner.signal.removeEventListener = ((type: string, fn: unknown) => {
         removed.push(fn);
         remove(type, fn as EventListener);
      }) as typeof owner.signal.removeEventListener;
      const read = async () => new Map([["t", "fresh"]]);
      const owning = withSessionScope({ signal: owner.signal }, () =>
         refetches.fetch(conn, ["t"], 0, read),
      );
      const sharing = withSessionScope(
         { signal: new AbortController().signal },
         () => refetches.fetch(conn, ["t"], 0, read),
      );
      await Promise.all([owning, sharing]);
      await new Promise((r) => setTimeout(r, 0));
      expect(added.length).toBeGreaterThan(0);
      expect(removed).toEqual(added);
   });
});
