import { describe, expect, it } from "bun:test";
import {
   DeferredForgets,
   type InFlightAnswer,
   SchemaCache,
} from "./schema_cache";

/** Sizes an entry by its string length, so a test can reason in bytes. */
const byLength = (value: string): number => value.length;

describe("SchemaCache", () => {
   it("evicts the least recently used entries to stay within its byte budget", () => {
      const cache = new SchemaCache<string>(6, byLength);
      cache.set("a", "AAA");
      cache.set("b", "BBB");
      expect(cache.get("a")).toBe("AAA");
      cache.set("c", "CC");
      expect(cache.get("b")).toBeUndefined();
      expect(cache.get("a")).toBe("AAA");
      expect(cache.get("c")).toBe("CC");
      expect(cache.bytes).toBe(5);
   });

   it("does not store an entry larger than the whole budget, and keeps the rest", () => {
      const cache = new SchemaCache<string>(4, byLength);
      cache.set("small", "SS");
      cache.set("huge", "HHHHHHHH");
      expect(cache.get("huge")).toBeUndefined();
      expect(cache.get("small")).toBe("SS");
   });

   it("replacing an entry releases the bytes of the one it replaces", () => {
      const cache = new SchemaCache<string>(10, byLength);
      cache.set("t", "TTTTTT");
      cache.set("t", "TT");
      expect(cache.bytes).toBe(2);
      expect(cache.size).toBe(1);
   });

   it("stores nothing when its budget is zero", () => {
      const cache = new SchemaCache<string>(0, byLength);
      cache.set("t", "T");
      expect(cache.get("t")).toBeUndefined();
      expect(cache.size).toBe(0);
   });

   it("measures entries by their serialized size by default", () => {
      const cache = new SchemaCache<{ name: string }>(1000);
      cache.set("t", { name: "orders" });
      expect(cache.bytes).toBe(JSON.stringify({ name: "orders" }).length);
   });

   it("counts a joined fetch as a hit only when the caller says it was answered", async () => {
      const cache = new SchemaCache<string>(100, byLength);
      cache.set("t", "T");
      cache.get("t");
      cache.get("missing");
      let resolve: (v: InFlightAnswer<string>) => void = () => {};
      cache.trackInFlight(
         "u",
         new Promise<InFlightAnswer<string>>((r) => (resolve = r)),
      );
      const joined = cache.joinInFlight("u");
      expect(cache.hits).toBe(1);
      resolve({ value: "U" });
      expect(await joined).toEqual({ value: "U" });
      cache.noteJoinedHit();
      expect(cache.hits).toBe(2);
   });

   it("shares a fetch's error with the requests that joined it", async () => {
      const cache = new SchemaCache<string>(100, byLength);
      cache.trackInFlight(
         "t",
         Promise.resolve({ error: "relation t does not exist" }),
      );
      expect(await cache.joinInFlight("t")).toEqual({
         error: "relation t does not exist",
      });
   });

   it("answers a joined fetch that rejected with its message, and forgets it once settled", async () => {
      const cache = new SchemaCache<string>(100, byLength);
      cache.trackInFlight("t", Promise.reject(new Error("warehouse down")));
      expect(await cache.joinInFlight("t")).toEqual({
         error: "warehouse down",
      });
      await Promise.resolve();
      await Promise.resolve();
      expect(cache.joinInFlight("t")).toBeUndefined();
   });
});

describe("DeferredForgets", () => {
   function setup() {
      const cache = new SchemaCache<string>(100, byLength);
      cache.set("t", "old");
      cache.set("u", "old");
      return { cache, forgets: new DeferredForgets(cache) };
   }

   it("forgets at once when no job runs", () => {
      const { cache, forgets } = setup();
      forgets.forget(["t"]);
      expect(cache.get("t")).toBeUndefined();
      expect(cache.get("u")).toBe("old");
   });

   it("holds a forget until every running job ends, so no load reads two versions of a table", () => {
      const { cache, forgets } = setup();
      forgets.jobStarted("load-1");
      forgets.jobStarted("copy-1");
      forgets.forget(["t"]);
      // The running load still reads the entry it may already have used.
      expect(cache.get("t")).toBe("old");
      expect(forgets.held).toBe(1);
      forgets.jobEnded("load-1");
      expect(cache.get("t")).toBe("old");
      forgets.jobEnded("copy-1");
      // Before the next job starts.
      expect(cache.get("t")).toBeUndefined();
      expect(cache.get("u")).toBe("old");
      expect(forgets.held).toBe(0);
   });

   it("forgets everything at once when no job runs, else once the last job ends", () => {
      const { cache, forgets } = setup();
      forgets.jobStarted("check-1");
      forgets.forgetAll();
      expect(cache.get("t")).toBe("old");
      forgets.jobEnded("check-1");
      expect(cache.size).toBe(0);
      expect(cache.bytes).toBe(0);
      cache.set("t", "new");
      // Once alone: the next job's end drops nothing.
      forgets.jobStarted("check-2");
      forgets.jobEnded("check-2");
      expect(cache.get("t")).toBe("new");
      forgets.forgetAll();
      expect(cache.get("t")).toBeUndefined();
   });
});
