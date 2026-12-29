// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Connection } from "@malloydata/malloy";
import { describe, expect, it, jest } from "bun:test";
import { DescribeTimeoutError } from "./describe_timeout";
import { SchemaWaits } from "./extract_schema_waits";

const LIMIT = 30_000;
type Answer =
   | { after: number; error?: string }
   | "never"
   | "held"
   | "remembered";

describe("what a load waits for its extracts' schemas", () => {
   /** `work`'s result and how long it took, on a clock moved on until it ends. */
   async function timed<T>(work: () => Promise<T>): Promise<[T, number]> {
      jest.useFakeTimers();
      try {
         let took = 0;
         let done = false;
         const ended = work().finally(() => (done = true));
         ended.catch(() => {});
         for (;;) {
            // A turn of the event loop, which the fake timers leave alone.
            await new Promise((resolve) => setImmediate(resolve));
            if (done) return [await ended, took];
            jest.advanceTimersByTime(100);
            took += 100;
         }
      } finally {
         jest.useRealTimers();
      }
   }

   /** A connection whose tables are answered as `answers` says, by path. */
   const waitsOver = (answers: Record<string, Answer>, layers = 1) => {
      const answer = async (path: string): Promise<{ error?: string }> => {
         const one = answers[path];
         if (one === "never") await new Promise(() => {});
         // The connection can take a turn of the event loop for this one.
         if (one === "remembered") await new Promise((r) => setImmediate(r));
         if (typeof one !== "object") return {};
         await new Promise((resolve) => setTimeout(resolve, one.after));
         return one.error === undefined ? {} : { error: one.error };
      };
      const connection = {
         name: "pg",
         schemaCache: Object.fromEntries(
            Object.entries(answers)
               .filter(([, one]) => one === "remembered")
               .map(([path]) => [path, {}]),
         ),
         fetchSchemaForTables: async (tables: Record<string, string>) => {
            const schemas: Record<string, unknown> = {};
            const errors: Record<string, string> = {};
            for (const [key, path] of Object.entries(tables)) {
               const { error } = await answer(path);
               if (error) errors[key] = error;
               else schemas[key] = { name: path };
            }
            return { schemas, errors };
         },
         fetchSchemaForSQLStruct: ({ selectStr }: { selectStr: string }) =>
            answer(selectStr),
      } as unknown as Connection;
      const waits = new SchemaWaits(LIMIT, (error) =>
         String(error).includes("timeout expired"),
      );
      let read = connection;
      for (let i = 0; i < layers; i++) read = waits.reading(read);
      return {
         tables: (...paths: string[]) =>
            timed(() =>
               read.fetchSchemaForTables(
                  Object.fromEntries(paths.map((path) => [path, path])),
                  {},
               ),
            ),
         sql: (selectStr: string) =>
            timed<{ error?: unknown }>(() =>
               read
                  .fetchSchemaForSQLStruct({ connection: "pg", selectStr }, {})
                  .catch((error: unknown) => ({ error })),
            ),
      };
   };
   const never = Object.fromEntries(
      Array.from({ length: 9 }, (_, i) => [`never${i}`, "never" as const]),
   );

   it("waits once for a connection that never answers, and five seconds for all its later reads", async () => {
      const { tables, sql } = waitsOver({
         ...never,
         held: "held",
         remembered: "remembered",
      });
      const [{ errors }, took] = await tables(...Object.keys(never));
      expect(took).toBeGreaterThanOrEqual(LIMIT + 5_000);
      expect(took).toBeLessThanOrEqual(LIMIT + 6_000);
      expect(errors.never0).toContain(
         "pg did not answer within the describe's 30000 ms",
      );
      expect(Object.keys(errors)).toEqual(Object.keys(never));
      const [given, more] = await sql("never1");
      expect(given.error).toBeInstanceOf(DescribeTimeoutError);
      expect(more).toBeLessThanOrEqual(100);
      // What memory holds is taken still, and does not make it answer.
      for (const path of ["held", "remembered"]) {
         expect((await tables(path))[0].schemas).toHaveProperty(path);
         expect((await sql("never2"))[1]).toBeLessThanOrEqual(100);
      }
   });

   it("reads forty tables of one connection that take a second each", async () => {
      const paths = Array.from({ length: 40 }, (_, i) => `t${i}`);
      const { tables } = waitsOver(
         Object.fromEntries(paths.map((path) => [path, { after: 1_000 }])),
      );
      const [{ schemas, errors }, took] = await tables(...paths);
      expect(errors).toEqual({});
      expect(Object.keys(schemas)).toEqual(paths);
      expect(took).toBeGreaterThan(LIMIT);
   });

   it("takes an error for an answer, however late: the reads after it have the full limit", async () => {
      const { tables, sql } = waitsOver({
         missing: { after: 29_000, error: "no such table" },
         well: { after: 29_000 },
      });
      const [{ schemas, errors }] = await tables("missing", "well");
      expect(errors).toEqual({ missing: "no such table" });
      expect(schemas).toHaveProperty("well");
      expect((await sql("missing"))[0].error).toBe("no such table");
      expect((await sql("well"))[0].error).toBeUndefined();
   });

   it("gives a connection the full limit again once it answers, with an error too", async () => {
      for (const error of [undefined, "no such table"]) {
         const { tables } = waitsOver({
            stuck: "never",
            quick: { after: 500, ...(error ? { error } : {}) },
            slow: { after: 20_000 },
         });
         const [{ schemas }] = await tables("stuck", "quick", "slow");
         expect(schemas).toHaveProperty("slow");
      }
   });

   it("does not take a connect that timed out for an answer", async () => {
      const { tables } = waitsOver({
         stuck: "never",
         unmade: { after: 500, error: "timeout expired" },
         slow: { after: 20_000 },
      });
      const [{ errors }] = await tables("stuck", "unmade", "slow");
      expect(Object.keys(errors)).toEqual(["stuck", "unmade", "slow"]);
   });

   it("waits once too where the connection it reads is itself one that is waited for", async () => {
      for (const layers of [2, 3]) {
         const { tables, sql } = waitsOver(never, layers);
         const [, took] = await tables("never0");
         expect(took).toBeLessThanOrEqual(LIMIT + 1_000);
         expect((await tables("never1"))[1]).toBeLessThanOrEqual(1_100);
         expect((await sql("never2"))[1]).toBeLessThanOrEqual(1_100);
      }
   });
});
