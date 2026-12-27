// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** What the statement gate admits on a locked instance, and what it remembers. */

import { DuckDBInstance, DuckDBPreparedStatement } from "@duckdb/node-api";
import { afterEach, describe, expect, it, spyOn } from "bun:test";
import {
   assertStatementAllowed,
   runAsInternalStatement,
   runAsOperatorSetup,
} from "./duckdb_lockdown";

const locked = { normalized: { lockConfiguration: true } };
const REJECTED = "SQL DuckDB's parser rejects";

/** What the gate says of `sql`: undefined when it admits it. */
async function refusal(sql: string): Promise<string | undefined> {
   try {
      await assertStatementAllowed(locked, sql);
      return undefined;
   } catch (error) {
      return /locked down and refuses (.*?)\. Publisher's/.exec(
         (error as Error).message,
      )?.[1];
   }
}

const spies: { mockRestore(): void }[] = [];
afterEach(() => {
   for (const spy of spies.splice(0)) spy.mockRestore();
});

/** Counts the parser connections opened from now on. */
function parses(): { count(): number } {
   const connect = spyOn(DuckDBInstance.prototype, "connect");
   spies.push(connect);
   return { count: () => connect.mock.calls.length };
}

let unique = 0;
/** A SELECT no other test has asked about. */
const fresh = () => `SELECT 'admission ${unique++}'`;

describe("the statement gate's verdict, asked twice", () => {
   it.each<[string, string, string | undefined]>([
      ["empty text", "", REJECTED],
      ["blanks", "  ", REJECTED],
      ["only a comment", "-- only a comment", REJECTED],
      ["only a semicolon", ";", REJECTED],
      ["a SELECT", "SELECT 1", undefined],
      ["trailing semicolons", "SELECT 1;;", undefined],
      ["a trailing comment", "SELECT 1; -- c", undefined],
      ["two SELECTs", "SELECT 1; SELECT 2", "2 statements in one call"],
      [
         "a SELECT, then SET",
         "SELECT 1; SET threads=1",
         "2 statements in one call",
      ],
      [
         "COPY, then a SELECT",
         "COPY (SELECT 1) TO 'o.csv'; SELECT 1",
         "2 statements in one call",
      ],
      ["text that does not parse", "SELEC 1", REJECTED],
      ["a second statement that does not parse", "SELECT 1; SELEC", REJECTED],
      ["a NUL inside a string", "SELECT 'a\0b'", REJECTED],
      ["a NUL first", "\0SELECT 1", REJECTED],
      ["a NUL last", "SELECT 1\0", undefined],
      ["PRAGMA", "PRAGMA version", undefined],
      ["SET", "SET threads=1", undefined],
      ["ATTACH", "ATTACH ':memory:' AS o", undefined],
      ["COPY", "COPY (SELECT 1) TO 'o.csv'", undefined],
      ["PIVOT", "PIVOT t ON a USING sum(b)", undefined],
      ["introspection", "SELECT * FROM duckdb_settings()", "'duckdb_settings'"],
      ["a very long string", `SELECT '${"x ".repeat(100_000)}'`, undefined],
   ])("%s", async (_label, sql, expected) => {
      expect(await refusal(sql)).toBe(expected);
      expect(await refusal(sql)).toBe(expected);
   });
});

describe("what the statement gate remembers", () => {
   it("parses a SELECT once, then never again", async () => {
      const sql = fresh();
      const parser = parses();
      expect(await refusal(sql)).toBeUndefined();
      expect(parser.count()).toBe(1);
      expect(await refusal(sql)).toBeUndefined();
      expect(parser.count()).toBe(1);
   });

   it("parses a text that differs by one character", async () => {
      const sql = fresh();
      await refusal(sql);
      const parser = parses();
      expect(await refusal(`${sql} `)).toBeUndefined();
      expect(parser.count()).toBe(1);
   });

   it("tells apart two lone surrogates, which UTF-8 writes as the same bytes", async () => {
      const sql = fresh();
      await refusal(`${sql} -- ${String.fromCharCode(0xd800)}`);
      const parser = parses();
      await refusal(`${sql} -- ${String.fromCharCode(0xd801)}`);
      expect(parser.count()).toBeGreaterThan(0);
   });

   it("parses a refused text each time", async () => {
      const sql = `${fresh()}; SELECT 2`;
      const parser = parses();
      expect(await refusal(sql)).toBe("2 statements in one call");
      const once = parser.count();
      expect(await refusal(sql)).toBe("2 statements in one call");
      expect(parser.count()).toBe(2 * once);
   });

   it("does not admit for a caller what it let Publisher's own setup run", async () => {
      const script = `${fresh()}; SELECT 2`;
      await runAsOperatorSetup(() => assertStatementAllowed(locked, script));
      expect(await refusal(script)).toBe("2 statements in one call");

      const internal = "SELECT * FROM duckdb_secrets()";
      await runAsInternalStatement(internal, () =>
         assertStatementAllowed(locked, internal),
      );
      expect(await refusal(internal)).toBe("'duckdb_secrets'");
   });

   it("does not admit a text whose parse failed", async () => {
      const sql = fresh();
      const run = spyOn(DuckDBPreparedStatement.prototype, "run");
      spies.push(run);
      run.mockRejectedValueOnce(new Error("simulated failure"));
      await expect(assertStatementAllowed(locked, sql)).rejects.toThrow(
         "simulated failure",
      );
      const parser = parses();
      expect(await refusal(sql)).toBeUndefined();
      expect(parser.count()).toBe(1);
   });

   it("does not remember a text the parse gave no answer for", async () => {
      const sql = fresh();
      const run = spyOn(DuckDBPreparedStatement.prototype, "run");
      spies.push(run);
      const answer = { error: true, error_type: "simulated" };
      run.mockResolvedValueOnce({
         getRowObjectsJson: async () => [{ j: JSON.stringify(answer) }],
      } as never);
      await refusal(sql);
      expect(run).toHaveBeenCalledTimes(1);
      await refusal(sql);
      expect(run).toHaveBeenCalledTimes(2);
      await refusal(sql);
      expect(run).toHaveBeenCalledTimes(2);
   });

   it("remembers a statement of a kind DuckDB does not serialize", async () => {
      const sql = `PRAGMA version -- ${fresh()}`;
      expect(await refusal(sql)).toBeUndefined();
      const parser = parses();
      expect(await refusal(sql)).toBeUndefined();
      expect(parser.count()).toBe(0);
   });

   it("answers each of many concurrent texts for itself", async () => {
      const texts = Array.from({ length: 60 }, (_, i) =>
         i % 3 === 0 ? `${fresh()}; SELECT 2` : fresh(),
      );
      const answers = await Promise.all(texts.map(refusal));
      expect(answers).toEqual(
         texts.map((_, i) =>
            i % 3 === 0 ? "2 statements in one call" : undefined,
         ),
      );
   });

   it("forgets the text used longest ago, past 5,000", async () => {
      const oldest = fresh();
      const kept = fresh();
      await refusal(oldest);
      await refusal(kept);
      for (let i = 0; i < 4_998; i += 100) {
         await Promise.all(
            Array.from({ length: Math.min(100, 4_998 - i) }, () =>
               refusal(fresh()),
            ),
         );
      }
      await refusal(kept);
      await refusal(fresh());
      const parser = parses();
      await refusal(kept);
      expect(parser.count()).toBe(0);
      await refusal(oldest);
      expect(parser.count()).toBe(1);
   }, 60_000);
});
