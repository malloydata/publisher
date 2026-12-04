// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The DuckDB lexer (duckdb_lockdown.ts) and the statements read from it,
 * checked against DuckDB itself: whitespace and identifier characters, and
 * every ATTACH, SET and USE a DuckDB connection's setupSQL runs is one an
 * extract's connection identity reads.
 */

import { DuckDBInstance, type DuckDBConnection } from "@duckdb/node-api";
import { DuckDBConnection as MalloyDuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { attachesCatalog } from "./duckdb_hard_close";
import { tokenizeDuckDBSQL } from "./duckdb_lockdown";
import { setupSqlDatasets } from "./extracts/extract_connection_identity";

let instance: DuckDBInstance;
let connection: DuckDBConnection;

beforeAll(async () => {
   instance = await DuckDBInstance.create(":memory:");
   connection = await instance.connect();
});

afterAll(() => {
   connection.closeSync();
   instance.closeSync();
});

async function runs(sql: string): Promise<boolean> {
   try {
      await connection.run(sql);
      return true;
   } catch {
      return false;
   }
}

/** Every space DuckDB reads, the characters JavaScript's `\s` adds, and a sample of the rest. */
function candidates(): string[] {
   const codes = new Set<number>();
   for (let cp = 1; cp < 0x100; cp++) codes.add(cp);
   for (let cp = 0x2000; cp < 0x2070; cp++) codes.add(cp);
   for (const cp of [0x1680, 0x180e, 0x3000, 0x3001, 0xfeff, 0xfffd]) {
      codes.add(cp);
   }
   for (let cp = 0x100; cp < 0xd800; cp += 251) codes.add(cp);
   return [...codes].map((cp) => String.fromCharCode(cp));
}

describe("the lexer reads characters as DuckDB does", () => {
   it("whitespace: exactly the characters DuckDB skips between words", async () => {
      const differ: string[] = [];
      for (const c of candidates()) {
         // An ASCII operator also lets `SELECT<c>1` run; only space is asked here.
         if (/[!-~]/.test(c)) continue;
         const tokens = tokenizeDuckDBSQL(`SELECT${c}1`);
         const lexerSpace = tokens.length === 2 && tokens[0].value === "select";
         // A vertical tab is skipped at a statement's start and refused
         // elsewhere; the lexer reads it as whitespace everywhere.
         const duckdbSpace =
            c === "\v" ? await runs(`\vSELECT 1`) : await runs(`SELECT${c}1`);
         if (lexerSpace !== duckdbSpace) {
            differ.push(c.charCodeAt(0).toString(16));
         }
      }
      expect(differ).toEqual([]);
   });

   it("identifiers: a non-ASCII character continues one unless DuckDB reads it as space", async () => {
      const differ: string[] = [];
      for (const c of candidates()) {
         if (c < "\u0080") continue;
         const tokens = tokenizeDuckDBSQL(`x${c}y`);
         const lexerIdent = tokens.length === 1 && tokens[0].kind === "word";
         let duckdbIdent = false;
         try {
            const reader = await connection.runAndReadAll(`SELECT 1 AS x${c}y`);
            duckdbIdent = reader.columnNames()[0] === `x${c}y`;
         } catch {
            duckdbIdent = false;
         }
         if (lexerIdent !== duckdbIdent) {
            differ.push(c.charCodeAt(0).toString(16));
         }
      }
      expect(differ).toEqual([]);
   });
});

/** Characters the two classifications disagree on, and DuckDB's own spaces. */
const AWKWARD = [" ", " ", "​", " ", " ", "⁠", "　", "﻿", " ", " ", " ", "\v"];

/** `payload` placed where a lexer that misreads a construct would not see it. */
function hidden(payload: string): string[] {
   const out = [
      `SELECT $1$;\n${payload};\nSELECT $1$`,
      `SELECT $1$ AS x; ${payload}`,
      `SELECT 1 -- c\r; ${payload}`,
      `-- c\r${payload}`,
      `/* a /* b */ ${payload}; */ SELECT 1`,
      `/* a /* b */ c */ ${payload}`,
      `SELECT E'x\\';${payload};'`,
      `SELECT E'x\\''; ${payload}`,
      `SELECT $t$x$t$; ${payload}`,
      `SELECT $t$;\n${payload};\n$t$`,
      `/* c;\n${payload};\n*/`,
      `SELECT 'a;\n${payload};\n'`,
      `-- c;\n${payload}`,
   ];
   for (const c of AWKWARD) {
      out.push(
         `SELECT 1 AS ${c}$a$;\n${payload};\nSELECT 1 AS ${c}$a$`,
         `SELECT 1 AS ${c}$a$; ${payload}; SELECT 1 AS ${c}$a$`,
         `SELECT varchar${c}$a$${c}$a$;\n${payload};\nSELECT varchar${c}$a$${c}$a$`,
         `SELECT 1;${c}${payload}`,
         payload.replace(/ /g, c),
      );
   }
   return out;
}

/**
 * What `setupSQL` did on a fresh DuckDB, run as Malloy runs it: split at each
 * `;` ending a line, each part run on its own, stopping at the first failure.
 */
async function executed(setupSQL: string): Promise<{
   attached: string[];
   used: boolean;
   searchPath: boolean;
}> {
   const db = await DuckDBInstance.create(":memory:");
   const c = await db.connect();
   try {
      for (const part of setupSQL
         .split(";\n")
         .map((p) => p.trim())
         .filter((p) => p !== "")) {
         try {
            await c.run(part);
         } catch {
            break;
         }
      }
      const rows = async (sql: string) =>
         (await c.runAndReadAll(sql)).getRows().map((r) => String(r[0]));
      return {
         attached: (await rows("SELECT database_name FROM duckdb_databases()"))
            .filter((name) => !["memory", "system", "temp"].includes(name))
            .map((name) => name.toLowerCase()),
         used: (await rows("SELECT current_database()"))[0] !== "memory",
         searchPath:
            (await rows("SELECT current_setting('file_search_path')"))[0] !==
            "",
      };
   } finally {
      c.closeSync();
      db.closeSync();
   }
}

describe("an extract's identity reads every statement DuckDB's setup runs", () => {
   it("Malloy splits setupSQL at each ; ending a line, even inside a string", async () => {
      const split = async (setupSQL: string) => {
         const malloy = new MalloyDuckDBConnection({
            name: "split",
            databasePath: ":memory:",
            setupSQL,
         });
         try {
            await malloy.runSQL("SELECT 1");
            return true;
         } catch {
            return false;
         } finally {
            await malloy.close();
         }
      };
      expect(await split("SELECT 'a;b'")).toBe(true);
      expect(await split("SELECT 'a;\nb'")).toBe(false);
   });

   const cases = [
      ...hidden("ATTACH ':memory:' AS evil"),
      ...hidden("SET file_search_path='/x'"),
      ...hidden("USE evil").map((sql) => `ATTACH ':memory:' AS evil;\n${sql}`),
   ];

   it(`reads, or refuses, all ${cases.length} hidden statements`, async () => {
      const missed: string[] = [];
      let ran = 0;
      for (const setupSQL of cases) {
         const did = await executed(setupSQL);
         if (did.attached.length > 0 || did.used || did.searchPath) ran++;
         const read = setupSqlDatasets(setupSQL);
         if (read.unread.length > 0) continue;
         const covered =
            did.attached.every((alias) =>
               read.datasets.some((d) => d.endsWith(` as ${alias}`)),
            ) &&
            (!did.used || read.datasets.some((d) => d.startsWith("use "))) &&
            !did.searchPath;
         if (!covered) missed.push(JSON.stringify(setupSQL));
      }
      expect(missed).toEqual([]);
      // Not vacuous: DuckDB ran the hidden statement in most cases.
      expect(ran).toBeGreaterThan(cases.length / 2);
   });

   it("reads an ATTACH wherever DuckDB runs one, for the hard-close check too", async () => {
      const missed: string[] = [];
      // One text, run whole: no `;` ends a line.
      for (const sql of hidden("ATTACH ':memory:' AS evil")) {
         const text = sql.replace(/;\n/g, "; ");
         const did = await executed(text);
         if (did.attached.length > 0 && !attachesCatalog(text)) {
            missed.push(JSON.stringify(text));
         }
      }
      expect(missed).toEqual([]);
   });
});
