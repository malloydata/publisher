// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A query that reads an extract and also a stored table (docs/materialization.md,
 * "A query over several stored tables"): with the table lost or expired, the
 * extract is still read from its own copy and the rest of the query live. The
 * Postgres half is opt-in: set PUBLISHER_TEST_POSTGRES_URL.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   extractUnavailable,
   SourceRefusedError,
   StoredTableUnavailableError,
} from "../../errors";
import {
   type Database,
   makeVersion,
   type ServedVersion,
   servedVersion,
} from "../../test_helpers/saved_version";
import { unrecordedAudit } from "../governance/access_record";
import { LOST_DETAIL } from "../materialization/domain/leg_decline";

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

/** `copied` stands for the table of an extract: it holds other rows than `raw`. */
const model = (raw: string, copied: string) => `##! experimental.givens
given: who :: string
source: raw is ${raw}
source: copy is ${copied} extend { primary_key: id; measure: n is count() }
#(materialize) freshness.window=1h
source: plain is raw extend { primary_key: id; measure: n is count() }
#(materialize) freshness.window=1h freshness.fallback=refuse
source: strict is raw extend { where: id < 100; primary_key: id; measure: n is count() }
source: beside is raw extend { join_one: plain with id, copy with id }
source: refusing is raw extend { join_one: plain with id, copy with id, strict with id }

#(access_filter) category = $who
source: filtered is beside extend {}
source: viewed is copy extend {
   join_one: strict with id
   #(materialize) freshness.window=1h freshness.fallback=refuse
   view: mine is { where: category = $who; aggregate: n, s is strict.n }
}
source: by_given is raw extend {
   join_one: plain on id = plain.id and plain.category = $who
   join_one: copy on id = copy.id and copy.category = $who
}
#(access_filter) category = $who
source: on_copy is copy extend { join_one: plain with id }
#(access_filter) category = $who
source: on_plain is plain extend { join_one: copy with id }
#(authorize) $who = 'a'
source: gated is beside extend {}
`;

/** Named as the address of an extract is. */
const COPIED = "copied__x0123456789abcdef";

const STATES = ["good", "absent", "expired", "lost"] as const;
type State = (typeof STATES)[number];

function extractsBeside(
   open: (root: string) => Promise<{
      database: Database;
      close(): Promise<void>;
   }>,
): void {
   let root: string;
   let database: Database;
   let close: () => Promise<void>;
   let made: Awaited<ReturnType<typeof makeVersion>>;
   let builds = 0;

   beforeAll(async () => {
      root = fs.mkdtempSync(path.join(os.tmpdir(), "extract-beside-"));
      ({ database, close } = await open(root));
      await database.runSQL(
         "CREATE TABLE raw AS SELECT * FROM (VALUES (1, 'a', 1), (2, 'a', 2), (3, 'b', 4)) t(id, category, amount)",
      );
      await database.runSQL(
         `CREATE TABLE ${COPIED} AS SELECT * FROM raw WHERE id > 1`,
      );
      const table = (name: string) =>
         `${database.name}.table("${database.dialectName === "postgres" ? "public." : ""}${name}")`;
      made = await makeVersion(
         {
            folder: path.join(root, "one"),
            directory: path.join(root, "saves"),
         },
         { "base.malloy": model(table("raw"), table(COPIED)) },
         database,
      );
   }, 60_000);

   afterAll(async () => {
      await close?.();
      fs.rmSync(root, { recursive: true, force: true });
   });

   /** A bind of the version, each table with its rows and in its state. */
   async function serve(
      states: Record<string, State>,
      rows: Record<string, string>,
   ): Promise<ServedVersion> {
      const bound = Object.entries(states).filter(([, s]) => s !== "absent");
      const served = await servedVersion(
         made,
         Object.fromEntries(
            bound.map(([name]) => [name, `SELECT * FROM raw ${rows[name]}`]),
         ),
         {
            build: `build_${++builds}`,
            extracts: [COPIED],
            entries: Object.fromEntries(
               bound.map(([name, state]) => [
                  name,
                  {
                     dataAsOf:
                        state === "expired"
                           ? "2020-01-01T00:00:00.000Z"
                           : new Date().toISOString(),
                  },
               ]),
            ),
         },
      );
      for (const [name, s] of bound) if (s === "lost") served.lose(name);
      return served;
   }

   async function ask(served: ServedVersion, query: string, who = "a") {
      const model = await served.model("base.malloy");
      try {
         const { compactResult, servedFrom, path } = await model.runQuery(
            unrecordedAudit(),
            { query, givens: { who } },
         );
         const rows = JSON.stringify(compactResult, (_key, v) =>
            typeof v === "bigint" ? Number(v) : v,
         );
         return { answer: `${servedFrom ?? "live"} ${rows}`, path };
      } catch (error) {
         const { name, message } = error as Error;
         if (error instanceof StoredTableUnavailableError) {
            return { answer: `503 ${/source (\S+)/.exec(message)?.[1]}` };
         }
         if (error instanceof SourceRefusedError) {
            const { sourceName, finding } = error;
            return { answer: `409 ${sourceName} ${finding.code}` };
         }
         return { answer: `${name} ${message}` };
      }
   }

   /** The table of `plain` holds one row, the extract's copy two, and `raw` three. */
   const ROWS = { plain: "WHERE id = 1", strict: "WHERE id < 3" };
   const BESIDE = "run: beside -> { aggregate: p is plain.n, c is copy.n }";

   it("is read from its copy, and the rest live, where the table is lost or expired", async () => {
      const got: Record<string, string> = {};
      for (const plain of STATES) {
         const served = await serve({ plain, strict: "good" }, ROWS);
         got[plain] = (await ask(served, BESIDE)).answer;
      }
      expect(got).toEqual({
         good: 'database [{"p":1,"c":2}]',
         absent: 'live [{"p":3,"c":2}]',
         expired: 'live [{"p":3,"c":2}]',
         lost: 'live [{"p":3,"c":2}]',
      });
   }, 120_000);

   it("is no table of the warehouse to a view that must not be computed there", async () => {
      const served = await serve({ plain: "good", strict: "good" }, ROWS);
      expect((await ask(served, "run: viewed -> mine")).answer).toBe(
         'database [{"n":1,"s":1}]',
      );
      // The same with its table gone is held.
      const without = await serve({ plain: "good", strict: "absent" }, ROWS);
      expect((await ask(without, "run: viewed -> mine")).answer).toStartWith(
         "409 ",
      );
   }, 120_000);

   it("does not let a source answer live that refuses to", async () => {
      const query =
         "run: refusing -> { aggregate: p is plain.n, c is copy.n, s is strict.n }";
      const got: Record<string, string> = {};
      for (const [plain, strict] of [
         ["good", "good"],
         ["expired", "good"],
         ["lost", "good"],
         ["good", "expired"],
         ["good", "lost"],
         ["lost", "absent"],
      ] as const) {
         const served = await serve({ plain, strict }, ROWS);
         got[`${plain} ${strict}`] = (await ask(served, query)).answer;
      }
      expect(got).toEqual({
         "good good": 'database [{"p":1,"c":2,"s":2}]',
         "expired good": "503 plain",
         "lost good": "503 plain",
         "good expired": "409 strict load-table-expired",
         "good lost": "503 strict",
         "lost absent": "409 strict load-table-unbuilt",
      });
   }, 120_000);

   it("is refused where its own copy cannot be read, whatever the table is", async () => {
      const refusal = extractUnavailable(
         "EXTRACT_AWAITING_BUILD",
         "db.copied",
         { modelPath: "base.malloy", sourceName: "copy" },
         { code: "load-table-unbuilt" } as never,
      );
      // What the binding of an extract does with a statement over its target.
      const run = database.runSQL.bind(database);
      const bound = spyOn(database, "runSQL").mockImplementation(((
         sql: string,
         options: object,
      ) =>
         sql.includes(COPIED)
            ? Promise.reject(refusal)
            : run(sql, options)) as never);
      try {
         for (const plain of STATES) {
            const served = await serve({ plain, strict: "good" }, ROWS);
            expect([plain, (await ask(served, BESIDE)).answer]).toEqual([
               plain,
               `409 ${refusal.sourceName} load-table-unbuilt`,
            ]);
         }
      } finally {
         bound.mockRestore();
      }
   }, 120_000);

   it("names the table that the live part was not read from", async () => {
      for (const [plain, detail] of [
         ["expired", undefined],
         ["lost", LOST_DETAIL],
      ] as const) {
         const served = await serve({ plain, strict: "good" }, ROWS);
         const { path } = await ask(served, BESIDE);
         expect(path?.considered).toContainEqual(
            expect.objectContaining({
               sourceName: "plain",
               outcome: "skipped",
               reason: "STALE",
               ...(detail && { detail }),
            }),
         );
      }
   }, 60_000);

   it("holds an access filter, a gate and a given on either side as when both answer from storage", async () => {
      // The table holds what its source does, so only where it is read differs.
      const rows = { plain: "", strict: "" };
      const both = "{ aggregate: p is plain.n, c is copy.n }";
      const QUERIES = {
         filtered: `run: filtered -> ${both}`,
         by_given: `run: by_given -> ${both}`,
         gated: `run: gated -> ${both}`,
         on_copy:
            "run: on_copy -> { group_by: id; aggregate: p is plain.n; order_by: id }",
         on_plain:
            "run: on_plain -> { group_by: id; aggregate: c is copy.n; order_by: id }",
      };
      const answers = async (plain: State) => {
         const served = await serve({ plain, strict: "good" }, rows);
         const out: Record<string, string> = {};
         const from = new Set<string>();
         for (const [name, query] of Object.entries(QUERIES)) {
            for (const who of ["a", "b", "nobody"]) {
               const { answer } = await ask(served, query, who);
               const space = answer.indexOf(" ");
               const denied = answer.startsWith("AccessDeniedError");
               if (!denied) from.add(answer.slice(0, space));
               out[`${name} ${who}`] = denied
                  ? "denied"
                  : answer.slice(space + 1);
            }
         }
         return { from: [...from], out };
      };
      const stored = await answers("good");
      expect(stored).toEqual({
         from: ["database"],
         out: {
            "filtered a": '[{"p":2,"c":1}]',
            "filtered b": '[{"p":1,"c":1}]',
            "filtered nobody": '[{"p":0,"c":0}]',
            "by_given a": '[{"p":2,"c":1}]',
            "by_given b": '[{"p":1,"c":1}]',
            "by_given nobody": '[{"p":0,"c":0}]',
            "gated a": '[{"p":3,"c":2}]',
            "gated b": "denied",
            "gated nobody": "denied",
            "on_copy a": '[{"id":2,"p":1}]',
            "on_copy b": '[{"id":3,"p":1}]',
            "on_copy nobody": "[]",
            "on_plain a": '[{"id":1,"c":0},{"id":2,"c":1}]',
            "on_plain b": '[{"id":3,"c":1}]',
            "on_plain nobody": "[]",
         },
      });
      for (const state of ["expired", "lost"] as const) {
         expect(await answers(state)).toEqual({ ...stored, from: ["live"] });
      }
   }, 180_000);
}

describe("an extract beside a stored table on DuckDB", () => {
   extractsBeside(async (root) => {
      const database = new DuckDBConnection(
         "duckdb",
         path.join(root, "data.duckdb"),
      );
      return { database, close: () => database.close() };
   });
});

describe.skipIf(!POSTGRES_URL)(
   "an extract beside a stored table on Postgres",
   () => {
      extractsBeside(async () => {
         const name = `extract_beside_${process.pid}_${Date.now()}`;
         const admin = new PostgresConnection({
            name: "admin",
            connectionString: POSTGRES_URL!,
         });
         await admin.runSQL(`CREATE DATABASE ${name}`);
         const own = new URL(POSTGRES_URL!);
         own.pathname = `/${name}`;
         const database = new PostgresConnection({
            name: "pg",
            connectionString: own.toString(),
         });
         return {
            database,
            close: async () => {
               await database.close();
               await admin.runSQL(
                  `DROP DATABASE IF EXISTS ${name} WITH (FORCE)`,
               );
               await admin.close();
            },
         };
      });
   },
);
