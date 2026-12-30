// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every schema the compiles of one published version ask its connection for,
 * by the kind of compile (docs/inputs.md). A publish captures the schemas in
 * the version's contract; what a later compile asks for is pinned in
 * {@link ASKED_AFTER_CAPTURE}: compile_model alone, with which an author checks a
 * file or a package against the tables as they are now.
 *
 * `asked` is what a compiler asks the connection, `read` what then reaches
 * the driver: a schema cache may answer in between, for as long as it lasts.
 * The load worker's own cache, which would answer before either is counted,
 * is off here ({@link heldServer}).
 *
 * Not counted: what the load worker asks its own DuckDB, a package's data
 * files; a request on any connection but `warehouse`; and a schema read as
 * plain SQL (a DESCRIBE, a query of the catalog). A check of the inputs that
 * reads that way leaves the last test's list, though it still reads. Not run:
 * extracts, inputs whose type the model declares, and compile_model at append
 * scope on a file that did not compile, which still compiles its text again and
 * asks for what it reads.
 */

import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import type { VersionContract } from "../../src/service/inputs/contract";
import { withModel } from "../../src/service/package/load_package";
import type { ContractServer } from "../../src/test_helpers/contract_server";
import { answerTo } from "../../src/test_helpers/every_query";
import {
   type HeldServer,
   heldServer,
} from "../../src/test_helpers/held_server";
import {
   logSchemaRequests,
   type SchemaRequestLog,
} from "../../src/test_helpers/schema_requests";

setDefaultTimeout(200_000);

const SQL = "SELECT id, region FROM orders";

const MODEL = `##! experimental { persistence }
source: customers is warehouse.table('customers')
source: orders is warehouse.table('orders') extend {
   primary_key: id
   join_one: customers on customer_id = customers.id
   #(rollup) grain=["region"]
   measure: total is amount.sum()
   measure: n is count()
   #(materialize)
   view: by_day is { group_by: ordered_on; aggregate: n }
}
source: by_sql is warehouse.sql("${SQL}")
#(materialize)
source: kept is orders -> { group_by: region; aggregate: n }
#(materialize)
query: asked is orders -> { group_by: customer_id; aggregate: total }
`;

const FILES = {
   "m.malloy": MODEL,
   "book.malloy": `## artifact { layout="linear" }
import { orders } from "m.malloy"
run: orders -> { aggregate: n }
`,
};

/**
 * At least once. Compiles of several files run side by side on the load
 * worker, and those that ask for one schema at the same time share a request.
 */
const OFTEN = expect.any(Number) as unknown as number;

/** Every input of the model, each asked for `times` times. */
const every = (times: number) => ({
   "table customers": times,
   "table orders": times,
   [`sql ${SQL}`]: times,
});

/** Each kind of compile after the capture, and the inputs it asks the connection for, with how often. */
const ASKED_AFTER_CAPTURE: Record<string, Record<string, number>> = {
   "a load from the contract": {},
   "a query, live": {},
   "a query of a report": {},
   "compile_model, append": {},
   "compile_model, file": every(OFTEN),
   "compile_model, package": every(OFTEN),
   "a build": {},
   "a query a stored source answers": {},
   "a query a rollup answers": {},
   "a query a stored view answers": {},
   "a query a stored query answers": {},
};

/** The contract's inputs, as the requests that read them. */
const requestsFor = (contract: VersionContract): string[] =>
   contract.inputs
      .map((input) =>
         input.kind === "table"
            ? `table ${input.handle}`
            : `sql ${input.selectStr}`,
      )
      .sort();

describe("the schemas a version's compiles ask for", () => {
   let stand: HeldServer;
   let server: ContractServer;
   let log: SchemaRequestLog;
   let captured: string[];

   beforeAll(async () => {
      stand = await heldServer();
      ({ server } = stand);
      log = logSchemaRequests("warehouse");
      await log.during("a publish", () => server.publish(FILES));
      captured = requestsFor(await server.contract());
   });
   afterAll(async () => {
      log?.restore();
      await stand?.close();
   });

   const ask = async (path: string, query: string) => {
      const answer = await withModel(await server.loaded(), path, (model) =>
         answerTo(model!, query),
      );
      expect(answer).toHaveProperty("rows");
      return answer as { servedFrom: string | null };
   };

   /** Each kind, run once, in an order that has what it needs in place. */
   const KINDS: Record<string, () => Promise<unknown>> = {
      "a load from the contract": () => server.reload(),
      "a query, live": () =>
         ask("m.malloy", "run: customers -> { aggregate: n is count() }"),
      "a query of a report": () =>
         ask("book.malloy", "run: orders -> { aggregate: n }"),
      "compile_model, append": () =>
         server.compile("m.malloy", "run: orders -> { aggregate: n }"),
      "compile_model, file": () => server.compile("m.malloy", MODEL, "file"),
      "compile_model, package": () =>
         server.compile("m.malloy", undefined, "package"),
      "a build": async () =>
         expect(await server.build()).toMatchObject({ failures: [] }),
      "a query a stored source answers": async () =>
         expect(
            (await ask("m.malloy", "run: kept -> { select: * }")).servedFrom,
         ).toBe("database"),
      "a query a rollup answers": async () =>
         expect(
            (
               await ask(
                  "m.malloy",
                  "run: orders -> { group_by: region; aggregate: total }",
               )
            ).servedFrom,
         ).toBe("database"),
      "a query a stored view answers": async () =>
         expect(
            (await ask("m.malloy", "run: orders -> by_day")).servedFrom,
         ).toBe("database"),
      "a query a stored query answers": async () =>
         expect((await ask("m.malloy", "run: asked")).servedFrom).toBe(
            "database",
         ),
   };

   it("are in the contract, all that its publish asked for", () => {
      expect(captured).toHaveLength(3);
      expect(Object.keys(log.of("a publish").asked).sort()).toEqual(captured);
   });

   it("are asked for after the capture by the listed kinds alone", async () => {
      const asked: Record<string, Record<string, number>> = {};
      for (const [kind, run] of Object.entries(KINDS)) {
         await log.during(kind, run);
         asked[kind] = Object.fromEntries(
            Object.entries(log.of(kind).asked).filter(([request]) =>
               captured.includes(request),
            ),
         );
      }
      expect(asked).toEqual(ASKED_AFTER_CAPTURE);
   });

   it("are, beyond the contract's, only those of the tables a build made", () => {
      for (const kind of Object.keys(KINDS)) {
         const other = Object.keys(log.of(kind).asked).filter(
            (request) => !captured.includes(request),
         );
         expect({ kind, other: other.length }).toEqual({
            kind,
            other: kind === "a build" ? 4 : 0,
         });
      }
      expect(log.stray()).toEqual({ asked: {}, read: {} });
   });

   it("reach the database for no kind, while the connection keeps what the capture read", () => {
      const reading = Object.keys(KINDS).filter((kind) =>
         Object.keys(log.of(kind).read).some((r) => captured.includes(r)),
      );
      expect(reading).toEqual([]);
   });
});
