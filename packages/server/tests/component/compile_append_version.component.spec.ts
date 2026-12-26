// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * compile_model at append scope on a published version. The text extends the
 * version's own model, on connections that answer no schema, so what a caller
 * may write and reach is held here apart from the specs of a package edited in
 * place, which compiles its files again.
 */

import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import {
   AccessDeniedError,
   CompileRefusedError,
   NotQueryableError,
} from "../../src/errors";
import {
   type ContractServer,
   contractServer,
} from "../../src/test_helpers/contract_server";
import {
   logSchemaRequests,
   type SchemaRequestLog,
} from "../../src/test_helpers/schema_requests";

setDefaultTimeout(200_000);

const FILES = {
   "index.malloy": `import "m.malloy"
export { orders, locked, kept }
`,
   "m.malloy": `##! experimental { persistence givens }
#(secure)
given: ROLE :: string
source: hidden is warehouse.table('customers')
source: orders is warehouse.table('orders') extend { measure: n is count() }
#(authorize) 'analyst' = $ROLE
source: locked is warehouse.table('orders') extend { measure: n is count() }
#(materialize)
source: kept is orders -> { group_by: region; aggregate: n }
`,
   "book.malloynb": `>>>malloy
import { orders } from "m.malloy"
`,
};

describe("compile_model at append scope on a published version", () => {
   let server: ContractServer;
   let log: SchemaRequestLog;

   beforeAll(async () => {
      server = await contractServer();
      await server.publish(FILES);
      expect(await server.build()).toMatchObject({ failures: [] });
      await server.loaded();
      log = logSchemaRequests("warehouse");
   });
   afterAll(async () => {
      log?.restore();
      await server?.close();
   });

   /** The answer, or what was thrown. The database is asked for no schema either way. */
   const append = async (
      text: string,
      { model = "index.malloy", role }: { model?: string; role?: string } = {},
   ) => {
      const answer = await log.during(text, () =>
         server
            .compile(model, text, "append", role ? { ROLE: role } : undefined)
            .catch((error: unknown) => error as Error),
      );
      expect(log.of(text).asked).toEqual({});
      return answer as {
         sql?: string;
         problems?: { message: string; severity: string; at?: unknown }[];
         document?: { manifest: { tiles: unknown[] } };
         message?: string;
      };
   };

   it("answers a query with its SQL, and an error where the text has it", async () => {
      const good = await append("run: orders -> { aggregate: n }");
      expect(good.problems).toEqual([]);
      expect(good.sql).toContain("COUNT");

      const bad = await append("run: orders -> { aggregate: gone }");
      expect(bad.problems).toHaveLength(1);
      expect(bad.problems![0]).toMatchObject({
         message: "'gone' is not defined",
         severity: "error",
         model: "index.malloy",
         // After the saved file's lines, as if the text stood at its end.
         at: {
            range: {
               start: { line: FILES["index.malloy"].split("\n").length },
            },
         },
      });
   });

   it.each([
      "source: x is warehouse.table('customers')",
      'source: x is warehouse.sql("SELECT 1 AS a")',
      'import "m.malloy"',
   ])("refuses text that brings its own data: %s", async (text) => {
      expect(await append(text)).toBeInstanceOf(CompileRefusedError);
   });

   it("knows no source that the version does not publish", async () => {
      const { problems, sql, message } = await append(
         "run: hidden -> { select: name }",
      );
      expect(message ?? problems?.[0]?.message).toContain("hidden");
      expect(sql).toBeUndefined();
      const none = await append("run: nowhere -> { select: name }");
      const said = ({ message, problems }: typeof none) =>
         message ?? problems?.map((problem) => problem.message);
      expect(said({ problems, message })).toEqual(
         JSON.parse(JSON.stringify(said(none)).replaceAll("nowhere", "hidden")),
      );
   });

   it("holds a source's access rule, also through a source of the text", async () => {
      for (const text of [
         "run: locked -> { aggregate: n }",
         "source: mine is locked extend {}\nrun: mine -> { aggregate: n }",
      ]) {
         expect(await append(text)).toBeInstanceOf(AccessDeniedError);
         const allowed = await append(text, { role: "analyst" });
         expect(allowed.problems).toEqual([]);
         expect(allowed.sql).toContain("COUNT");
      }
   });

   it("extends what a notebook's cells import", async () => {
      const book = { model: "book.malloynb" };
      const { problems, sql } = await append(
         "run: orders -> { aggregate: n }",
         book,
      );
      expect(problems).toEqual([]);
      expect(sql).toContain("COUNT");
   });

   it("reads a document, and holds the access rule of each tile", async () => {
      const document = (source: string) =>
         `## artifact { layout="linear" tiles=["${source} -> { aggregate: n }"] }`;
      const tiles = async (source: string, role?: string) =>
         (await append(document(source), { role })).document?.manifest.tiles;
      expect(await tiles("orders")).toMatchObject([{ givenNames: [] }]);
      expect(await tiles("locked")).toMatchObject([{ restricted: true }]);
      expect(await tiles("locked", "analyst")).toMatchObject([
         { givenNames: ["ROLE"] },
      ]);
      expect(await append(document("hidden"))).toBeInstanceOf(
         NotQueryableError,
      );
   });

   it("gives the SQL that reads a stored table", async () => {
      const { problems, sql } = await append("run: kept -> { select: * }");
      expect(problems).toEqual([]);
      expect(sql).not.toContain("COUNT");
   });
});
