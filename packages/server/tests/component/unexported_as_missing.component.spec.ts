// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A query or a compile whose text names a source the model declares but does
// not export answers exactly as the same text naming a name the model does not
// declare at all: the same status, reason, message and diagnostics, with only
// the name itself differing. Each case below sends both and compares what the
// REST route, the MCP tools and /compile would send, byte for byte.

import { unrecordedAudit } from "../../src/service/governance/access_record";
import { type GivenValue } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { internalErrorToHttpError } from "../../src/errors";
import { classifyToolError } from "../../src/mcp/handler_utils";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import { setSurfaceViewsOffForSpec } from "../../src/service/governance/surface_view";
import { heldModel } from "../../src/test_helpers/spec_environment";

const MODEL = `##! experimental.givens
given: GROUPS :: string[]

source: open_src is duckdb.sql("SELECT 1 AS id, 'a' AS name")
source: open_src2 is duckdb.sql("SELECT 1 AS id, 'b' AS name")

#(authorize) 'admins' in $GROUPS
source: locked is duckdb.sql("SELECT 1 AS id, 'x' AS secret_col")

#(authorize) 'admins' in $GROUPS
source: hidden_locked is duckdb.sql("SELECT 1 AS id, 'y' AS hsecret")

source: hidden_open is duckdb.sql("SELECT 1 AS id, 'z' AS hopen")

query: hidden_q is hidden_open -> { group_by: hopen }

// Exported objects built on unexported ones, one per shape that can carry a
// reference to them.
query: q_over_hidden is hidden_open -> { group_by: hopen }
query: q_over_hidden_q is hidden_q -> { group_by: hopen }
source: qs_over_hidden is hidden_open -> { group_by: hopen }
source: joins_hidden is open_src extend {
  join_one: h is hidden_open on id = h.id
}
source: sql_over_hidden is duckdb.sql("""select * from %{ hidden_open }""")
source: extends_hidden is hidden_open extend { dimension: h2 is hopen }
query: q_over_locked is hidden_locked -> { group_by: hsecret }

// An unexported source with a required legacy filter.
#(filter) name=tenant dimension=fid type=equal implicit required
source: hidden_filtered is duckdb.sql("SELECT 1 AS id, 'a' AS fid")

export {
  open_src, open_src2, locked, q_over_hidden, q_over_hidden_q,
  qs_over_hidden, joins_hidden, sql_over_hidden, extends_hidden, q_over_locked
}
`;

const DENY: Record<string, GivenValue> = { GROUPS: ["nobody"] };
const ADMIT: Record<string, GivenValue> = { GROUPS: ["admins"] };

/** Each unexported name, and a name nothing declares of the same length. */
const UNEXPORTED: [string, string][] = [
   // Each missing name sorts where its unexported one does, so a `select: *`,
   // which orders columns by name, orders them alike.
   ["hidden_locked", "h_nosuch_srcx"],
   ["hidden_open", "h_nosuch_sr"],
   ["hidden_q", "h_nosuch"],
];

/** Caller text, with NAME where the name goes. */
const QUERIES: [string, string][] = [
   [
      "a join",
      "run: open_src extend { join_one: l is NAME on id = l.id } -> { group_by: name }",
   ],
   [
      "a join naming a column of the joined source",
      "run: open_src extend { join_one: l is NAME on id = l.id } -> { group_by: l.nonexistent_col }",
   ],
   [
      "a backtick join",
      "run: open_src extend { join_one: l is `NAME` on id = l.id } -> { group_by: name }",
   ],
   [
      "an inline extend join",
      "run: open_src extend { join_many: l is NAME extend { dimension: k is 1 } on id = l.id } -> { group_by: name }",
   ],
   [
      "a join inside the query's own stage",
      "run: open_src -> { join_one: l is NAME on id = l.id; group_by: name }",
   ],
   [
      "a source declared over it and run",
      "source: mine is NAME extend { dimension: z is id }\nrun: mine -> { group_by: z }",
   ],
   [
      "a source declared over it and not run",
      "source: mine is NAME extend {}\nrun: open_src -> { group_by: name }",
   ],
   [
      "a declared source that joins it",
      "source: a is open_src extend { join_one: l is NAME on id = l.id }\nrun: a -> { group_by: name }",
   ],
   [
      "a query declared over it",
      "query: qq is NAME -> { select: * }\nrun: open_src -> { group_by: name }",
   ],
   ["a field", "run: open_src -> { group_by: NAME }"],
   [
      "a path head",
      "run: open_src -> { group_by: name; where: NAME.secret_col = 'x' }",
   ],
   ["the run target", "run: NAME -> { select: * }"],
   // The caller's own declarations of the name.
   [
      "a join alias",
      "run: open_src extend { join_one: NAME is open_src2 on id = NAME.id } -> { group_by: NAME.name }",
   ],
   ["an output alias", "run: open_src -> { group_by: NAME is name }"],
   [
      "a dimension",
      "run: open_src extend { dimension: NAME is name } -> { group_by: NAME }",
   ],
   [
      "a declared query",
      "query: NAME is open_src -> { group_by: name }\nrun: NAME",
   ],
   [
      "a declared source",
      "source: NAME is open_src extend {}\nrun: NAME -> { group_by: name }",
   ],
   [
      "a declared source, joined",
      "source: NAME is open_src extend {}\nrun: open_src extend { join_one: j is NAME on j.id = id } -> { group_by: j.id }",
   ],
   [
      "`select: *` over a dimension of the name, its column order",
      "run: open_src extend { dimension: NAME is name } -> { select: * }",
   ],
];

let rootDir: string;
let env: Environment;

beforeAll(async () => {
   rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "unexported-as-missing-"));
   const envPath = path.join(rootDir, "env");
   await fs.mkdir(envPath, { recursive: true });
   env = await Environment.create("e", envPath, []);
   await env.installPackage("p", async (staging) => {
      await fs.mkdir(staging, { recursive: true });
      await fs.writeFile(
         path.join(staging, "publisher.json"),
         JSON.stringify({ name: "p", version: "1.0.0", description: "x" }),
      );
      await fs.writeFile(path.join(staging, "index.malloy"), MODEL);
   });
});

afterAll(async () => {
   await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
});

/** What the query route and execute_query answer: the HTTP status and body, the MCP tool error, or the rows. */
async function queryAnswer(
   text: string,
   givens: Record<string, GivenValue>,
): Promise<string> {
   return requestAnswer({ query: text, givens });
}

/** {@link queryAnswer} for any request: a named query's, too. */
async function requestAnswer(request: {
   query?: string;
   queryName?: string;
   givens: Record<string, GivenValue>;
}): Promise<string> {
   const model = (await heldModel(
      await env.getPackage(parsePackageName("p")),
      "index.malloy",
   ))!;
   try {
      const { compactResult, serializedResult, path } = await model.runQuery(
         unrecordedAudit(),
         request,
         QueryPrivileges.of({}),
      );
      // The response body, schema and SQL included.
      // A field's reference id is minted per compile.
      return `rows ${JSON.stringify({ compactResult, serializedResult, path })}`.replace(
         /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/g,
         "ID",
      );
   } catch (error) {
      const { status, json } = internalErrorToHttpError(error as Error, {
         log: false,
      });
      return JSON.stringify({
         class: (error as Error).constructor.name,
         status,
         json,
         mcp: classifyToolError("executeQuery", "e/p/index.malloy", error),
      });
   }
}

/** What /compile and compile_model answer: the result, or the error's status and body. */
async function compileAnswer(
   text: string,
   givens: Record<string, GivenValue>,
): Promise<string> {
   try {
      const result = await env.compileSource(
         "p",
         "index.malloy",
         text,
         true,
         givens,
         "append",
      );
      // A document's cells compile under a per-request URL.
      return JSON.stringify(result).replace(
         /internal:\/\/extendModel\/[0-9a-f-]+/g,
         "internal://extendModel/ID",
      );
   } catch (error) {
      const { status, json } = internalErrorToHttpError(error as Error, {
         log: false,
      });
      return JSON.stringify({ status, json });
   }
}

async function expectSameAnswer(
   answer: (
      text: string,
      givens: Record<string, GivenValue>,
   ) => Promise<string>,
   template: string,
   [unexported, missing]: [string, string],
   givens: Record<string, GivenValue>,
): Promise<string> {
   const asUnexported = await answer(
      template.split("NAME").join(unexported),
      givens,
   );
   const asMissing = await answer(template.split("NAME").join(missing), givens);
   expect(asUnexported).toBe(asMissing.split(missing).join(unexported));
   return asUnexported;
}

describe("a query naming an unexported source answers as one naming a missing name", () => {
   for (const [label, template] of QUERIES) {
      for (const names of UNEXPORTED) {
         for (const [who, givens] of [
            ["a caller the gates refuse", DENY],
            ["a caller the gates admit", ADMIT],
         ] as const) {
            it(`${label}, ${names[0]}, ${who}`, async () => {
               await expectSameAnswer(queryAnswer, template, names, givens);
            });
         }
      }
   }

   it("is the compiler's 400 for a join, naming no column of the source", async () => {
      const answer = await expectSameAnswer(
         queryAnswer,
         QUERIES[1][1],
         UNEXPORTED[0],
         DENY,
      );
      expect(JSON.parse(answer).status).toBe(400);
      expect(answer).toContain("Reference to undefined object 'hidden_locked'");
      expect(answer).not.toContain("nonexistent_col");
   });

   it("runs a caller's own declaration of the name, its columns named as written", async () => {
      const answer = await expectSameAnswer(
         queryAnswer,
         "run: open_src -> { group_by: NAME is name }",
         UNEXPORTED[0],
         DENY,
      );
      expect(answer).toStartWith(
         'rows {"compactResult":[{"hidden_locked":"a"}]',
      );
   });

   it("still runs a query over a published source", async () => {
      expect(
         await queryAnswer(
            "source: mine is open_src extend {}\nrun: mine -> { group_by: name }",
            DENY,
         ),
      ).toStartWith('rows {"compactResult":[{"name":"a"}]');
   });
});

describe("a compile naming an unexported gated source answers as one naming a missing name", () => {
   // /compile reads an unexported source's schema by design; it refuses only
   // where a gate refuses, so that is where the missing name's answer is due.
   // A caller the gate admits compiles a read of the source, as by design;
   // a declaration of its name is the caller's own, so it compiles as a
   // missing name's would for every caller.
   const declarations = new Set(QUERIES.slice(-7).map(([label]) => label));
   for (const [label, template] of QUERIES) {
      for (const [who, givens] of [
         ["a caller the gates refuse", DENY],
         ...(declarations.has(label)
            ? [["a caller the gates admit", ADMIT] as const]
            : []),
      ] as const) {
         it(`${label}, ${who}`, async () => {
            await expectSameAnswer(
               compileAnswer,
               template,
               UNEXPORTED[0],
               givens,
            );
         });
      }
   }

   it("is the compiler's problems for a join, with no SQL", async () => {
      const answer = await expectSameAnswer(
         compileAnswer,
         QUERIES[0][1],
         UNEXPORTED[0],
         DENY,
      );
      const { problems, sql } = JSON.parse(answer);
      expect(sql).toBeUndefined();
      expect(problems.map((p: { message: string }) => p.message)).toEqual([
         "Reference to undefined object 'hidden_locked'",
      ]);
   });

   describe("in a report, whose tiles run on the query route", () => {
      const REPORT = `## artifact { layout="linear" tiles=["t1"] }\n`;
      for (const [label, template] of [
         [
            "a tile's join",
            `${REPORT}query: t1 is open_src extend { join_one: l is NAME on id = l.id } -> { group_by: name }`,
         ],
         [
            "a source the report declares",
            `${REPORT}source: m is NAME extend {}\nquery: t1 is open_src -> { group_by: name }`,
         ],
      ] as const) {
         for (const names of UNEXPORTED) {
            it(`${label}, ${names[0]}`, async () => {
               await expectSameAnswer(compileAnswer, template, names, DENY);
            });
         }
      }
   });
});

describe("however the text spells the name, or whatever else it holds", () => {
   const JOIN =
      "run: open_src extend { join_one: l is NAME on id = l.id } -> { group_by: l.nonexistent_col }";

   /** Both answers, with the missing name written back as the unexported one. */
   async function expectSame(
      answer: (
         text: string,
         givens: Record<string, GivenValue>,
      ) => Promise<string>,
      template: string,
      written: [string, string],
      decoded: [string, string],
   ): Promise<string> {
      const asUnexported = await answer(
         template.split("NAME").join(written[0]),
         DENY,
      );
      const asMissing = await answer(
         template.split("NAME").join(written[1]),
         DENY,
      );
      expect(asUnexported).toBe(asMissing.split(decoded[1]).join(decoded[0]));
      return asUnexported;
   }

   for (const [route, answer] of [
      ["the query route", queryAnswer],
      ["/compile", compileAnswer],
   ] as const) {
      it(`${route}: a backtick name written with an escape`, async () => {
         const result = await expectSame(
            answer,
            JOIN,
            ["`hidden\\_locked`", "`no_such\\_srcxy`"],
            ["hidden_locked", "no_such_srcxy"],
         );
         expect(result).toContain(
            "Reference to undefined object 'hidden_locked'",
         );
      });
   }
});

describe("what the published surface builds on unexported sources still runs", () => {
   // Each shape that can carry a reference to an unexported name, asked for
   // by name and in text: its answer is the same as when caller text compiled
   // against the whole model.
   const SHAPES: [string, { query?: string; queryName?: string }][] = [
      ["a named query over one, by name", { queryName: "q_over_hidden" }],
      [
         "a named query over an unexported query, by name",
         { queryName: "q_over_hidden_q" },
      ],
      ["a named query over one, in text", { query: "run: q_over_hidden" }],
      [
         "a query source over one",
         { query: "run: qs_over_hidden -> { select: * }" },
      ],
      [
         "a join to one",
         { query: "run: joins_hidden -> { group_by: h.hopen }" },
      ],
      [
         "a .sql() source embedding one",
         { query: "run: sql_over_hidden -> { select: * }" },
      ],
      [
         "an extension of one",
         { query: "run: extends_hidden -> { group_by: h2 }" },
      ],
      [
         "a caller source over a query source over one",
         {
            query: "source: m is qs_over_hidden extend {}\nrun: m -> { select: * }",
         },
      ],
   ];
   /** The rows and the SQL, or the refusal. */
   const rowsAndSql = async (request: {
      query?: string;
      queryName?: string;
   }): Promise<string> => {
      const answer = await requestAnswer({ ...request, givens: DENY });
      if (!answer.startsWith("rows ")) return answer;
      const { compactResult, serializedResult } = JSON.parse(answer.slice(5));
      return JSON.stringify({
         compactResult,
         sql: JSON.parse(serializedResult).sql,
      });
   };
   for (const [label, request] of SHAPES) {
      it(label, async () => {
         const viewed = await rowsAndSql(request);
         setSurfaceViewsOffForSpec(true);
         let whole: string;
         try {
            whole = await rowsAndSql(request);
         } finally {
            setSurfaceViewsOffForSpec(false);
         }
         expect(viewed).toBe(whole);
         // The result names no source caller text cannot name.
         expect(
            await requestAnswer({ ...request, givens: DENY }),
         ).not.toContain("source.name = hidden_open");
      });
   }

   it("runs every shape asked for by name", async () => {
      for (const [, request] of SHAPES.slice(0, 2)) {
         expect(await requestAnswer({ ...request, givens: DENY })).toStartWith(
            "rows ",
         );
      }
      for (const [, request] of SHAPES.slice(3)) {
         expect(await requestAnswer({ ...request, givens: DENY })).toStartWith(
            "rows ",
         );
      }
   });
});

describe("compiled against the whole model instead, the answers differ", () => {
   // The switch that turns the surface off, so these specs are seen to fail
   // without it.
   it("for a join and a declared source", async () => {
      setSurfaceViewsOffForSpec(true);
      try {
         for (const index of [0, QUERIES.length - 2]) {
            const [, template] = QUERIES[index];
            const [unexported, missing] = UNEXPORTED[1];
            const asUnexported = await queryAnswer(
               template.split("NAME").join(unexported),
               ADMIT,
            );
            const asMissing = await queryAnswer(
               template.split("NAME").join(missing),
               ADMIT,
            );
            expect(asUnexported).not.toBe(
               asMissing.split(missing).join(unexported),
            );
         }
      } finally {
         setSurfaceViewsOffForSpec(false);
      }
   });
});

describe("what an exported object reads keeps its lock and its rules", () => {
   it("refuses a caller an exported query's source locks before compiling, so no column of it is told apart", async () => {
      for (const answer of [queryAnswer, compileAnswer]) {
         const real = await answer(
            "run: q_over_locked + { group_by: hsecret }",
            DENY,
         );
         const missing = await answer(
            "run: q_over_locked + { group_by: no_such_col }",
            DENY,
         );
         expect(real).toBe(missing);
         expect(real).toContain("403");
      }
   });

   it("judges a declaration of an unexported name by the surface it compiles on", async () => {
      const text =
         "source: NAME is open_src extend { dimension: x is abs!number(id) }\nrun: NAME -> { select: x }";
      const answer = await expectSameAnswer(
         compileAnswer,
         text,
         UNEXPORTED[1],
         ADMIT,
      );
      expect(answer).toContain("restricted");
   });

   it("does not read an unexported source's legacy filter on a caller's own source of that name", async () => {
      // The missing name's spelling sorts where `hidden_filtered` does.
      await expectSameAnswer(
         queryAnswer,
         "source: NAME is open_src extend {}\nrun: NAME -> { group_by: name }",
         ["hidden_filtered", "h_nosuch_filte"],
         ADMIT,
      );
   });
});
