// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A query or a compile whose text names a source the model declares but does
// not export answers exactly as the same text naming a name the model does not
// declare at all: the same status, reason, message and diagnostics, with only
// the name itself differing. Each case below sends both and compares what the
// REST route, the MCP tools and /compile would send, byte for byte.

import { unrecordedAudit } from "../../src/service/access_record";
import { type GivenValue } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { internalErrorToHttpError } from "../../src/errors";
import { classifyToolError } from "../../src/mcp/handler_utils";
import { Environment } from "../../src/service/environment";
import { parsePackageName } from "../../src/service/identity";
import { QueryPrivileges } from "../../src/service/model_query_request";

const MODEL = `##! experimental.givens
given: GROUPS :: string[]

source: open_src is duckdb.sql("SELECT 1 AS id, 'a' AS name")

#(authorize) 'admins' in $GROUPS
source: locked is duckdb.sql("SELECT 1 AS id, 'x' AS secret_col")

#(authorize) 'admins' in $GROUPS
source: hidden_locked is duckdb.sql("SELECT 1 AS id, 'y' AS hsecret")

source: hidden_open is duckdb.sql("SELECT 1 AS id, 'z' AS hopen")

query: hidden_q is hidden_open -> { group_by: hopen }

export { open_src, locked }
`;

const DENY: Record<string, GivenValue> = { GROUPS: ["nobody"] };
const ADMIT: Record<string, GivenValue> = { GROUPS: ["admins"] };

/** Each unexported name, and a name nothing declares of the same length. */
const UNEXPORTED: [string, string][] = [
   ["hidden_locked", "no_such_srcxy"],
   ["hidden_open", "no_such_src"],
   ["hidden_q", "no_such_"],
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
   const model = (await env.getPackage(parsePackageName("p"))).getModel(
      "index.malloy",
   )!;
   try {
      const { compactResult } = await model.runQuery(
         unrecordedAudit(),
         { query: text, givens },
         QueryPrivileges.of({}),
      );
      return `rows ${JSON.stringify(compactResult)}`;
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

   it("still runs a query over a published source", async () => {
      expect(
         await queryAnswer(
            "source: mine is open_src extend {}\nrun: mine -> { group_by: name }",
            DENY,
         ),
      ).toBe('rows [{"name":"a"}]');
   });
});

describe("a compile naming an unexported gated source answers as one naming a missing name", () => {
   // /compile reads an unexported source's schema by design; it refuses only
   // where a gate refuses, so that is where the missing name's answer is due.
   for (const [label, template] of QUERIES) {
      it(label, async () => {
         await expectSameAnswer(compileAnswer, template, UNEXPORTED[0], DENY);
      });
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
