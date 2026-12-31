// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A query a stored table answers compiles its text against the published
 * surface too, so a name the model declares but does not export answers
 * there exactly as a name it does not declare: the served copy, like the
 * live compile, never reads it. Built, bound and queried through a real
 * package on DuckDB.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { GivenValue } from "@malloydata/malloy";
import { installSettings } from "../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
} from "../../src/test_helpers/conformance/package_runner";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { internalErrorToHttpError } from "../../src/errors";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import { setSurfaceViewsOffForSpec } from "../../src/service/governance/surface_view";
import { heldModel } from "../../src/test_helpers/spec_environment";

const INDEX = `##! experimental { persistence givens }
given: GROUPS :: string[]

#(materialize) name="stored_accounts"
source: accounts is duckdb.table('accounts.csv') -> { select: * } extend {
  primary_key: id
}

#(authorize) 'admins' in $GROUPS
source: hidden_locked is duckdb.table('accounts.csv')

source: hidden_open is duckdb.table('accounts.csv')


export { accounts }
`;

const DATA = {
   "accounts.csv": "id,account_name,region\n1,acme,east\n2,globex,west\n",
};

const DENY: Record<string, GivenValue> = { GROUPS: ["nobody"] };
const ADMIT: Record<string, GivenValue> = { GROUPS: ["admins"] };

/** Each unexported name, and a missing one as long that sorts beside it. */
const NAMES: [string, string][] = [
   ["hidden_locked", "h_nosuch_srcx"],
   ["hidden_open", "h_nosuch_sr"],
];

const QUERIES: [string, string, "stored" | "live" | "refused"][] = [
   // [label, text, how it is answered]
   [
      "a join",
      "run: accounts extend { join_one: l is NAME on id = l.id } -> { group_by: region }",
      "refused",
   ],
   [
      "an output alias",
      "run: accounts -> { group_by: NAME is account_name }",
      "stored",
   ],
   [
      "`select: *` over a dimension of the name",
      "run: accounts extend { dimension: NAME is region } -> { select: * }",
      "stored",
   ],
   [
      "a declared source",
      "source: NAME is accounts extend {}\nrun: NAME -> { group_by: region }",
      "live",
   ],
];

let restore: () => void;
let loader: Awaited<ReturnType<typeof loadFixture>> | undefined;
let fixture: LoadedFixture | undefined;

beforeAll(async () => {
   restore = installSettings({ env: {} }).restore;
   await freshLoadPool();
   loader = await loadFixture({ "index.malloy": INDEX, ...DATA });
   fixture = await loader.bind();
}, 600_000);

afterAll(async () => {
   await fixture?.dispose();
   await loader?.dispose().catch(() => {});
   restore?.();
   await freshLoadPool();
});

type Answer =
   | { rows: string; servedBy: string; sql: string }
   | { error: string; status: number };

/** The answer a caller with no privilege gets: rows and where from, or the refusal as sent. */
async function answer(
   template: string,
   name: string,
   givens: Record<string, GivenValue>,
): Promise<Answer> {
   const model = (await heldModel(fixture!.pkg, "index.malloy"))!;
   try {
      const result = await model.runQuery(
         unrecordedAudit(),
         { query: template.split("NAME").join(name), givens },
         QueryPrivileges.of({}),
      );
      return {
         rows: JSON.stringify(result.compactResult, (_k, v: unknown) =>
            typeof v === "bigint" ? v.toString() : v,
         ),
         servedBy: result.path?.servedBy.kind ?? "unknown",
         sql: JSON.parse(result.serializedResult).sql,
      };
   } catch (error) {
      const { status, json } = internalErrorToHttpError(error as Error, {
         log: false,
      });
      return { error: JSON.stringify(json), status };
   }
}

const text = (a: Answer): string => JSON.stringify(a);

describe("a stored answer reads an unexported name as a missing one", () => {
   for (const [label, template, how] of QUERIES) {
      for (const [unexported, missing] of NAMES) {
         for (const [who, givens] of [
            ["refused", DENY],
            ["admitted", ADMIT],
         ] as const) {
            it(`${label}, ${unexported}, a caller the gate ${who}`, async () => {
               const asUnexported = await answer(template, unexported, givens);
               const asMissing = await answer(template, missing, givens);
               expect(text(asUnexported)).toBe(
                  text(asMissing).split(missing).join(unexported),
               );
               // How it was answered: the stored table's leg is the one
               // compared where it answers.
               if (how === "refused") {
                  expect("error" in asUnexported).toBe(true);
               } else {
                  expect("servedBy" in asUnexported).toBe(true);
                  if ("servedBy" in asUnexported) {
                     expect(asUnexported.servedBy === "live").toBe(
                        how === "live",
                     );
                  }
               }
            });
         }
      }
   }

   it("differs with the surface off, so the stored leg is what is held to it", async () => {
      setSurfaceViewsOffForSpec(true);
      try {
         const [, template] = QUERIES[3];
         const [unexported, missing] = NAMES[1];
         const asUnexported = await answer(template, unexported, ADMIT);
         const asMissing = await answer(template, missing, ADMIT);
         expect(text(asUnexported)).not.toBe(
            text(asMissing).split(missing).join(unexported),
         );
      } finally {
         setSurfaceViewsOffForSpec(false);
      }
   });
});
