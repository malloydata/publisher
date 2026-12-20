// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A key inside `#@ persist { … }` is never read as a declaration: the load
 * fails. On a source it is an old key form (`annotation-old-key-form`,
 * old_key_forms.ts), beside the positive `#@ persist` itself
 * (`persist-retired`); on a view or a named query `persistKeysRetiredFindings`
 * reads it, the one place: a Publisher key there is `persist-retired-key`,
 * with the `#(materialize)` rewrite, a retired key `persist-retired-key`
 * and any other `persist-unknown-key`. A `storage=` inside it on a source is
 * the retired `storage=` declaration, which fails the load as
 * `persist-retired-key` (extracts/storage_rewrite.ts).
 *
 * Each row is a whole package load, and its distinct codes.
 */

import { describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { Environment } from "../../environment/environment";
import { writePackageFiles } from "../../../test_helpers/temp_package";

const RAW = `source: raw is duckdb.sql("select 1 as id, 'a' as c")
`;

const modelOf = (where: string, nested: string) =>
   where === "source"
      ? `${RAW}#@ persist { ${nested} }
source: s is raw -> { group_by: id, c }
`
      : where === "view"
        ? `${RAW}source: t is raw extend {
  #@ persist { ${nested} }
  view: v is { group_by: c }
}
`
        : `${RAW}#@ persist { ${nested} }
query: q is raw -> { group_by: c }
`;

/** The load's distinct finding codes; ["loaded"] when it loads. */
async function load(text: string): Promise<string[]> {
   const root = await fs.mkdtemp(path.join(os.tmpdir(), "nested-persist-"));
   try {
      const envPath = path.join(root, "env");
      await fs.mkdir(envPath, { recursive: true });
      const env = await Environment.create("e", envPath, []);
      try {
         return await env
            .installPackage("pkg", async (staging) =>
               writePackageFiles(staging, { "m.malloy": text }),
            )
            .then(
               () => ["loaded"],
               (e: unknown) =>
                  [
                     ...new Set(
                        [
                           ...String((e as Error).message).matchAll(
                              /\[([a-z0-9-]+)\]/g,
                           ),
                        ].map((m) => m[1]),
                     ),
                  ].sort(),
            );
      } finally {
         await env.closeAllConnections().catch(() => undefined);
      }
   } finally {
      await fs.rm(root, { recursive: true, force: true });
   }
}

const CASES: [string, string, string[]][] = [
   ["source", 'name="x"', ["annotation-old-key-form", "persist-retired"]],
   ["source", 'refresh="full"', ["annotation-old-key-form", "persist-retired"]],
   ["source", 'storage="lake"', ["persist-retired-key"]],
   [
      "source",
      'freshness.window="1d"',
      ["annotation-old-key-form", "persist-retired"],
   ],
   [
      "source",
      'freshness { bogus="1" }',
      ["annotation-old-key-form", "persist-retired"],
   ],
   [
      "source",
      'freshness.window="soon"',
      ["annotation-old-key-form", "persist-retired"],
   ],
   ["source", 'nmae="x"', ["annotation-old-key-form", "persist-retired"]],
   [
      "source",
      'partition="day"',
      ["annotation-old-key-form", "persist-retired"],
   ],
   [
      "source",
      'queryMetadata.team="ops"',
      ["annotation-old-key-form", "persist-retired"],
   ],
   [
      "source",
      'query_metadata.team="ops"',
      ["annotation-old-key-form", "persist-retired"],
   ],
   ["source", 'merge_key="id"', ["annotation-old-key-form", "persist-retired"]],
   [
      "source",
      'name="x" nmae="y"',
      ["annotation-old-key-form", "persist-retired"],
   ],
   [
      "source",
      'freshness { window="1d" fallback="live" }',
      ["annotation-old-key-form", "persist-retired"],
   ],
   ["view", 'name="x"', ["persist-retired-key"]],
   ["view", 'refresh="full"', ["persist-retired-key"]],
   ["view", 'storage="lake"', ["persist-retired-key"]],
   ["view", 'freshness.window="1d"', ["persist-retired-key"]],
   ["view", 'freshness { bogus="1" }', ["persist-retired-key"]],
   ["view", 'freshness.window="soon"', ["persist-retired-key"]],
   ["view", 'nmae="x"', ["persist-unknown-key"]],
   ["view", 'partition="day"', ["persist-retired-key"]],
   ["view", 'query_metadata.team="ops"', ["persist-retired-key"]],
   ["view", 'merge_key="id"', ["persist-retired-key"]],
   [
      "view",
      'name="x" nmae="y"',
      ["persist-retired-key", "persist-unknown-key"],
   ],
   [
      "view",
      'freshness { window="1d" fallback="live" }',
      ["persist-retired-key"],
   ],
   ["query", 'name="x"', ["persist-retired-key"]],
   ["query", 'refresh="full"', ["persist-retired-key"]],
   ["query", 'storage="lake"', ["persist-retired-key"]],
   ["query", 'freshness.window="1d"', ["persist-retired-key"]],
   ["query", 'freshness { bogus="1" }', ["persist-retired-key"]],
   ["query", 'freshness.window="soon"', ["persist-retired-key"]],
   ["query", 'nmae="x"', ["persist-unknown-key"]],
   ["query", 'partition="day"', ["persist-retired-key"]],
   ["query", 'query_metadata.team="ops"', ["persist-retired-key"]],
   ["query", 'merge_key="id"', ["persist-retired-key"]],
   [
      "query",
      'name="x" nmae="y"',
      ["persist-retired-key", "persist-unknown-key"],
   ],
   [
      "query",
      'freshness { window="1d" fallback="live" }',
      ["persist-retired-key"],
   ],
];

describe("#@ persist { … }: a key inside it", () => {
   it("fails the load with its codes, on a source, a view and a named query", async () => {
      const got: [string, string, string[]][] = [];
      for (const [where, nested] of CASES) {
         got.push([where, nested, await load(modelOf(where, nested))]);
      }
      expect(got).toEqual(CASES);
   }, 120000);
});
