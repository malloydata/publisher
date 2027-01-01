// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * When a build asks whether its origin still is the database its table is
 * named for (`ExtractBuildContext.originChanged`): before it reads, and in
 * its transaction before it claims the generation. Over a DuckLake
 * destination on local files (test_helpers/extract_lake.ts).
 */

import { afterEach, beforeEach, expect, it } from "bun:test";
import { buildExtracts } from "../../../test_helpers/extract_builds";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import type { PlannedExtract } from "../domain/extract_generation";
import { checkExtractInstructions } from "../domain/extract_instructions";
import type { ExtractBuildContext } from "./extract_build";

const ADDRESS = "orders__x0123456789abcdef";
const planned: PlannedExtract = {
   sourceEntityId: ADDRESS,
   sourceID: "orders_extract@a.malloy",
   target: "credible.orders",
   connection: "credible",
   table: "orders",
   address: ADDRESS,
   queryName: "orders_extract",
   modelPath: "a.malloy",
   line: 0,
   destination: { name: "lake", schema: "main" },
   originConnection: "pg",
   originDialect: "postgres",
   sql: "SELECT 1::BIGINT AS id",
   columns: [{ name: "id", type: "number" }],
   upstreams: [],
   upstreamAddresses: {},
   exactCompare: [],
};

let lake: FileLake;
/** How often the origin was read. */
let reads: number;

beforeEach(async () => {
   lake = await fileLake();
   reads = 0;
});

afterEach(() => lake.restore());

/** Generation 1, as a host's run builds it, where each ask of the origin answers the next of `answers`. */
async function buildWith(...answers: (string | undefined)[]) {
   const checked = checkExtractInstructions(
      [
         {
            sourceEntityId: ADDRESS,
            materializedTableId: "m1",
            physicalTableName: `${ADDRESS}__g1`,
            destination: "lake",
            generation: 1,
            extract: {},
         },
      ],
      [planned],
   );
   expect(checked.problems).toEqual([]);
   const context: ExtractBuildContext = {
      owner: "e1/pkg",
      environment: {
         getApiConnection: () => ({ name: "pg", type: "postgres" }) as never,
         getStorageDestination: () => lake.destination,
         getEnvironmentPath: () => lake.environmentPath,
      },
      managedSchemas: async () => new Set(),
      originChanged: async () => answers.shift(),
      deps: {
         federate: async () => ({
            handle: "wh",
            sourceType: "postgres" as const,
            close: async () => {},
         }),
         read: async (_session, _type, _handle, sql) => {
            reads++;
            return { selectSQL: sql, jobId: null, cost: null };
         },
         numericColumns: async () => ({ columns: [], numeric: [] }),
      },
      originReads: new Map([
         [
            "postgres",
            () => ({
               wrap: (sql: string) => sql,
               checks: [],
               findings: () => [],
            }),
         ],
      ]),
   };
   const { entries, failures } = await buildExtracts(checked.extracts, context);
   return { built: Object.keys(entries), failure: failures[ADDRESS] };
}

const written = () =>
   lake.query(
      `SELECT table_name FROM information_schema.tables WHERE table_catalog = 'lake' AND table_name = '${ADDRESS}__g1'`,
   );

const FAILURE = {
   code: "extract_finding",
   reason: `connection pg was edited to lead to another database since ${ADDRESS} was named, so generation 1 was not written: build again from a plan made since that edit`,
   extractFinding: { code: "extract-origin-changed", fix: [] },
   retryable: false,
};

it("is refused before it reads, where the origin is another database already", async () => {
   const { built, failure } = await buildWith("pg");
   expect(built).toEqual([]);
   expect(failure).toMatchObject(FAILURE);
   expect(reads).toBe(0);
   expect(await written()).toEqual([]);
});

it("writes nothing where the origin became another while it read, and the generation is free for the next build", async () => {
   const { built, failure } = await buildWith(undefined, "pg");
   expect(built).toEqual([]);
   expect(failure).toMatchObject(FAILURE);
   expect(reads).toBe(1);
   expect(await written()).toEqual([]);

   expect((await buildWith()).built).toEqual([ADDRESS]);
   expect(await written()).toHaveLength(1);
});
