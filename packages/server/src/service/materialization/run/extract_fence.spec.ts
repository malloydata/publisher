// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The host's fence at an extract's generation claim, over a DuckLake
 * destination on local files: the claim compares the run's epoch with the
 * epochs the address's tagged commits carry, inside the build's
 * transaction, and tags its own commit. A stale epoch, or (under a fence) a
 * generation older than one written, writes nothing and fails the source
 * with `code: fence_stale`. An unfenced build is not checked.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import { recordConnectionType } from "../../connections/connection_type";
import { installDuckDBStatementGate } from "../../duckdb/duckdb_statement_gate";
import { describeExtractColumns } from "../../extracts/describe_extract";
import type { PlannedExtract } from "../domain/extract_generation";
import { checkExtractInstructions } from "../domain/extract_instructions";
import { readSnapshotTag, snapshotTag } from "../domain/extract_snapshots";
import { withRunFence } from "../domain/fence";
import { type ExtractBuildContext } from "./extract_build";
import { buildExtracts } from "../../../test_helpers/extract_builds";

installDuckDBStatementGate();

let lake: FileLake;
let duck: DuckDBConnection;
let dir: string;

beforeEach(async () => {
   lake = await fileLake();
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "extract-fence-"));
   duck = recordConnectionType(
      new DuckDBConnection("duck", path.join(dir, "origin.duckdb")),
      "duckdb",
   );
   await duck.runSQL("CREATE TABLE src AS SELECT 1 AS id");
});

afterEach(async () => {
   lake.restore();
   await duck.close();
   fs.rmSync(dir, { recursive: true, force: true });
});

const context: () => ExtractBuildContext = () => ({
   owner: "e1/pkg",
   environment: {
      getApiConnection: () => ({ name: "duck", type: "duckdb" }) as never,
      getStorageDestination: () => lake.destination,
      getEnvironmentPath: () => lake.environmentPath,
   },
   managedSchemas: async () => new Set(["main"]),
   originConnection: async () => duck,
   describeOrigin: (connection, sql, options) =>
      describeExtractColumns(connection, { sql, columns: [] }, options),
});

const address = "src__x0123456789abcdef";
const planned: PlannedExtract = {
   sourceEntityId: address,
   sourceID: "src@a.malloy",
   target: "credible.src",
   connection: "credible",
   table: "src",
   address,
   queryName: "src",
   modelPath: "a.malloy",
   line: 0,
   destination: { name: "lake", schema: "main" },
   originConnection: "duck",
   originDialect: "duckdb",
   sql: "SELECT id FROM src",
   columns: [{ name: "id", type: "number" }],
   upstreams: [],
   upstreamAddresses: {},
   exactCompare: [],
};

async function build(generation: number, fence?: number) {
   const checked = checkExtractInstructions(
      [
         {
            sourceEntityId: address,
            materializedTableId: `m-${generation}`,
            physicalTableName: `${address}__g${generation}`,
            destination: "lake",
            generation,
            extract: {},
         },
      ],
      [planned],
   );
   expect(checked.problems).toEqual([]);
   const result = await withRunFence(fence, () =>
      buildExtracts(checked.extracts, context()),
   );
   return {
      entry: result.entries[address],
      failure: result.failures[address],
   };
}

/** Whether generation `g`'s table was written. */
const written = async (g: number) =>
   (
      await lake.query(
         `SELECT count(*)::INTEGER AS n FROM duckdb_tables() WHERE database_name = 'lake' AND table_name = '${address}__g${g}'`,
      )
   )[0].n === 1;

/** The epochs the address's tagged commits carry, oldest first. */
const fences = async () =>
   (
      await lake.query(
         "SELECT commit_extra_info AS i FROM ducklake_snapshots('lake') WHERE author = 'malloy-publisher' ORDER BY snapshot_id",
      )
   )
      .map((r) => readSnapshotTag(r.i))
      .filter((t) => t?.address === address)
      .map((t) => t!.fence);

describe("an extract's claim under a host fence", () => {
   it("tags a fenced build's commit with its epoch, and an equal or newer epoch builds on", async () => {
      expect((await build(1, 5)).failure).toBeUndefined();
      expect((await build(2, 5)).failure).toBeUndefined();
      expect((await build(3, 6)).failure).toBeUndefined();
      expect(await fences()).toEqual([5, 5, 6]);
   });

   it("refuses a stale epoch: nothing written, fence_stale, not retryable", async () => {
      expect((await build(1, 5)).failure).toBeUndefined();
      const stale = await build(2, 4);
      expect(stale.entry).toBeUndefined();
      expect(stale.failure).toMatchObject({
         code: "fence_stale",
         retryable: false,
      });
      expect(stale.failure.reason).toContain("fence 4 is older than fence 5");
      expect(await written(2)).toBe(false);
      expect(await fences()).toEqual([5]);
   });

   it("refuses, under a fence, a generation older than one already written", async () => {
      expect((await build(3, 5)).failure).toBeUndefined();
      const older = await build(2, 6);
      expect(older.failure).toMatchObject({ code: "fence_stale" });
      expect(older.failure.reason).toContain("not newer than generation 3");
      expect(await written(2)).toBe(false);
   });

   it("checks nothing for an unfenced build, as before, over a fenced address too", async () => {
      expect((await build(3)).failure).toBeUndefined();
      // Unfenced, an older generation is not refused for its order.
      expect((await build(2)).failure).toBeUndefined();
      expect((await build(4, 5)).failure).toBeUndefined();
      expect((await build(5)).failure).toBeUndefined();
      expect(await fences()).toEqual([undefined, undefined, 5, undefined]);
   });
});

describe("the snapshot tag's epoch", () => {
   it("round-trips, and a tag without one (an unfenced or earlier build) reads as before", () => {
      expect(readSnapshotTag(snapshotTag("a", 2, undefined, 7))).toEqual({
         address: "a",
         generation: 2,
         fence: 7,
      });
      expect(readSnapshotTag(snapshotTag("a", 2))).toEqual({
         address: "a",
         generation: 2,
      });
   });

   it("is a key a release that does not know it reads past: the tag's other fields are unchanged", () => {
      const tag = JSON.parse(snapshotTag("a", 2, null, 7)) as {
         publisherExtract: Record<string, unknown>;
      };
      expect(tag.publisherExtract).toEqual({
         address: "a",
         generation: 2,
         boundary: null,
         fence: 7,
      });
   });
});
