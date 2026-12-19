// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A7: a key written on two notes of one route merges to the last writer's
 * value, but its `location` is the first writer's line.
 *
 * Malloy issue: none filed yet.
 * When this fails (the location is the last writer's), delete the scanner's
 * `noteSetting` re-parse of each note alone to find the last writer.
 */

import { SingleConnectionRuntime } from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

describe("A7: Tag.location after a merge", () => {
   it("reads the last writer's value at the first writer's line", async () => {
      const model = await new SingleConnectionRuntime({ connection: conn })
         .loadModel(
            `##! experimental.persistence
source: base is duckdb.sql("select 1 as n")
#@ persist name="a"
#@ persist.storage=lake name="b"
source: s is base -> { group_by: n }
`,
         )
         .getModel();
      const { tag, log } = model
         .getExploreByName("s")
         .annotations.parseAsTag("@");
      expect(log).toEqual([]);
      expect(tag.text("name")).toBe("b");
      // Zero-based: the `name="a"` note on line 3.
      expect(tag.tag("name")?.location?.range.start.line).toBe(2);
   });
});
