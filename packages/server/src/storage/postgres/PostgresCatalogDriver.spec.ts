// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { isReadQuery } from "./PostgresCatalogDriver";

describe("isReadQuery", () => {
   it("is true only for a statement that cannot write", () => {
      for (const read of [
         "SELECT * FROM environments WHERE updated_at > ?",
         "\n   select 1",
         "WITH latest AS (SELECT 1) SELECT * FROM latest",
      ]) {
         expect([read, isReadQuery(read)]).toEqual([read, true]);
      }
      for (const write of [
         "INSERT INTO packages SELECT 1 RETURNING id",
         "UPDATE versions SET archived = TRUE",
         "DELETE FROM versions",
         "WITH gone AS (DELETE FROM versions RETURNING *) SELECT * FROM gone",
         "CREATE TABLE t (id INTEGER)",
         "DROP TABLE t",
      ]) {
         expect([write, isReadQuery(write)]).toEqual([write, false]);
      }
   });
});
