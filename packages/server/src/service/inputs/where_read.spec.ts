// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { BigQueryConnection } from "@malloydata/db-bigquery";
import { describe, expect, it, spyOn } from "bun:test";
import { managedSchemas } from "../connections/connection_type";
import { leadsTo, type ReadsThrough, whereRead } from "./where_read";

const bigQuery = (bigQueryProject?: string): ReadsThrough => ({
   name: "bq",
   connectionType: "bigquery",
   ...(bigQueryProject !== undefined && { bigQueryProject }),
});
const managed = (destination?: string, schemas: string[] = []) => ({
   name: "lake",
   connectionType: "ducklake",
   ...(destination !== undefined && {
      movesTo: {
         connection: "lake",
         destination,
         schemas: managedSchemas(schemas),
      },
   }),
});
const UNSAID = "`{{projectId}}`.d.t";

describe("where a connection reads an asked name", () => {
   const cases: [string, ReadsThrough, string, ReturnType<typeof whereRead>][] =
      [
         [
            "the package's own duckdb, whatever its settings",
            { ...managed("dest"), name: "duckdb" },
            "d.t",
            { at: "d.t" },
         ],
         ["BigQuery with a project", bigQuery("p"), "d.t", { at: "p.d.t" }],
         [
            "BigQuery with a project that needs quotes",
            bigQuery("1p"),
            "d.t",
            { at: "`1p`.d.t" },
         ],
         [
            "BigQuery with a project, a name in full",
            bigQuery("p"),
            "q.d.t",
            { at: "q.d.t" },
         ],
         [
            "BigQuery with no project",
            bigQuery(),
            "d.t",
            { undetermined: true, placeholder: UNSAID },
         ],
         [
            "BigQuery with no project, a name in full",
            bigQuery(),
            "q.d.t",
            { at: "q.d.t" },
         ],
         [
            "a managed connection, for a package without extracts",
            managed(),
            "d.t",
            { at: "lake.d.t" },
         ],
         ["the same, one part", managed(), "t", { at: "lake.t" }],
         [
            "the same, its own catalog named",
            managed(),
            "lake.t",
            { at: "lake.t" },
         ],
         [
            "the same, a name in full",
            managed(),
            "lake.d.t",
            { at: "lake.d.t" },
         ],
         [
            "the same, for a package bound for extracts",
            managed("dest", ["d"]),
            "d.t",
            { at: "dest.d.t" },
         ],
         [
            "the same, a schema that it may not read",
            managed("dest"),
            "d.t",
            { at: null },
         ],
         [
            "another server's connection",
            { name: "up", connectionType: "publisher" },
            "d.t",
            { undetermined: true },
         ],
         [
            "any other",
            { name: "pg", connectionType: "postgres" },
            "d.t",
            { at: "d.t" },
         ],
         ["one of no known type", { name: "x" }, "d.t", { at: "d.t" }],
      ];
   it.each(cases)("%s", (_, on, asked, place) => {
      expect(whereRead(on, asked)).toEqual(place);
   });
});

describe("whether a name leads where it led", () => {
   const cases: [
      string,
      ReadsThrough,
      string,
      string,
      ReturnType<typeof leadsTo>,
   ][] = [
      ["the same project", bigQuery("p"), "d.t", "p.d.t", "there"],
      ["another project", bigQuery("q"), "d.t", "p.d.t", { now: "q.d.t" }],
      [
         "a project that was the credential's, configured since",
         bigQuery("p"),
         "d.t",
         UNSAID,
         "undetermined",
      ],
      [
         "a project that was configured, the credential's since",
         bigQuery(),
         "d.t",
         "p.d.t",
         "undetermined",
      ],
      // Another credential is not seen.
      ["the credential's, as before", bigQuery(), "d.t", UNSAID, "there"],
      [
         "another storage destination",
         managed("other", ["d"]),
         "d.t",
         "dest.d.t",
         { now: "other.d.t" },
      ],
      [
         "a schema that may not be read any more",
         managed("dest"),
         "d.t",
         "dest.d.t",
         { now: null },
      ],
      // It was read for a package that nothing moves, and its destination is not asked.
      [
         "the connection's own catalog, where it has a storage destination",
         managed("dest", ["d"]),
         "d.t",
         "lake.d.t",
         "there",
      ],
      [
         "another server's, by a longer path",
         { name: "up", connectionType: "publisher" },
         "d.t",
         "p.d.t",
         "undetermined",
      ],
      [
         "another server's, by the name asked",
         { name: "up", connectionType: "publisher" },
         "d.t",
         "d.t",
         "there",
      ],
      // Another search path or default schema is not seen.
      [
         "Postgres, wherever its search path leads",
         { name: "pg", connectionType: "postgres" },
         "t",
         "t",
         "there",
      ],
   ];
   it.each(cases)("%s", (_, on, asked, held, leads) => {
      expect(leadsTo(on, asked, held)).toEqual(leads);
   });
});

describe("the spelling of where BigQuery reads a name", () => {
   it.each(["p", "p-1", "1p", "example.com:p", "P_2"])(
      "is that of its client, in the project %s",
      async (projectId) => {
         const connection = new BigQueryConnection("bq", undefined, {
            projectId,
         });
         const described = spyOn(
            connection as unknown as {
               getTableFieldSchema(path: string): Promise<unknown>;
            },
            "getTableFieldSchema",
         ).mockResolvedValue({ schema: { fields: [] } });
         const names = [
            "d.t",
            "D.T",
            "`d`.t",
            "d.`t`",
            "`d`.`t`",
            "d.`t.u`",
            "d.`t u`",
            "`d.t`",
            "q.d.t",
            "q-1.d.t",
            "`q`.d.t",
            "`q.d.t`",
            "d.`events_*`",
         ];
         const { schemas, errors } = await connection.fetchSchemaForTables(
            Object.fromEntries(names.map((name) => [name, name])),
            {},
         );
         expect(errors).toEqual({});
         expect(
            names.map((name) => whereRead(bigQuery(projectId), name)),
         ).toEqual(names.map((name) => ({ at: schemas[name].tablePath })));
         described.mockRestore();
      },
   );
});
