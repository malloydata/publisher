// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What an incremental refresh compares: the upstream types a build reads,
 * live or as a bound entry recorded them (live_upstream_types.ts).
 */

import { describe, expect, it } from "bun:test";
import type { PlannedReads } from "../domain/compiled_build_plan";
import { typesOfEntry } from "./live_upstream_types";
import { splitManifestEntries } from "./manifest_loader";
import { incrementalEntriesOf } from "./incremental_upstream";
import type { ManifestEntry } from "../domain/types";

const table = (columns: string[] | "all"): PlannedReads => ({
   reads: [
      { connectionName: "wh", kind: "table", handle: "public.ev", columns },
   ],
   sqlOutputs: {},
});
const schema = (amt: string) => [
   {
      connectionName: "wh",
      table: "public.ev",
      dialect: "postgres",
      columns: [
         { name: "id", nativeType: "integer" },
         { name: "amt", nativeType: amt },
      ],
   },
];

describe("typesOfEntry", () => {
   it("holds only the columns the build reads", () => {
      const planned = table(["id"]);
      expect(typesOfEntry(planned, schema("integer"))).toEqual(
         typesOfEntry(planned, schema("numeric"))!,
      );
      expect(typesOfEntry(table("all"), schema("integer"))).not.toEqual(
         typesOfEntry(table("all"), schema("numeric"))!,
      );
   });

   it("keeps a table no catalog describes as unread, equal to itself", () => {
      const wildcard = [
         {
            connectionName: "wh",
            table: "public.ev",
            unread: "not_found" as const,
         },
      ];
      expect(typesOfEntry(table("all"), wildcard)).toEqual([
         ["wh", "table", "public.ev", "unread"],
      ]);
   });

   it("is no record for an entry that does not cover every read", () => {
      expect(typesOfEntry(table("all"), undefined)).toBeUndefined();
      expect(typesOfEntry(table("all"), [])).toBeUndefined();
      const withSql: PlannedReads = {
         reads: [
            ...table("all").reads,
            {
               connectionName: "wh",
               kind: "sql",
               handle: "sql:q",
               columns: "all",
            },
         ],
         sqlOutputs: { "sql:q": { columns: [] } },
      };
      expect(typesOfEntry(withSql, schema("integer"))).toBeUndefined();
   });

   it("is no record where the entry's own read had failed", () => {
      expect(
         typesOfEntry(table("all"), [
            {
               connectionName: "wh",
               table: "public.ev",
               unread: "timed_out" as const,
            },
         ]),
      ).toBeUndefined();
   });
});

describe("a bind keeps an incremental entry's upstreamSchemas", () => {
   const entry = (ledger: boolean) =>
      ({
         sourceEntityId: "a",
         physicalTableName: "daily",
         connectionName: "wh",
         upstreamSchemas: schema("integer"),
         ...(ledger ? { ledger: { advancedBy: "run-1" } } : {}),
      }) as unknown as ManifestEntry;

   it("through the split and to the run that starts from it", () => {
      const { tableNameManifest } = splitManifestEntries(
         { a: entry(true) },
         "test",
      );
      expect(
         incrementalEntriesOf(Object.entries(tableNameManifest)).get("a")
            ?.upstreamSchemas,
      ).toEqual(schema("integer"));
   });

   it("not a table with no boundary, which nothing compares", () => {
      const { tableNameManifest } = splitManifestEntries(
         { a: entry(false) },
         "test",
      );
      expect("upstreamSchemas" in tableNameManifest.a!).toBe(false);
   });
});
