// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";
import { COLLATION_READS, RELATION_KINDS } from "./types";

/**
 * A `publisher` proxy relays a host's `relationKind` and `collationRead`
 * only when the value is in these lists, so a value api-doc.yaml documents
 * but the lists omit would be dropped silently, and every table the host
 * proves would read as unproven. Read the enums rather than restate them.
 */
describe("the table read's collation enums, against api-doc.yaml", () => {
   const apiDoc = parse(
      readFileSync(
         resolve(import.meta.dir, "../../../../../api-doc.yaml"),
         "utf8",
      ),
   ) as {
      components: {
         schemas: {
            Table: { properties: Record<string, { enum?: string[] }> };
         };
      };
   };
   const table = apiDoc.components.schemas.Table.properties;

   it("lists every relationKind the document names, and no other", () => {
      expect([...RELATION_KINDS].sort() as string[]).toEqual(
         [...(table.relationKind.enum ?? [])].sort(),
      );
   });

   it("lists every collationRead the document names, and no other", () => {
      expect([...COLLATION_READS].sort() as string[]).toEqual(
         [...(table.collationRead.enum ?? [])].sort(),
      );
   });
});
