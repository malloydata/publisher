// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";
import { COLLATION_READS, RELATION_KINDS } from "./types";

type Properties = Record<string, { enum?: string[] }>;

const doc = (name: string) =>
   parse(
      readFileSync(resolve(import.meta.dir, "../../../../..", name), "utf8"),
   ) as { components: { schemas: Record<string, unknown> } };

/** v0's `Table` lists its properties directly. */
const v0 = (
   doc("api-doc.yaml").components.schemas.Table as { properties: Properties }
).properties;

/** v1's `Table` is a `TableSummary` with its own properties in `allOf`. */
const v1 = Object.assign(
   {},
   ...(
      doc("api-doc.v1.yaml").components.schemas.Table as {
         allOf: { properties?: Properties }[];
      }
   ).allOf.map((part) => part.properties ?? {}),
) as Properties;

/**
 * A `publisher` proxy relays a host's `relationKind` and `collationRead`
 * only when the value is in these lists, so a value either API document
 * names but the lists omit would be dropped silently, and every table the
 * host proves would read as unproven. Read the enums rather than restate
 * them.
 */
for (const [name, table] of [
   ["api-doc.yaml", v0],
   ["api-doc.v1.yaml", v1],
] as const) {
   describe(`the table read's collation enums, against ${name}`, () => {
      it("lists every relationKind the document names, and no other", () => {
         expect([...RELATION_KINDS].sort() as string[]).toEqual(
            [...(table.relationKind?.enum ?? [])].sort(),
         );
      });

      it("lists every collationRead the document names, and no other", () => {
         expect([...COLLATION_READS].sort() as string[]).toEqual(
            [...(table.collationRead?.enum ?? [])].sort(),
         );
      });
   });
}
