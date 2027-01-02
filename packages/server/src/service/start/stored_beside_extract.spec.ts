// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A run builds each table that reads a stored source over that source's table, also
 * where a file on the way declares an extract. Up to 0.31.3 a run compiled those files
 * without the load's extracts: it left the table out, and only the log said so.
 */

import { afterEach, beforeEach, expect, it } from "bun:test";
import type { ManifestEntry } from "../materialization/domain/types";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { type HeldLake, heldLake } from "../../test_helpers/held_lake";

const EXTRACT = `#(extract) into="lake.orders_x"
source: orders_x is warehouse.table('main.orders') -> { select: id, amount }
`;
const PARENT = `source: orders is warehouse.table('orders')
#(materialize)
source: parent is orders extend {
   primary_key: id
   dimension: gross is amount + 1
}
`;
const EXTENDS = `#(materialize)
source: child is parent extend { dimension: twice is gross * 2 }
`;

let stand: HeldLake;
beforeEach(async () => {
   stand = await heldLake();
});
afterEach(() => stand.close());

it.each([
   ["a source that extends it", { "m.malloy": PARENT + EXTENDS + EXTRACT }],
   [
      "a source that queries it",
      {
         "m.malloy": `${PARENT}#(materialize)
source: child is parent -> { group_by: region; aggregate: n is count() }
${EXTRACT}`,
      },
   ],
   [
      "a view on it",
      {
         "m.malloy": `source: orders is warehouse.table('orders')
#(materialize)
source: parent is orders extend {
   #(materialize) name="child"
   view: by_region is { group_by: region; aggregate: n is count() }
}
${EXTRACT}`,
      },
   ],
   [
      "a rollup on it",
      {
         "m.malloy": `source: orders is warehouse.table('orders')
#(materialize)
source: parent is orders extend {
   #(rollup) grain=["region"]
   measure: child is amount.sum()
}
${EXTRACT}`,
      },
   ],
   [
      "a named query over it",
      {
         "m.malloy": `${PARENT}#(materialize)
query: child is parent -> { group_by: region; aggregate: n is count() }
${EXTRACT}`,
      },
   ],
   [
      "a source that joins it",
      {
         "m.malloy": `${PARENT}#(materialize)
source: child is orders extend { join_one: parent with id } -> {
   group_by: region
   aggregate: gross is parent.gross.sum()
}
${EXTRACT}`,
      },
   ],
   [
      "a source of another file, beside the extract",
      {
         "parent.malloy": PARENT,
         "child.malloy": `import "parent.malloy"\n${EXTENDS}${EXTRACT}`,
      },
   ],
   [
      "a source of another file, with the extract in the stored source's file",
      {
         "parent.malloy": PARENT + EXTRACT,
         "child.malloy": `import "parent.malloy"\n${EXTENDS}`,
      },
   ],
] as [string, Record<string, string>][])(
   "a run builds over a stored source's table %s",
   async (_, files) => {
      await stand.server.publish(files);
      await stand.server.build();
      const store = stand.server.store as unknown as ResourceRepository;
      const [run] = await store.listMaterializations("env-1", "pkg");
      const entries = Object.values(
         (run!.manifest as { entries: Record<string, ManifestEntry> }).entries,
      ).filter(({ sourceName }) => sourceName !== "orders_x");
      expect(entries).toHaveLength(2);
      expect(entries.map(({ upstreamReuse }) => upstreamReuse).sort()).toEqual([
         "reused",
         undefined,
      ] as never);
   },
   60_000,
);
