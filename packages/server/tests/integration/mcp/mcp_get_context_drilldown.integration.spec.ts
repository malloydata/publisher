/// <reference types="bun-types" />

/**
 * The drill-down — a `scopes[].source` with no `search_text` — against a real
 * compiled model.
 *
 * This is the tier the unit tests cover with a hand-written model stand-in, and
 * a stand-in is exactly what let the original bug ship: the filter returned
 * only the source row, and no test — unit or integration — ever asked a real
 * `getSourceInfos()` what a drill-down returns. The oracle here is the compiled
 * `storefront` package, so the entity kinds and the `source` back-pointer are
 * whatever Malloy actually produces rather than whatever a mock asserts.
 *
 * Field names are deliberately not enumerated: the parquet columns behind
 * `products` are free to change. What is pinned is the contract — the drill-down
 * comes back as that source's own card, its declared entities show up with their
 * docs, and a neighbouring source contributes nothing.
 */

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import type {
   Notification,
   Request,
   Result,
} from "@modelcontextprotocol/sdk/types.js";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   cleanupE2ETestEnvironment,
   McpE2ETestEnvironment,
   setupE2ETestEnvironment,
} from "../../harness/mcp_test_setup";

const ENVIRONMENT_NAME = "examples";
const PACKAGE_NAME = "storefront";

/**
 * The field types a drill-down enumerates. A target carrying no `search_text`
 * enumerates its type instead of ranking it, and the kinds in play come only
 * from the targets the caller wrote — so listing a source's fields means
 * naming the types wanted, with no implicit "everything".
 */
const FIELD_TARGETS = ["dimension", "measure", "view"].map((target_type) => ({
   target_type,
}));

interface Entity {
   entity_type: string;
   name: string;
   description?: string;
}

interface SourceCard {
   source_info: {
      resource_id: { source: string; model_path: string };
      docs?: string;
      joins: Array<{
         name: string;
         target_source?: string;
         target_model_path?: string;
      }>;
   };
   entities?: Entity[];
}

describe.serial("get_context drill-down (E2E, real model)", () => {
   let env: McpE2ETestEnvironment | null = null;
   let mcpClient: Client<Request, Notification, Result>;

   beforeAll(async () => {
      env = await setupE2ETestEnvironment();
      mcpClient = env.mcpClient;
   });

   afterAll(async () => {
      await cleanupE2ETestEnvironment(env);
      env = null;
   });

   const getContext = async (
      searchTargets: Array<Record<string, unknown>>,
      scope: Record<string, unknown> = {},
   ): Promise<{
      sources: SourceCard[];
      total_available?: number;
      warnings?: string[];
   }> => {
      const result = (await mcpClient.callTool({
         name: "get_context",
         arguments: {
            search_targets: searchTargets,
            scopes: [
               {
                  environment: ENVIRONMENT_NAME,
                  package: PACKAGE_NAME,
                  ...scope,
               },
            ],
         },
      })) as { content: Array<{ resource?: { text?: string } }> };
      const text = result.content?.[0]?.resource?.text;
      if (!text) throw new Error("get_context returned no resource text");
      return JSON.parse(text) as {
         sources: SourceCard[];
         total_available?: number;
         warnings?: string[];
      };
   };

   it("names each join's target by its own card, in every file the source resolves in", async () => {
      const { sources } = await getContext([{ target_type: "source" }]);
      const listed = new Set(
         sources.map(({ source_info: { resource_id: id } }) =>
            [id.model_path, id.source].join("#"),
         ),
      );
      const cards = sources.filter(
         (c) => c.source_info.resource_id.source === "order_items",
      );
      expect(cards.length).toBeGreaterThan(1);
      for (const { source_info } of cards) {
         const targets = source_info.joins.map((j) =>
            [j.target_model_path, j.target_source].join("#"),
         );
         expect(targets).toContain("storefront.malloy#products");
         expect(targets.filter((target) => !listed.has(target))).toEqual([]);
      }
   });

   it("returns the scoped source's own entities, not just the source row", async () => {
      const { sources } = await getContext(FIELD_TARGETS, {
         source: "products",
      });

      // A drill-down names a source, not a file, and `products` resolves in
      // storefront.malloy and in the two files importing it — so it comes back
      // once per resolving path, each card carrying a model_path that actually
      // compiles it. Pinned as "every card is products, paths are distinct"
      // rather than as a count, so adding a file that imports the model does
      // not break the test.
      expect(sources.length).toBeGreaterThan(0);
      const paths = sources.map((c) => c.source_info.resource_id.model_path);
      expect(new Set(paths).size).toBe(paths.length);
      expect(
         sources.every((c) => c.source_info.resource_id.source === "products"),
      ).toBe(true);

      // Every card is the same source, so every card carries its docs and its
      // entities: a caller that picks any one of them is equally served.
      for (const card of sources) {
         expect(card.source_info.docs).toContain("Catalog of products");

         // The regression this pins: an empty card meant an agent following
         // the documented drill-down could never learn a source's fields.
         const entities = card.entities ?? [];
         expect(entities.length).toBeGreaterThan(0);

         // The declared measure comes back, carrying the #(doc) from the model
         // — proof this reached real annotations and not a fixture's.
         const measure = entities.find((e) => e.name === "product_count");
         expect(measure?.entity_type).toBe("measure");
         expect(measure?.description).toBe("Distinct products");

         // A neighbouring source's entities stay out.
         expect(entities.some((e) => e.name === "customer_count")).toBe(false);
      }
   });

   it("surfaces a source's views", async () => {
      const { sources } = await getContext([{ target_type: "view" }], {
         source: "order_items",
      });
      const views = (sources[0].entities ?? [])
         .filter((e) => e.entity_type === "view")
         .map((e) => e.name);
      // Declared in storefront.malloy on order_items.
      expect(views).toContain("top_products");
      expect(views).toContain("business_overview");
   });

   it("without a source scope the same package still lists sources only", async () => {
      const { sources } = await getContext([{ target_type: "source" }]);
      expect(sources.length).toBeGreaterThan(0);
      // An overview names sources; nothing nests under them.
      expect(sources.every((c) => c.entities === undefined)).toBe(true);
      expect(sources.map((c) => c.source_info.resource_id.source)).toContain(
         "products",
      );
   });

   it("an unknown source scope returns nothing rather than everything", async () => {
      const { sources, total_available, warnings } = await getContext(
         FIELD_TARGETS,
         { source: "not_a_source" },
      );
      expect(sources).toEqual([]);
      expect(total_available).toBe(0);
      // The payload has to be silent too, not merely empty. This assertion
      // is here because its absence is what let a real defect through: the
      // response carried "Returned -1 of 0 matching entities", a negative
      // count offering a remedy for a truncation that never happened, and
      // the two assertions above passed over it without noticing.
      expect(warnings).toBeUndefined();
   });
});
