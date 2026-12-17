// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { createCatalogTables } from "../../storage/duckdb/schema";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import {
   compilePerSourceFixture,
   openTempDb,
   PER_SOURCE_FILES,
} from "../../test_helpers/per_source_fixture";
import { scriptedChat } from "../../test_helpers/get_context_llm_harness";
import { SyncRequestBudget } from "../llm/llm_calls";
import { KEYPHRASE_SYSTEM } from "../llm/prompts/keyphrase";
import {
   buildCatalog,
   catalogInputOf,
   type Catalog,
   type CatalogNode,
} from "../model/catalog";
import {
   docKeyphrase,
   keyphraseNodes,
   resolveKeyphrases,
   touchAndPrune,
} from "./keyphrases";

const SALES = "measure:orders@shop.malloy:sales";
const FULFILLED = "dimension:orders@shop.malloy:is_fulfilled";
const SALES_DOC = "Order amount in dollars. Exclude test orders when summing.";
/** What a field with no model keyphrase is searched by: its doc's first sentence. */
const SALES_FALLBACK = "Order amount in dollars.";

async function catalogOf(files = PER_SOURCE_FILES): Promise<Catalog> {
   const { pkgIndex } = await compilePerSourceFixture(files);
   return buildCatalog({
      ...(await catalogInputOf(pkgIndex)),
      unservedCopies: 3,
   });
}

/** The reply a scripted model gives: "kp <field name>." */
function keyphraseChat() {
   return scriptedChat((prompt) => {
      const name = /^Field name: (.*)$/m.exec(prompt)?.[1];
      return JSON.stringify({ keyphrase: `kp ${name}.` });
   });
}

/** The prompt sent for a field, by its name. */
function promptFor(prompts: readonly string[], name: string) {
   return prompts.find((p) => p.includes(`\nField name: ${name}\n`));
}

describe("field keyphrases", () => {
   let db: DuckDBConnection;
   let close: () => Promise<void>;
   beforeEach(async () => {
      ({ db, close } = await openTempDb(createCatalogTables));
   });
   afterEach(async () => close());

   const resolve = (
      catalog: Catalog,
      chat?: ReturnType<typeof keyphraseChat>,
      shouldStop?: () => boolean,
   ) =>
      resolveKeyphrases({
         catalog,
         db,
         environmentName: "env",
         packageName: "fixture",
         ...(chat
            ? {
                 llm: {
                    chat: chat.model,
                    concurrency: 2,
                    budget: new SyncRequestBudget(1_000),
                 },
              }
            : {}),
         ...(shouldStop ? { shouldStop } : {}),
      });

   it("uses a doc of at most 8 words as written, or 12 for a view", () => {
      const node = (kind: string, words: number) =>
         ({
            kind,
            doc: Array.from({ length: words }, (_, i) => `w${i}`).join(" "),
         }) as unknown as CatalogNode;
      expect(docKeyphrase(node("measure", 8))).toBe("w0 w1 w2 w3 w4 w5 w6 w7");
      expect(docKeyphrase(node("measure", 9))).toBeUndefined();
      expect(docKeyphrase(node("view", 12))).toBeDefined();
      expect(docKeyphrase(node("view", 13))).toBeUndefined();
      expect(docKeyphrase(node("dimension", 0))).toBeUndefined();
   });

   it("sends every field with a long doc or none to the model, with the prompt's inputs", async () => {
      const catalog = await catalogOf();
      const chat = keyphraseChat();
      const { keyphrases, report } = await resolve(catalog, chat);

      expect(keyphrases.get(FULFILLED)).toBe("The order has shipped.");
      expect(keyphrases.get(SALES)).toBe("kp sales.");
      // The chat client adds its JSON-only line after the keyphrase system text.
      expect(chat.systems.every((s) => s?.startsWith(KEYPHRASE_SYSTEM))).toBe(
         true,
      );
      // Every field has one; a source has none.
      expect(report.fields).toBe(keyphraseNodes(catalog).length);
      expect(
         [...keyphrases.keys()].every((k) => !k.startsWith("source:")),
      ).toBe(true);
      expect(report.fromDoc + report.written + report.fallback).toBe(
         report.fields,
      );
      expect(report.fallback).toBe(0);

      const sales = promptFor(chat.prompts, "sales")!;
      expect(sales).toContain(
         'You are given a single field from the Malloy source "orders".',
      );
      expect(sales).toContain("Field type: measure");
      expect(sales).toContain(`Description: ${SALES_DOC}`);
      expect(sales).toContain("Model file path: shop.malloy");
      expect(sales).toContain("amount.sum()");
      // The other fields of its own source, by name, grouped by kind.
      const schema = JSON.parse(
         /Sibling fields \(schema context\):\n(.*)\n/.exec(sales)![1]!,
      ) as Record<string, string[]>;
      expect(Object.keys(schema)).toEqual([
         "Columns",
         "Dimensions",
         "Measures",
         "Views",
         "Joins",
      ]);
      expect(schema.Measures).toContain("sales");
      expect(schema.Dimensions).toContain("is_fulfilled");
      expect(schema.Views).toContain("fulfilled_sales");
      // A raw column has no code, and says so.
      expect(promptFor(chat.prompts, "amount")).toContain(
         "No code, this is a raw database column",
      );
   });

   it("lets one field's unusable reply fall back alone, and still sends the rest", async () => {
      // `sales` always gets a reply with no keyphrase, the repair included.
      const chat = scriptedChat((prompt) => {
         const name = /^Field name: (.*)$/m.exec(prompt)?.[1];
         if (name === undefined || name === "sales") return "{}";
         return JSON.stringify({ keyphrase: `kp ${name}.` });
      });
      const resolved = await resolve(
         await catalogOf(),
         chat as unknown as ReturnType<typeof keyphraseChat>,
      );
      expect(resolved.report.failure).toContain("did not return usable JSON");
      // Both copies of sales (orders, orders_public) fall back; nothing else.
      expect(resolved.report.fallback).toBe(2);
      expect(resolved.keyphrases.get(SALES)).toBe(SALES_FALLBACK);
      expect(resolved.report.written).toBe(
         resolved.report.fields - resolved.report.fromDoc - 2,
      );
      // One bad reply is the field's own problem: a later build need not run.
      expect(resolved.incomplete).toBe(false);
   });

   it("reuses a stored keyphrase until its inputs change, and finds it again when an edit is put back", async () => {
      const first = keyphraseChat();
      const before = await resolve(await catalogOf(), first);
      expect(before.report.written).toBeGreaterThan(0);

      const again = keyphraseChat();
      const rebuilt = await resolve(await catalogOf(), again);
      expect(again.prompts).toHaveLength(0);
      expect(rebuilt.report.reused).toBe(before.report.written);
      expect(rebuilt.keyphrases).toEqual(before.keyphrases);

      // One doc edited: only that field is sent again, once on `orders` and
      // once on `orders_public`, which extends it. The other fields' prompts
      // name it but not its doc, so they are unchanged.
      const edited = {
         ...PER_SOURCE_FILES,
         "shop.malloy": PER_SOURCE_FILES["shop.malloy"]!.replace(
            SALES_DOC,
            "Order amount in dollars, before refunds and before tax.",
         ),
      };
      const afterEdit = keyphraseChat();
      await resolve(await catalogOf(edited), afterEdit);
      expect(afterEdit.prompts).toHaveLength(2);
      for (const prompt of afterEdit.prompts) {
         expect(prompt).toContain("\nField name: sales\n");
      }

      // The edit put back: the keyphrase written before it is found.
      const undone = keyphraseChat();
      const back = await resolve(await catalogOf(), undone);
      expect(undone.prompts).toHaveLength(0);
      expect(back.keyphrases).toEqual(before.keyphrases);
   });

   it("falls back to the doc's first sentence, or the name in words, when the provider fails, says why, and asks for a later build", async () => {
      const failing = scriptedChat(() => {
         throw new Error("rate limited");
      });
      const { keyphrases, report, incomplete } = await resolve(
         await catalogOf(),
         failing as unknown as ReturnType<typeof keyphraseChat>,
      );
      expect(report.failure).toContain("rate limited");
      expect(report.written).toBe(0);
      expect(report.fallback).toBeGreaterThan(0);
      expect(incomplete).toBe(true);
      // The rule sentence after the first is not searched.
      expect(keyphrases.get(SALES)).toBe(SALES_FALLBACK);
      expect(
         keyphrases.get("dimension:orders@shop.malloy:customer_email"),
      ).toBe("customer email");
   });

   it("falls back with no LLM, and stores nothing", async () => {
      const { keyphrases, report, incomplete } = await resolve(
         await catalogOf(),
      );
      expect(report.skipped).toBe("no LLM is configured");
      expect(report.written).toBe(0);
      expect(incomplete).toBe(false);
      expect(keyphrases.get(SALES)).toBe(SALES_FALLBACK);
      const rows = await db.all("SELECT 1 FROM field_keyphrases");
      expect(rows).toHaveLength(0);
   });

   it("stores nothing once its build is stopping", async () => {
      let stopping = false;
      const chat = scriptedChat((prompt) => {
         stopping = true;
         const name = /^Field name: (.*)$/m.exec(prompt)?.[1];
         return JSON.stringify({ keyphrase: `kp ${name}.` });
      });
      await resolve(await catalogOf(), chat, () => stopping);
      expect(chat.prompts.length).toBeGreaterThan(0);
      const rows = await db.all("SELECT 1 FROM field_keyphrases");
      expect(rows).toHaveLength(0);
   });

   it("sends nothing again when a field is added to a source, though every prompt lists the source's fields", async () => {
      await resolve(await catalogOf(), keyphraseChat());
      const added = {
         ...PER_SOURCE_FILES,
         "shop.malloy": PER_SOURCE_FILES["shop.malloy"]!.replace(
            "  measure: net_sales",
            "  #(doc) The order's channel.\n  dimension: channel is status\n  measure: net_sales",
         ),
      };
      expect(added["shop.malloy"]).not.toBe(PER_SOURCE_FILES["shop.malloy"]);
      const after = keyphraseChat();
      const { report } = await resolve(await catalogOf(added), after);
      expect(after.prompts).toHaveLength(0);
      expect(report.written).toBe(0);
   });

   it("asks for a later build when the call budget runs out, but not when there was none to spend", async () => {
      const run = async (limit: number) => {
         const chat = keyphraseChat();
         return resolveKeyphrases({
            catalog: await catalogOf(),
            db,
            environmentName: "env",
            packageName: "fixture",
            llm: {
               chat: chat.model,
               concurrency: 1,
               budget: new SyncRequestBudget(limit),
            },
         });
      };
      const spent = await run(2);
      expect(spent.report.skipped).toBe("the per-sync LLM call limit ran out");
      expect(spent.incomplete).toBe(true);
      // No LLM key now: the key's arrival starts the next build, not a timer.
      const none = await run(0);
      expect(none.report.written).toBe(0);
      expect(none.incomplete).toBe(false);
   });

   it("keeps a reply it could not store, and serves it", async () => {
      const failingWrites = new Proxy(db, {
         get(target, prop, receiver) {
            if (prop === "run") {
               return async (sql: string, params?: unknown[]) => {
                  if (/INSERT INTO field_keyphrases/.test(sql))
                     throw new Error("disk full");
                  return target.run(sql, params as never);
               };
            }
            const value = Reflect.get(target, prop, receiver);
            return typeof value === "function" ? value.bind(target) : value;
         },
      });
      const chat = keyphraseChat();
      const { keyphrases, report, incomplete } = await resolveKeyphrases({
         catalog: await catalogOf(),
         db: failingWrites,
         environmentName: "env",
         packageName: "fixture",
         llm: {
            chat: chat.model,
            concurrency: 2,
            budget: new SyncRequestBudget(1_000),
         },
      });
      expect(keyphrases.get(SALES)).toBe("kp sales.");
      expect(report.failure).toBeUndefined();
      expect(report.fallback).toBe(0);
      expect(incomplete).toBe(false);
   });

   it("writes no keyphrase with a local model whose context cannot hold the prompt", async () => {
      const chat = keyphraseChat();
      const local = Object.create(chat.model, {
         provider: { value: "ollama" },
      }) as typeof chat.model;
      const { keyphrases, report } = await resolveKeyphrases({
         catalog: await catalogOf(),
         db,
         environmentName: "env",
         packageName: "fixture",
         llm: {
            chat: local,
            concurrency: 2,
            budget: new SyncRequestBudget(10),
         },
      });
      expect(chat.prompts).toHaveLength(0);
      expect(report.skipped).toContain("a local model's context");
      expect(keyphrases.get(SALES)).toBe(SALES_FALLBACK);
   });

   it("reuses a stored keyphrase only from the model that wrote it", async () => {
      await resolve(await catalogOf(), keyphraseChat());
      const other = keyphraseChat();
      const switched = Object.create(other.model, {
         model: { value: "another-model" },
      }) as typeof other.model;
      const { report } = await resolveKeyphrases({
         catalog: await catalogOf(),
         db,
         environmentName: "env",
         packageName: "fixture",
         llm: {
            chat: switched,
            concurrency: 2,
            budget: new SyncRequestBudget(1_000),
         },
      });
      expect(report.reused).toBe(0);
      expect(other.prompts.length).toBe(report.written);
      expect(report.written).toBeGreaterThan(0);
   });

   it("prunes only this package's rows that no build used for 30 days, and keeps the ones it reused", async () => {
      const now = new Date("2026-12-17T00:00:00Z");
      const old = "2026-10-01T00:00:00Z";
      const row = (pkg: string, hash: string) =>
         db.run(
            `INSERT INTO field_keyphrases VALUES ('env', ?, ?, 'm', 'kp', ?)`,
            [pkg, hash, old],
         );
      await row("fixture", "stale");
      await row("fixture", "reused");
      await row("other", "stale");
      await touchAndPrune(db, "env", "fixture", ["reused"], now);
      const left = await db.all<{ package_name: string; input_hash: string }>(
         "SELECT package_name, input_hash FROM field_keyphrases ORDER BY package_name, input_hash",
      );
      expect(left).toEqual([
         { package_name: "fixture", input_hash: "reused" },
         { package_name: "other", input_hash: "stale" },
      ]);
   });
});
