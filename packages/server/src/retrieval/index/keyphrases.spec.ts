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
import { docKeyphrase, keyphraseNodes, resolveKeyphrases } from "./keyphrases";

const SALES = "measure:orders@shop.malloy:sales";
const FULFILLED = "dimension:orders@shop.malloy:is_fulfilled";
const SALES_DOC = "Order amount in dollars. Exclude test orders when summing.";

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

   it("sends every field with a long doc or none to the model, with the hosted prompt's inputs", async () => {
      const catalog = await catalogOf();
      const chat = keyphraseChat();
      const { keyphrases, report } = await resolve(catalog, chat);

      expect(keyphrases.get(FULFILLED)).toBe("The order has shipped.");
      expect(keyphrases.get(SALES)).toBe("kp sales.");
      // The chat client adds its JSON-only line after the hosted system text.
      expect(chat.systems.every((s) => s?.startsWith(KEYPHRASE_SYSTEM))).toBe(
         true,
      );
      // Every field has one; a source has none.
      expect(report.fields).toBe(keyphraseNodes(catalog).length);
      expect(
         [...keyphrases.keys()].every((k) => !k.startsWith("source:")),
      ).toBe(true);
      expect(
         report.fromDoc + report.fromJoined + report.written + report.fallback,
      ).toBe(report.fields);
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

   it("gives a field reached through a join the keyphrase of the field it reaches", async () => {
      const long =
         "A doc long enough that the model writes this field's keyphrase.";
      const field = (over: Partial<CatalogNode>): CatalogNode =>
         ({
            kind: "dimension",
            modelPaths: ["m.malloy"],
            doc: long,
            dependsOn: [],
            uses: [],
            indexed: false,
            entities: [],
            ...over,
         }) as CatalogNode;
      const original = field({
         key: "dimension:customers@m.malloy:state",
         name: "state",
         source: "customers",
         sourceKey: "customers@m.malloy",
      });
      const copy = field({
         key: "dimension:orders@m.malloy:customer.state",
         name: "customer.state",
         source: "orders",
         sourceKey: "orders@m.malloy",
         joinPath: "customer",
         joinedSourceKey: "customers@m.malloy",
         fieldPath: ["customer", "state"],
      });
      const catalog = {
         nodes: new Map([
            [original.key, original],
            [copy.key, copy],
         ]),
      } as unknown as Catalog;
      const chat = keyphraseChat();
      const { keyphrases, report } = await resolve(catalog, chat);
      expect(chat.prompts).toHaveLength(1);
      expect(keyphrases.get(copy.key)).toBe("kp state.");
      expect(keyphrases.get(original.key)).toBe("kp state.");
      expect(report.fromJoined).toBe(1);
   });

   it("gives a record member reached through a join the keyphrase of that member, not of a top-level field with the same leaf", async () => {
      const long =
         "A doc long enough that the model writes this field's keyphrase.";
      const field = (over: Partial<CatalogNode>): CatalogNode =>
         ({
            kind: "dimension",
            modelPaths: ["m.malloy"],
            doc: long,
            dependsOn: [],
            uses: [],
            indexed: false,
            entities: [],
            source: "customers",
            sourceKey: "customers@m.malloy",
            ...over,
         }) as CatalogNode;
      const topLevel = field({
         key: "dimension:customers@m.malloy:state",
         name: "state",
         doc: "Billing state, written out in full for every customer here.",
      });
      const member = field({
         key: "dimension:customers@m.malloy:home.state",
         name: "home.state",
      });
      const copy = field({
         key: "dimension:orders@m.malloy:customer.home.state",
         name: "customer.home.state",
         source: "orders",
         sourceKey: "orders@m.malloy",
         joinPath: "customer",
         joinedSourceKey: "customers@m.malloy",
         fieldPath: ["customer", "home", "state"],
      });
      const catalog = {
         nodes: new Map([topLevel, member, copy].map((n) => [n.key, n])),
      } as unknown as Catalog;
      const { keyphrases } = await resolve(catalog, keyphraseChat());
      expect(keyphrases.get(copy.key)).toBe("kp home.state.");
      expect(keyphrases.get(topLevel.key)).toBe("kp state.");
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
      expect(resolved.keyphrases.get(SALES)).toBe(SALES_DOC);
      expect(resolved.report.written).toBe(
         resolved.report.fields -
            resolved.report.fromDoc -
            resolved.report.fromJoined -
            2,
      );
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

   it("falls back to the doc, or the name in words, when the model fails, and says why", async () => {
      const failing = scriptedChat(() => {
         throw new Error("rate limited");
      });
      const { keyphrases, report } = await resolve(
         await catalogOf(),
         failing as unknown as ReturnType<typeof keyphraseChat>,
      );
      expect(report.failure).toContain("rate limited");
      expect(report.written).toBe(0);
      expect(report.fallback).toBeGreaterThan(0);
      expect(keyphrases.get(SALES)).toBe(SALES_DOC);
      expect(
         keyphrases.get("dimension:orders@shop.malloy:customer_email"),
      ).toBe("customer email");
   });

   it("falls back with no LLM, and stores nothing", async () => {
      const { keyphrases, report } = await resolve(await catalogOf());
      expect(report.skipped).toBe("no LLM is configured");
      expect(report.written).toBe(0);
      expect(keyphrases.get(SALES)).toBe(SALES_DOC);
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
});
