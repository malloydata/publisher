// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The load-finding contract the hosted service builds against
 * (docs/schema-drift.md, section 2): a finding's `id` from a known input,
 * and a real tolerant load's response and `/status` `degraded` entry, each
 * checked against api-doc.yaml and kept as a committed fixture
 * (testdata/load_findings_contract.json) a service test can read. Regenerate
 * the fixture with `UPDATE_GOLDEN=1 bun test src/load_findings_contract.spec.ts`.
 */
import { afterAll, describe, expect, it } from "bun:test";
import { createHash } from "crypto";
import { readFileSync, writeFileSync } from "fs";
import { resolve } from "path";
import { degradedEntry } from "./service/environment_store";
import { loadFindingId } from "./service/load_findings";
import { Package } from "./service/package";
import {
   duckdbMalloyConfig,
   writeTempPackage,
} from "./test_helpers/temp_package";

const REPO_ROOT = resolve(import.meta.dir, "../../..");
const GOLDEN = resolve(import.meta.dir, "testdata/load_findings_contract.json");

type Schema = {
   $ref?: string;
   type?: string;
   enum?: unknown[];
   required?: string[];
   properties?: Record<string, Schema>;
   items?: Schema;
   additionalProperties?: boolean;
};

const schemas = (
   Bun.YAML.parse(readFileSync(resolve(REPO_ROOT, "api-doc.yaml"), "utf8")) as {
      components: { schemas: Record<string, Schema> };
   }
).components.schemas;

/**
 * Every way `value` breaks `schema` (types, enums, required members, and no
 * member the schema does not declare), as JSON paths. Enough of JSON Schema
 * for these components, which use no combinators.
 */
function violations(value: unknown, schema: Schema, at = "$"): string[] {
   if (schema.$ref) {
      return violations(
         value,
         schemas[schema.$ref.replace("#/components/schemas/", "")],
         at,
      );
   }
   if (schema.enum && !schema.enum.includes(value)) {
      return [`${at}: ${JSON.stringify(value)} is not one of ${schema.enum}`];
   }
   const kind = Array.isArray(value) ? "array" : typeof value;
   const expected =
      schema.type === "integer" ? "number" : (schema.type ?? kind);
   if (expected !== kind)
      return [`${at}: expected ${schema.type}, got ${kind}`];
   if (schema.type === "integer" && !Number.isInteger(value)) {
      return [`${at}: not an integer`];
   }
   if (kind === "array") {
      return (value as unknown[]).flatMap((item, i) =>
         schema.items ? violations(item, schema.items, `${at}[${i}]`) : [],
      );
   }
   if (kind !== "object" || !schema.properties) return [];
   const object = value as Record<string, unknown>;
   return [
      ...(schema.required ?? [])
         .filter((key) => !(key in object))
         .map((key) => `${at}.${key}: missing`),
      ...Object.entries(object).flatMap(([key, member]) =>
         schema.properties![key]
            ? violations(member, schema.properties![key], `${at}.${key}`)
            : [`${at}.${key}: not in the schema`],
      ),
   ];
}

describe("a load finding's id", () => {
   it("is the first 16 hex of the SHA-256 of the design's eleven-element array, from a known input", () => {
      const array = [
         "prod",
         "sales",
         "1.4.0",
         "source",
         "load-compile-failed",
         "orders",
         "orders.malloy",
         8,
         0,
         null,
         null,
      ];
      const serialized = JSON.stringify(array);
      expect(serialized).toBe(
         '["prod","sales","1.4.0","source","load-compile-failed","orders","orders.malloy",8,0,null,null]',
      );
      expect(
         createHash("sha256").update(serialized).digest("hex").slice(0, 16),
      ).toBe("3f8966d3fcfcbad3");
      expect(
         loadFindingId({
            environment: "prod",
            package: "sales",
            versionId: "1.4.0",
            scope: "source",
            code: "load-compile-failed",
            subject: "orders",
            location: {
               file: "orders.malloy",
               line: 8,
               character: 0,
               sourceName: "orders",
            },
         }),
      ).toBe("3f8966d3fcfcbad3");
   });

   it("writes non-ASCII as itself and puts a connection finding's connection last", () => {
      // Python: json.dumps(a, ensure_ascii=False, separators=(",", ":")).
      expect(
         loadFindingId({
            environment: "prod",
            package: "ventes",
            versionId: "1.4.0",
            scope: "source",
            code: "load-connection-unavailable",
            subject: "commandes_été",
            location: {
               file: "été.malloy",
               line: 2,
               character: 0,
               sourceName: "commandes_été",
            },
            connection: "entrepôt",
         }),
      ).toBe("5113872f779d4a50");
      expect(
         loadFindingId({
            environment: "prod",
            package: "sales",
            versionId: "1.4.0",
            scope: "package",
            code: "load-nothing-servable",
            subject: "sales",
         }),
      ).toBe("f5d98c4db0c91bfb");
   });
});

describe("a tolerant load's response and /status degraded entry", () => {
   const { dir, cleanup } = writeTempPackage(
      {
         // Accepted with `discount`; the column is dropped below.
         "data/orders.csv": "id,region,discount\n1,x,0.1\n",
         "orders.malloy": [
            "source: orders is duckdb.table('data/orders.csv') extend {",
            "  dimension: d is discount",
            "}",
            "source: regional is orders extend {}",
            "source: fine is duckdb.table('data/orders.csv')",
            "",
         ].join("\n"),
      },
      { name: "sales" },
   );
   const { malloyConfig, duckdb } = duckdbMalloyConfig();
   let accepted: Package | undefined;
   let pkg: Package | undefined;
   afterAll(async () => {
      await accepted?.releaseConnections();
      await pkg?.releaseConnections();
      await duckdb.close();
      cleanup();
   });

   it("match api-doc.yaml and the committed fixture", async () => {
      accepted = await Package.create(
         "prod",
         "sales",
         dir,
         malloyConfig,
         false,
         { versionId: "1.4.0", tolerant: "origin" },
      );
      const columnRecord = await accepted.getReadColumnRecord();
      writeFileSync(resolve(dir, "data/orders.csv"), "id,region\n1,x\n");
      pkg = await Package.create("prod", "sales", dir, malloyConfig, false, {
         versionId: "1.4.0",
         tolerant: "origin",
         columnRecord,
      });
      // `detectedAt` is this process's time; the fixture fixes it.
      const fixed = (pkg.getPackageMetadata().findings ?? []).map((f) => ({
         ...f,
         detectedAt: "2026-12-08T14:02:11.000Z",
      }));
      const loadResponse = { findings: fixed };
      const degraded = degradedEntry("prod", {
         packageName: "sales",
         versionId: "1.4.0",
         findings: fixed,
      });
      for (const finding of fixed) {
         expect(
            violations(finding, { $ref: "#/components/schemas/LoadFinding" }),
         ).toEqual([]);
      }
      expect(
         violations(degraded, { $ref: "#/components/schemas/DegradedPackage" }),
      ).toEqual([]);
      // The check itself refuses what the schema does not declare.
      expect(
         violations(
            { ...fixed[0], extra: 1 },
            { $ref: "#/components/schemas/LoadFinding" },
         ),
      ).toEqual(["$.extra: not in the schema"]);
      const rendered = `${JSON.stringify({ loadResponse, degraded }, null, 2)}\n`;
      if (process.env.UPDATE_GOLDEN === "1") writeFileSync(GOLDEN, rendered);
      expect(rendered).toBe(readFileSync(GOLDEN, "utf8"));
   });
});
