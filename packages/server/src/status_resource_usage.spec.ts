// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";
import { ResourceSampler } from "./service/server_root/resource_sampler";
import {
   bootDomainServer,
   type DomainServer,
} from "./test_helpers/domain_harness";

/**
 * `/status` `resourceUsage`: absent until the sampler's first tick, then the
 * block it stored, on both the snapshot body and the listings reference, and
 * well-formed against api-doc.yaml's `ResourceUsage`.
 */

type Schema = {
   $ref?: string;
   type?: string;
   required?: string[];
   properties?: Record<string, Schema>;
   items?: Schema;
   enum?: unknown[];
};

const apiDoc = parse(
   readFileSync(resolve(import.meta.dir, "../../../api-doc.yaml"), "utf8"),
) as { components: { schemas: Record<string, Schema> } };
const schemas = apiDoc.components.schemas;

/** The problems with `value` against the subset of JSON Schema `ResourceUsage` uses. */
function check(value: unknown, schema: Schema, at = "$"): string[] {
   if (schema.$ref) {
      return check(value, schemas[schema.$ref.split("/").pop()!], at);
   }
   const problems: string[] = [];
   if (schema.enum && !schema.enum.includes(value)) {
      problems.push(`${at}: ${String(value)} not in enum`);
   }
   switch (schema.type) {
      case "object": {
         if (typeof value !== "object" || value === null) {
            return [`${at}: not an object`];
         }
         const record = value as Record<string, unknown>;
         for (const key of schema.required ?? []) {
            if (!(key in record)) problems.push(`${at}.${key}: missing`);
         }
         for (const [key, v] of Object.entries(record)) {
            const property = schema.properties?.[key];
            if (!property) problems.push(`${at}.${key}: not in the schema`);
            else problems.push(...check(v, property, `${at}.${key}`));
         }
         break;
      }
      case "array":
         if (!Array.isArray(value)) return [`${at}: not an array`];
         value.forEach((v, i) =>
            problems.push(...check(v, schema.items!, `${at}[${i}]`)),
         );
         break;
      case "integer":
         if (!Number.isSafeInteger(value))
            problems.push(`${at}: not an integer`);
         break;
      case "number":
         if (typeof value !== "number" || !Number.isFinite(value)) {
            problems.push(`${at}: not a number`);
         }
         break;
      case "string":
         if (typeof value !== "string") problems.push(`${at}: not a string`);
         break;
   }
   return problems;
}

let server: DomainServer;
let now = 0;

beforeAll(async () => {
   server = await bootDomainServer([{ name: "dev", packages: ["a"] }]);
}, 60_000);

afterAll(async () => {
   server?.store.setResourceSampler(null);
   await server?.close();
});

describe("/status resourceUsage", () => {
   it("is declared on ServerStatus", () => {
      expect(schemas.ServerStatus.properties?.resourceUsage?.$ref).toBe(
         "#/components/schemas/ResourceUsage",
      );
   });

   it("is absent with no sampler, and before the first tick", async () => {
      expect((await server.store.getStatus()).resourceUsage).toBeUndefined();
      const sampler = new ResourceSampler(6_400, { now: () => now });
      server.store.setResourceSampler(sampler);
      expect((await server.store.getStatus()).resourceUsage).toBeUndefined();
   });

   it("is the sampler's stored block after a tick, and well-formed", async () => {
      const sampler = new ResourceSampler(6_400, { now: () => now });
      server.store.setResourceSampler(sampler);
      now += 5_000;
      sampler.sample();
      const status = await server.store.getStatus();
      expect(status.resourceUsage).toBe(sampler.current()!);
      expect(check(status.resourceUsage, schemas.ResourceUsage)).toEqual([]);
      expect(status.resourceUsage!.memory.highWaterBytes).toBe(6_400);
      expect(
         status.resourceUsage!.memory.windows.map((w) => w.seconds),
      ).toEqual([60, 600, 3600]);
      // Survives the wire as JSON.
      expect(
         check(
            JSON.parse(JSON.stringify(status)).resourceUsage,
            schemas.ResourceUsage,
         ),
      ).toEqual([]);
   });

   it("leaves out highWaterBytes without the governor", async () => {
      const sampler = new ResourceSampler(undefined, { now: () => now });
      server.store.setResourceSampler(sampler);
      now += 5_000;
      sampler.sample();
      const usage = (await server.store.getStatus()).resourceUsage!;
      expect(check(usage, schemas.ResourceUsage)).toEqual([]);
      expect("highWaterBytes" in usage.memory).toBe(false);
   });

   it("is the same block on the listings reference", async () => {
      const snapshot = await server.store.getStatus();
      const listings = await server.store.computeStatusFromListings();
      expect(listings.resourceUsage).toBe(snapshot.resourceUsage!);
   });
});
