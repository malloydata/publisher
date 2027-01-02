// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every field an error body can carry is marked for its reader. A field with
 * no `x-audience` is public, and a router strips only `x-audience: host`, so
 * an unmarked error field reaches the gateway's customers by default. This
 * lint makes that a decision rather than an accident: every property
 * reachable from a 4xx, 5xx or `default` response's schema, through `$ref`,
 * `allOf`/`oneOf`/`anyOf`, `items` and `additionalProperties`, carries a mark
 * (`[host, public]` or `host`; role_guard_audience.spec.ts checks the
 * spelling). A `details` property whose description names the component
 * schemas it takes per reason (v1's `Error.details`) reaches those
 * components too.
 */

import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";

const REPO_ROOT = resolve(import.meta.dir, "../../../..");

type Schema = Record<string, unknown>;
type Spec = {
   paths: Record<string, Record<string, unknown>>;
   components?: { schemas?: Record<string, Schema> };
};

const ERROR_STATUS = /^([45]\d\d|[45]XX|default)$/;

function resolveRef(spec: Spec, ref: string): Schema | undefined {
   return ref
      .slice(2)
      .split("/")
      .reduce<unknown>(
         (node, key) => (node as Record<string, unknown> | undefined)?.[key],
         spec,
      ) as Schema | undefined;
}

/** The component schemas a `details` description names in backticks. */
function detailsComponents(spec: Spec, description: unknown): string[] {
   if (typeof description !== "string") return [];
   return [...description.matchAll(/`(\w+)`/g)]
      .map((match) => match[1])
      .filter((name) => spec.components?.schemas?.[name]);
}

/**
 * Every property reachable from an error response, named
 * `<Schema>.<property>[.<nested>]` (or, inline in a response,
 * `<METHOD> <path> <status>.<property>`), with its `x-audience` value. A
 * component schema is walked once, however many responses reach it.
 */
function errorFields(spec: Spec): Array<{ field: string; audience: unknown }> {
   const fields: Array<{ field: string; audience: unknown }> = [];
   const walked = new Set<string>();

   const walk = (node: unknown, at: string): void => {
      if (!node || typeof node !== "object") return;
      const schema = node as Schema;
      if (typeof schema.$ref === "string") {
         if (walked.has(schema.$ref)) return;
         walked.add(schema.$ref);
         walk(
            resolveRef(spec, schema.$ref),
            schema.$ref.split("/").pop() as string,
         );
         return;
      }
      for (const combinator of ["allOf", "oneOf", "anyOf"]) {
         const branches = schema[combinator];
         if (Array.isArray(branches)) {
            for (const branch of branches) walk(branch, at);
         }
      }
      walk(schema.items, `${at}[]`);
      walk(schema.additionalProperties, `${at}{}`);
      const properties = (schema.properties ?? {}) as Record<string, Schema>;
      for (const [name, property] of Object.entries(properties)) {
         const field = `${at}.${name}`;
         fields.push({ field, audience: property?.["x-audience"] });
         walk(property, field);
         if (name === "details") {
            for (const component of detailsComponents(
               spec,
               property?.description,
            )) {
               walk({ $ref: `#/components/schemas/${component}` }, component);
            }
         }
      }
   };

   for (const [path, item] of Object.entries(spec.paths)) {
      for (const [verb, operation] of Object.entries(item ?? {})) {
         const responses = (operation as { responses?: Record<string, Schema> })
            ?.responses;
         if (!responses) continue;
         for (const [status, declared] of Object.entries(responses)) {
            if (!ERROR_STATUS.test(status)) continue;
            const response =
               typeof declared.$ref === "string"
                  ? resolveRef(spec, declared.$ref)
                  : declared;
            const content = (response?.content ?? {}) as Record<
               string,
               { schema?: unknown }
            >;
            for (const media of Object.values(content)) {
               walk(media.schema, `${verb.toUpperCase()} ${path} ${status}`);
            }
         }
      }
   }
   return fields;
}

/** The error fields with no `x-audience`, by name. */
function unmarkedErrorFields(spec: Spec): string[] {
   return errorFields(spec)
      .filter(({ audience }) => audience === undefined)
      .map(({ field }) => field);
}

function readSpec(file: string): Spec {
   return parse(readFileSync(resolve(REPO_ROOT, file), "utf8")) as Spec;
}

describe("x-audience on every error field", () => {
   it.each(["api-doc.yaml", "api-doc.v1.yaml"])(
      "%s marks every field an error body can carry",
      (file) => {
         const spec = readSpec(file);
         expect(errorFields(spec).length).toBeGreaterThan(0);
         expect(unmarkedErrorFields(spec)).toEqual([]);
      },
   );

   it("keeps a version's missing inputs from the gateway's customers", () => {
      const schemas = readSpec("api-doc.yaml").components!.schemas!;
      const audienceOf = (schema: string, property: string) =>
         (schemas[schema].properties as Record<string, Schema>)[property][
            "x-audience"
         ];
      for (const [schema, property] of [
         ["Package", "missingInputs"],
         ["Error", "missingInputs"],
         ["MissingInput", "connectionName"],
         ["MissingInput", "handle"],
         ["MissingInput", "reason"],
      ]) {
         expect([schema, property, audienceOf(schema, property)]).toEqual([
            schema,
            property,
            "host",
         ]);
      }
   });

   it("reaches v1's per-reason details components through Error.details", () => {
      const fields = errorFields(readSpec("api-doc.v1.yaml")).map(
         ({ field }) => field,
      );
      expect(fields).toContain("Error.details");
      expect(fields).toContain("CompileErrorDetails.problems");
      expect(fields).toContain("ExtractUnavailableDetails.target");
      expect(fields).toContain("TableInUseDetails.heldBy.via");
   });

   it("names an unmarked field however it is reached", () => {
      const ref = (name: string) => ({ $ref: `#/components/schemas/${name}` });
      const marked = { "x-audience": ["host", "public"], type: "string" };
      const spec: Spec = {
         paths: {
            "/things": {
               get: {
                  responses: {
                     "200": {
                        content: { "application/json": { schema: ref("Ok") } },
                     },
                     "404": { $ref: "#/components/responses/NotFound" },
                     "503": {
                        content: {
                           "application/json": {
                              schema: {
                                 type: "object",
                                 properties: { error: { type: "string" } },
                              },
                           },
                        },
                     },
                  },
               },
            },
         },
         components: {
            responses: {
               NotFound: {
                  content: { "application/json": { schema: ref("Error") } },
               },
            },
            schemas: {
               Ok: {
                  type: "object",
                  properties: { unmarked: { type: "string" } },
               },
               Error: {
                  allOf: [
                     ref("Base"),
                     {
                        type: "object",
                        properties: {
                           message: marked,
                           findings: {
                              "x-audience": "host",
                              type: "array",
                              items: ref("Finding"),
                           },
                           details: {
                              ...marked,
                              type: "object",
                              description: "`NOT_FOUND`: `GoneDetails`.",
                           },
                        },
                     },
                  ],
               },
               Base: {
                  type: "object",
                  properties: {
                     code: marked,
                     pool: {
                        "x-audience": "host",
                        type: "object",
                        properties: { cap: { type: "integer" } },
                     },
                  },
               },
               Finding: {
                  oneOf: [
                     {
                        type: "object",
                        properties: { why: { type: "string" } },
                     },
                  ],
               },
               GoneDetails: {
                  type: "object",
                  properties: { since: { type: "string" } },
               },
            } as Record<string, Schema>,
         },
      } as unknown as Spec;
      expect(unmarkedErrorFields(spec).sort()).toEqual(
         [
            "Base.pool.cap",
            "Finding.why",
            "GET /things 503.error",
            "GoneDetails.since",
         ].sort(),
      );
   });
});
