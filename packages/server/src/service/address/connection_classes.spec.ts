// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";
import {
   CONNECTION_CLASSES,
   type ClassTable,
   type FieldClass,
   isFieldClass,
   TYPE_CONFIG_FIELD,
} from "./connection_classes";
import { CONNECTION_DEFAULTS } from "./connection_defaults";

/**
 * Every field of the OpenAPI `Connection` schema, per connection type, has
 * exactly one class, and the table classes nothing the schema lacks. A new
 * field fails here until it is classed: deny by default holds at runtime
 * (the stored identity drops and logs it), and this spec makes the choice
 * explicit before it ships.
 */

const REPO_ROOT = resolve(import.meta.dir, "../../../../..");

type Schema = {
   $ref?: string;
   type?: string | string[];
   items?: Schema;
   properties?: Record<string, Schema>;
   allOf?: Schema[];
   oneOf?: Schema[];
   anyOf?: Schema[];
};

function schemasOf(file: string): Record<string, Schema> {
   return parse(readFileSync(resolve(REPO_ROOT, file), "utf8")).components
      .schemas as Record<string, Schema>;
}

/** The leaf field paths of `schema`, arrays of objects as `[]`. */
function schemaPaths(
   schemas: Record<string, Schema>,
   schema: Schema,
   prefix: string,
   out: Set<string>,
): void {
   const resolved = schema.$ref
      ? schemas[schema.$ref.split("/").pop() as string]
      : schema;
   for (const part of [
      ...(resolved.allOf ?? []),
      ...(resolved.oneOf ?? []),
      ...(resolved.anyOf ?? []),
   ]) {
      schemaPaths(schemas, part, prefix, out);
   }
   for (const [key, field] of Object.entries(resolved.properties ?? {})) {
      const at = prefix === "" ? key : `${prefix}.${key}`;
      const target = field.$ref
         ? schemas[field.$ref.split("/").pop() as string]
         : field;
      if (target.properties) {
         schemaPaths(schemas, field, at, out);
      } else if (field.items) {
         const item = field.items.$ref
            ? schemas[field.items.$ref.split("/").pop() as string]
            : field.items;
         if (item.properties) schemaPaths(schemas, field.items, `${at}[]`, out);
         else out.add(at);
      } else {
         out.add(at);
      }
   }
}

/** The class of `path` in `table`, or what is wrong with it. */
function classOf(table: ClassTable, path: string): FieldClass | string {
   let current: ClassTable = table;
   const segments = path.split(".");
   for (let i = 0; i < segments.length; i++) {
      const segment = segments[i].replace(/\[\]$/, "");
      const field = current[segment];
      if (field === undefined) return `unclassed`;
      if (isFieldClass(field)) {
         return i === segments.length - 1
            ? field
            : `classed whole at ${segments.slice(0, i + 1).join(".")}`;
      }
      current = Array.isArray(field) ? field[0] : (field as ClassTable);
   }
   return "an object, not a field";
}

/** The leaf paths of `table`. */
function tablePaths(table: ClassTable, prefix: string, out: Set<string>) {
   for (const [key, field] of Object.entries(table)) {
      const at = prefix === "" ? key : `${prefix}.${key}`;
      if (isFieldClass(field)) out.add(at);
      else if (Array.isArray(field)) tablePaths(field[0], `${at}[]`, out);
      else tablePaths(field as ClassTable, at, out);
   }
}

// The v0 schema: `components["schemas"]["Connection"]`, the shape a host
// sends and the stored identity reads.
describe.each(["api-doc.yaml"])(
   "the Connection schema's classes (%s)",
   (file) => {
      const schemas = schemasOf(file);
      const paths = new Set<string>();
      schemaPaths(schemas, schemas.Connection, "", paths);

      it("classes every field, per connection type, exactly once", () => {
         const wrong = [...paths]
            .map((path) => [path, classOf(CONNECTION_CLASSES, path)] as const)
            .filter(
               ([, found]) =>
                  ![
                     "identity",
                     "session",
                     "principal",
                     "cost",
                     "metadata",
                     "secret",
                  ].includes(found),
            )
            .map(([path, found]) => `${path}: ${found}`);
         // A new Connection field: class it in connection_classes.ts. A class
         // that a stored identity hashes moves addresses, so it is a new
         // storedIdentity version.
         expect(wrong).toEqual([]);
      });

      it("classes no field the schema lacks", () => {
         const classed = new Set<string>();
         tablePaths(CONNECTION_CLASSES, "", classed);
         expect([...classed].filter((p) => !paths.has(p))).toEqual([]);
      });

      it("names every connection type's configuration object", () => {
         const types = (
            schemas.Connection.properties?.type as { enum?: string[] }
         ).enum;
         expect([...(types ?? [])].sort()).toEqual(
            Object.keys(TYPE_CONFIG_FIELD).sort(),
         );
      });
   },
);

describe("the field classes", () => {
   it("class the fingerprint and a host's target tag as metadata", () => {
      expect(classOf(CONNECTION_CLASSES, "fingerprint")).toBe("metadata");
      expect(classOf(CONNECTION_CLASSES, "targetTag")).toBe("metadata");
   });

   it("class pool and session-count keys as cost", () => {
      for (const key of [
         "sessionLimit",
         "queryPoolSize",
         "buildPoolSize",
         "buildStatementTimeoutMs",
         "pooler",
      ]) {
         expect(classOf(CONNECTION_CLASSES, key)).toBe("cost");
      }
   });

   it("give a default only to a field the stored identity hashes", () => {
      for (const path of Object.keys(CONNECTION_DEFAULTS)) {
         expect(["identity", "session"]).toContain(
            classOf(CONNECTION_CLASSES, path),
         );
      }
   });
});
