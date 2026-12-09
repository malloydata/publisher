// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The check Malloy runs binding a caller's givens to a model (its
 * `given_binding`, not root-exported), for a query that never reaches it
 * because what it reads was refused at load: so that query answers a bad
 * given as the healthy one would, the same 400 with the same message,
 * before any refusal is told (docs/package-versions.md, "Refused parts").
 * Kept in step with Malloy's own: each message is Malloy's.
 */
import { MalloyError } from "@malloydata/malloy";

interface GivenTypeDef {
   type: string;
   elementTypeDef?: GivenTypeDef;
   fields?: (GivenTypeDef & { name: string })[];
}

interface ModelGivens {
   contents?: Record<string, { type?: string; id?: string }>;
   givens?: Record<string, { type?: GivenTypeDef; default?: unknown }>;
}

function describeJs(value: unknown): string {
   if (value === null) return "null";
   if (Array.isArray(value)) return "array";
   if (value instanceof Date) return "Date";
   return typeof value;
}

function bad(path: string, message: string): never {
   throw new MalloyError(`givens.${path}: ${message}`);
}

function checkValue(path: string, type: GivenTypeDef, value: unknown): void {
   if (value === null) return;
   switch (type.type) {
      case "string":
         if (typeof value !== "string") {
            bad(path, `expected string, got ${describeJs(value)}`);
         }
         return;
      case "number":
         if (typeof value === "number") {
            if (!Number.isFinite(value)) {
               bad(path, `number must be finite, got ${value}`);
            }
         } else if (typeof value === "string") {
            if (!/^-?(\d+(\.\d+)?|\.\d+)([eE][+-]?\d+)?$/.test(value)) {
               bad(path, `number-as-string must be numeric, got '${value}'`);
            }
         } else if (typeof value !== "bigint") {
            bad(
               path,
               `expected number | bigint | string, got ${describeJs(value)}`,
            );
         }
         return;
      case "boolean":
         if (typeof value !== "boolean") {
            bad(path, `expected boolean, got ${describeJs(value)}`);
         }
         return;
      case "date":
         if (typeof value !== "string") {
            bad(
               path,
               `expected ISO date string 'YYYY-MM-DD', got ${describeJs(value)}`,
            );
         }
         if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) {
            bad(path, `date must match 'YYYY-MM-DD', got '${value}'`);
         }
         return;
      case "timestamp":
         if (typeof value !== "string") {
            bad(
               path,
               `expected ISO timestamp string (no offset), got ${describeJs(value)}`,
            );
         }
         if (/Z$|[+-]\d{2}:?\d{2}$/.test(value)) {
            bad(
               path,
               `'timestamp' is naive — use 'timestamptz' for offset/zoned values, got '${value}'`,
            );
         }
         return;
      case "timestamptz":
         if (!(value instanceof Date) && typeof value !== "string") {
            bad(
               path,
               `expected JS Date or ISO timestamptz string, got ${describeJs(value)}`,
            );
         }
         return;
      case "filter expression":
         if (typeof value !== "string") {
            bad(
               path,
               `filter<T> givens require a JS string of Malloy filter source, got ${describeJs(value)}`,
            );
         }
         return;
      case "array": {
         if (!Array.isArray(value)) {
            bad(path, `expected array, got ${describeJs(value)}`);
         }
         const element: GivenTypeDef = type.fields
            ? { type: "record", fields: type.fields }
            : (type.elementTypeDef ?? { type: "error" });
         value.forEach((el, i) => checkValue(`${path}[${i}]`, element, el));
         return;
      }
      case "record": {
         if (
            typeof value !== "object" ||
            Array.isArray(value) ||
            value instanceof Date
         ) {
            bad(path, `expected object, got ${describeJs(value)}`);
         }
         const obj = value as Record<string, unknown>;
         const fields = type.fields ?? [];
         const declared = new Set(fields.map((f) => f.name));
         for (const key of Object.keys(obj)) {
            if (!declared.has(key)) {
               throw new MalloyError(
                  `givens.${path}.${key}: unexpected key (not in record type [${[...declared].join(", ")}])`,
               );
            }
         }
         for (const field of fields) {
            if (!(field.name in obj)) {
               throw new MalloyError(
                  `givens.${path}.${field.name}: missing required key`,
               );
            }
            checkValue(`${path}.${field.name}`, field, obj[field.name]);
         }
         return;
      }
      default:
         throw new MalloyError(
            `givens.${path}: type '${type.type}' is not bindable as a given value.`,
         );
   }
}

/**
 * The error binding `supplied` to `modelDef` would raise, or undefined: an
 * explicit undefined, a name the model does not surface, or a value of the
 * wrong type, each with Malloy's message.
 */
export function givenBindingError(
   supplied: Record<string, unknown> | undefined,
   modelDef: unknown,
): MalloyError | undefined {
   const model = modelDef as ModelGivens | undefined;
   if (!supplied || !model) return undefined;
   const contents = model.contents ?? {};
   try {
      for (const [name, value] of Object.entries(supplied)) {
         if (value === undefined) {
            throw new MalloyError(
               `givens.${name}: explicit undefined is not a valid value. ` +
                  "Omit the key to defer to declaration default or a lower supply " +
                  "layer; use null for an explicit null value.",
            );
         }
         const entry = contents[name];
         if (!entry || entry.type !== "given") {
            const surface = Object.entries(contents)
               .filter(([, v]) => v.type === "given")
               .map(([k]) => k);
            throw new MalloyError(
               `givens: unknown given '${name}'. Model surfaces [${surface.join(", ")}]`,
            );
         }
         const decl = entry.id ? model.givens?.[entry.id] : undefined;
         if (decl?.type) checkValue(name, decl.type, value);
      }
   } catch (error) {
      if (error instanceof MalloyError) return error;
      throw error;
   }
   return undefined;
}

/** Whether the model's given `name` is declared with a default. */
export function givenHasDefault(modelDef: unknown, name: string): boolean {
   const model = modelDef as ModelGivens | undefined;
   const entry = model?.contents?.[name];
   if (!entry || entry.type !== "given" || !entry.id) return false;
   return model?.givens?.[entry.id]?.default !== undefined;
}
