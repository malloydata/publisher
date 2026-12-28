// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A compiled model as JSON text that keeps which objects are one object.
 *
 * A `ModelDef` is a graph: one source, or one annotation, is reached by many
 * paths. Plain JSON would write it once per path, many times the size, and
 * would read back as many copies, and access rules compare annotations by
 * identity. So every object reached more than once goes into a table, and each
 * use is a reference to its place there.
 *
 * The text is a JSON array, that table: entry 0 is the value itself. In it an
 * object whose only key is `$` is a marker, never data:
 *
 * - `{"$": 3}`: the object at entry 3.
 * - `{"$": "undefined"}`: `undefined`, which JSON would drop.
 * - `{"$": ["object", {"$": …}]}`: an object of the model's own that has `$`
 *   as its only key.
 */

const MARK = "$";

/**
 * How deeply one table entry nests before the rest of it moves to an entry of
 * its own, so a model of any depth stays clear of the stack `JSON` has.
 */
const MAX_DEPTH = 100;

/** The value holds something the saved text could not give back exactly. */
export class NotEncodableError extends Error {
   constructor(what: string) {
      super(`A compiled model holds ${what}, which a save cannot keep.`);
      this.name = "NotEncodableError";
   }
}

/** The text is not one {@link encodeObjectGraph} wrote. */
export class CorruptObjectGraphError extends Error {
   constructor(what: string) {
      super(`Not a saved object graph: ${what}.`);
      this.name = "CorruptObjectGraphError";
   }
}

type Container = Record<string, unknown>;

function isObject(value: unknown): value is Container {
   return typeof value === "object" && value !== null;
}

/** Whether `$` is the only key: a marker in the text, or data that looks like one. */
function onlyMark(value: Container): boolean {
   return (
      !Array.isArray(value) &&
      Object.hasOwn(value, MARK) &&
      Object.keys(value).length === 1
   );
}

/** `target[key] = value`, for a key named `__proto__` too. */
function setOwn(target: Container, key: string, value: unknown): void {
   if (key === "__proto__") {
      Object.defineProperty(target, key, {
         value,
         writable: true,
         enumerable: true,
         configurable: true,
      });
   } else {
      target[key] = value;
   }
}

/** Refuse an object that would read back as something else. */
function checkContainer(value: Container): void {
   // What is read of an object is its enumerable string keys: any other
   // property would be lost.
   const keys = Object.keys(value);
   const hidden = Reflect.ownKeys(value).length - keys.length;
   if (Array.isArray(value)) {
      // Indexes come first and in order, so the last key tells the rest.
      const { length } = value;
      if (
         hidden !== 1 || // its `length`
         keys.length !== length ||
         (length > 0 && keys[length - 1] !== String(length - 1))
      ) {
         throw new NotEncodableError("an array with holes or named properties");
      }
      return;
   }
   if (hidden !== 0) {
      throw new NotEncodableError("a symbol key or a hidden property");
   }
   const prototype: unknown = Object.getPrototypeOf(value);
   if (prototype !== Object.prototype && prototype !== null) {
      throw new NotEncodableError(
         `a ${value.constructor?.name ?? "class"} instance`,
      );
   }
}

/**
 * The objects that get a table entry, each with its place: the root, every
 * object reached twice or more, and every one nested too deeply.
 */
function tableOf(root: Container): Map<Container, number> {
   const places = new Map<Container, number>([[root, 0]]);
   const seen = new Set<Container>([root]);
   const pending: { value: Container; depth: number }[] = [
      { value: root, depth: 0 },
   ];
   for (let next = pending.pop(); next; next = pending.pop()) {
      checkContainer(next.value);
      for (const child of Object.values(next.value)) {
         if (!isObject(child)) continue;
         if (seen.has(child)) {
            if (!places.has(child)) places.set(child, places.size);
            continue;
         }
         seen.add(child);
         let depth = next.depth + 1;
         if (depth > MAX_DEPTH) {
            places.set(child, places.size);
            depth = 0;
         }
         pending.push({ value: child, depth });
      }
   }
   return places;
}

/**
 * `root` as text that {@link decodeObjectGraph} gives back with the same
 * values and the same sharing, cycles included. Throws
 * {@link NotEncodableError} for what JSON has no exact form for.
 */
export function encodeObjectGraph(root: unknown): string {
   const places = isObject(root) ? tableOf(root) : new Map<Container, number>();

   const encodeValue = (value: unknown): unknown => {
      switch (typeof value) {
         case "string":
         case "boolean":
            return value;
         case "undefined":
            return { [MARK]: "undefined" };
         case "number":
            if (!Number.isFinite(value) || Object.is(value, -0)) {
               throw new NotEncodableError(
                  `the number ${Object.is(value, -0) ? "-0" : value}`,
               );
            }
            return value;
         case "object": {
            if (value === null) return null;
            const place = places.get(value as Container);
            return place === undefined
               ? encodeContents(value as Container)
               : { [MARK]: place };
         }
         default:
            throw new NotEncodableError(`a ${typeof value}`);
      }
   };
   const encodeContents = (value: Container): unknown => {
      if (Array.isArray(value)) return value.map(encodeValue);
      const out: Container = {};
      for (const key of Object.keys(value)) {
         setOwn(out, key, encodeValue(value[key]));
      }
      return onlyMark(value) ? { [MARK]: ["object", out] } : out;
   };

   return JSON.stringify(
      isObject(root)
         ? Array.from(places.keys(), encodeContents)
         : [encodeValue(root)],
   );
}

/** A few milliseconds of work. A model of 25 MiB of text has about 550,000. */
export const OBJECTS_PER_STEP = 20_000;

/**
 * The value {@link encodeObjectGraph} wrote, from its text as `JSON.parse` reads
 * it. Each object used in several places is one object again. Stops after every
 * {@link OBJECTS_PER_STEP} objects, so that others can run. Changes `table`, and
 * throws on any other.
 */
export function* decodeObjectGraph(table: unknown): Generator<void, unknown> {
   if (!Array.isArray(table) || table.length === 0) {
      throw new CorruptObjectGraphError("it is no table");
   }
   const pending: Container[] = [];

   /** `encoded` as a value; an object of its own still has its contents to do. */
   const decodeValue = (encoded: unknown, inTable: boolean): unknown => {
      if (!isObject(encoded)) return encoded;
      if (!onlyMark(encoded)) {
         pending.push(encoded);
         return encoded;
      }
      const mark = encoded[MARK];
      if (mark === "undefined") return undefined;
      if (Array.isArray(mark) && mark[0] === "object" && isObject(mark[1])) {
         pending.push(mark[1]);
         return mark[1];
      }
      if (
         !inTable &&
         typeof mark === "number" &&
         Object.hasOwn(entries, mark)
      ) {
         return entries[mark];
      }
      throw new CorruptObjectGraphError("it holds a marker with no meaning");
   };

   // Every entry first, so that a reference finds the object it names.
   const entries: unknown[] = [];
   for (const entry of table) entries.push(decodeValue(entry, true));
   let done = 0;
   for (let next = pending.pop(); next; next = pending.pop()) {
      if (++done % OBJECTS_PER_STEP === 0) yield;
      for (const key of Object.keys(next)) {
         const encoded = next[key];
         if (isObject(encoded)) setOwn(next, key, decodeValue(encoded, false));
      }
   }
   return entries[0];
}

/**
 * The first difference between two values in kind, value, keys, key order or
 * sharing, or undefined when there is none. Each object of one must stand for
 * one object of the other.
 */
export function graphDifference(
   left: unknown,
   right: unknown,
): string | undefined {
   const rightOf = new Map<Container, Container>();
   const met = new Set<Container>();
   // Pairs still to look into. What is no object is compared where it stands:
   // most values are none, and a large model holds millions.
   const pending: Container[] = [{ "": left }, { "": right }];
   while (pending.length > 0) {
      const b = pending.pop()!;
      const a = pending.pop()!;
      const keys = Object.keys(a);
      const others = Object.keys(b);
      if (keys.length !== others.length) {
         return `${others.length} keys, not ${keys.length}`;
      }
      for (let i = 0; i < keys.length; i++) {
         const key = keys[i];
         if (key !== others[i]) return `another key than "${key}"`;
         const one = a[key];
         const other = b[key];
         if (!isObject(one) || !isObject(other)) {
            if (Object.is(one, other)) continue;
            return `another value at "${key}"`;
         }
         const known = rightOf.get(one);
         if (known !== undefined || met.has(other)) {
            if (known === other) continue;
            return `other sharing at "${key}"`;
         }
         if (Array.isArray(one) !== Array.isArray(other)) {
            return `another kind at "${key}"`;
         }
         rightOf.set(one, other);
         met.add(other);
         pending.push(one, other);
      }
   }
   return undefined;
}
