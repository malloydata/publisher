// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The build ID Malloy files a persistent struct's table under, computed as
 * Malloy's `persistedTableFor` computes it, and the walk that finds every
 * struct marked persistent beneath a compiled struct.
 *
 * Read by read admission (a bound upstream a run may substitute) and by the
 * build plan's index upstreams (which planned tables an `#(index)`
 * dimension's queries may read). Both fail closed on what they cannot read:
 * a struct whose ID cannot be computed, a walk that reached its depth limit.
 */

import { persistBuildIdOf } from "../../model/compile_facts";
import {
   Explore,
   Model as MalloyModel,
   type ModelDef,
   PersistSource,
} from "@malloydata/malloy";

/** How deep {@link persistentStructs} and {@link scanStruct} walk. */
const MAX_STRUCT_DEPTH = 200;

/** Malloy's model over a compiled model, built once per model. */
const malloyModels = new WeakMap<object, MalloyModel>();

/** Each persistent struct's build ID, by connection digest, once per struct. */
const buildIds = new WeakMap<object, Map<string, string | undefined>>();

/**
 * The build ID Malloy files `struct`'s table under, computed by Malloy's
 * own `PersistSource` (its relation's SQL, `getCompiledSQL` or the query's
 * compile, hashed with the connection's digest by `mkBuildID`), as
 * `persistedTableFor` computes it; undefined when it cannot be: no digest
 * recorded for its connection, a relation that reads a given (whose ID
 * depends on the values a run supplies), or a compile that fails.
 */
export function buildIdOf(
   modelDef: ModelDef,
   struct: object,
   digest: string | undefined,
): string | undefined {
   if (digest === undefined || relationReadsGiven(struct)) return undefined;
   let byDigest = buildIds.get(struct);
   if (!byDigest) {
      byDigest = new Map();
      buildIds.set(struct, byDigest);
   }
   if (byDigest.has(digest)) return byDigest.get(digest);
   let id: string | undefined;
   try {
      let model = malloyModels.get(modelDef);
      if (!model) {
         model = new MalloyModel(modelDef, [], []);
         malloyModels.set(modelDef, model);
      }
      const persist = new PersistSource(
         new Explore(modelDef, struct as never),
         model,
      );
      id = persistBuildIdOf(persist, digest);
   } catch {
      id = undefined;
   }
   byDigest.set(digest, id);
   return id;
}

/**
 * Whether a persistable struct's relation (its SQL's segments, or its
 * query) reads a given, so its build ID depends on the values a run
 * supplies.
 */
export function relationReadsGiven(struct: object): boolean {
   const s = struct as { selectSegments?: unknown; query?: unknown };
   const walk = (n: unknown, depth: number): boolean => {
      if (depth > MAX_STRUCT_DEPTH) return true;
      if (Array.isArray(n)) return n.some((x) => walk(x, depth + 1));
      if (n === null || typeof n !== "object") return false;
      const r = n as Record<string, unknown>;
      if (r.node === "given") return true;
      if (Array.isArray(r.givenUsage) && r.givenUsage.length > 0) return true;
      return Object.values(r).some((v) => walk(v, depth + 1));
   };
   return walk([s.selectSegments, s.query], 0);
}

/** What {@link persistentStructs} found, and whether it read all of `node`. */
export interface PersistentStructs {
   /** Every struct marked persistent, each once. */
   structs: object[];
   /** The walk stopped at its depth limit, so a struct may be missing. */
   tooDeep: boolean;
}

/**
 * Every struct marked persistent in `node`, at any depth (the entry point, a
 * join at any depth, a `%{}` embed, a query's pipeline). A string reference
 * to a named source is not resolved.
 */
export function persistentStructs(node: unknown): PersistentStructs {
   const structs: object[] = [];
   const tooDeep = walkRecords(node, (record) => {
      if (record.persistent === true) structs.push(record);
   });
   return { structs, tooDeep };
}

/** {@link persistentStructs} and whether a composite is found, in one walk. */
export interface StructScan extends PersistentStructs {
   /** A composite source (`compose(...)`) was found, at any depth reached. */
   composite: boolean;
   /**
    * The `tablePath` of every table struct found, each once: an extract's
    * reader compiles to one, at the extract's address.
    */
   tablePaths: string[];
}

/**
 * {@link persistentStructs}, whether `node` holds a composite source
 * (`compose(...)`) at any depth, and the tables it reads, from one walk of
 * `node`: what the index reach reads of every struct it visits. With
 * `composite` false and `tooDeep` true, whether it holds one is not known.
 */
export function scanStruct(node: unknown): StructScan {
   const structs: object[] = [];
   const tablePaths = new Set<string>();
   let composite = false;
   const tooDeep = walkRecords(node, (record) => {
      if (record.persistent === true) structs.push(record);
      if (record.type === "composite") composite = true;
      if (record.type === "table" && typeof record.tablePath === "string") {
         tablePaths.add(record.tablePath);
      }
   });
   return { structs, tooDeep, composite, tablePaths: [...tablePaths] };
}

/**
 * Visit every object record in `node` once. Returns whether the walk reached
 * {@link MAX_STRUCT_DEPTH} anywhere.
 *
 * Depth counts struct and pipeline nesting only. An expression node
 * (`{ node: "or", kids: … }`) is walked at its parent's depth, so a caller's
 * long `or` chain, one level per term, never reaches the limit, while what an
 * expression holds beneath it (an `arrayQuery`'s pipeline, which may join a
 * persisted source) is still walked. The walk keeps its own stack, so an
 * expression chain of any length cannot overflow the call stack.
 */
function walkRecords(
   node: unknown,
   visit: (record: Record<string, unknown>) => void,
): boolean {
   const seen = new Set<object>();
   let tooDeep = false;
   // Each entry: a value, its depth, and whether it is an expression's
   // operand (an expression node, or a container of its operands).
   const stack: [unknown, number, boolean][] = [[node, 0, false]];
   while (stack.length > 0) {
      const [n, depth, operand] = stack.pop()!;
      if (n === null || typeof n !== "object" || seen.has(n)) continue;
      if (depth > MAX_STRUCT_DEPTH) {
         tooDeep = true;
         continue;
      }
      seen.add(n);
      const nested = operand ? depth : depth + 1;
      if (Array.isArray(n)) {
         for (const item of n) stack.push([item, nested, operand]);
         continue;
      }
      const record = n as Record<string, unknown>;
      visit(record);
      if (typeof record.node === "string") {
         // Its operands stay at its depth; anything else beneath it (an
         // `arrayQuery`'s pipeline) is a struct's nesting again.
         for (const [key, value] of Object.entries(record)) {
            stack.push(
               key === "kids" || key === "e"
                  ? [value, depth, true]
                  : [value, depth + 1, false],
            );
         }
         continue;
      }
      for (const value of Object.values(record)) {
         stack.push([value, nested, operand]);
      }
   }
   return tooDeep;
}
