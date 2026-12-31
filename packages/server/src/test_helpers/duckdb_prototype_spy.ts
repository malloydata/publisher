// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { spyOn } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";

/**
 * The prototype in `proto`'s chain that defines `name` as its own member.
 *
 * A spy or a patch on a prototype for a method it inherits leaves the method
 * behind as an own member after it is restored. Every spec file of a
 * `bun test` run shares the class, and duckdb_hard_close.spec.ts audits its
 * own members, so a later file sees one member too many (the
 * prototype_leak_checks.ts preload fails the spec that left it). On the
 * defining prototype a restore puts back the same member set.
 */
export function definingPrototype<T extends object>(proto: T, name: string): T {
   let owner: object | null = proto;
   while (owner && !Object.prototype.hasOwnProperty.call(owner, name)) {
      owner = Object.getPrototypeOf(owner) as object | null;
   }
   if (!owner) {
      throw new Error(`No prototype in the chain defines ${name}`);
   }
   return owner as T;
}

/** `spyOn` a `DuckDBConnection` method on the prototype that defines it. */
export function spyOnDuckDB<K extends keyof DuckDBConnection & string>(
   name: K,
) {
   return spyOn(definingPrototype(DuckDBConnection.prototype, name), name);
}

/**
 * Put `replacement` in place of `proto[name]`, and return the undo, which
 * puts back exactly what was there: the own member `proto` had, or none, so
 * an inherited method is inherited again.
 */
export function replaceOnPrototype<F>(
   proto: object,
   name: string,
   replacement: F,
): () => void {
   const own = Object.getOwnPropertyDescriptor(proto, name);
   (proto as Record<string, unknown>)[name] = replacement;
   return () => {
      if (own) Object.defineProperty(proto, name, own);
      else delete (proto as Record<string, unknown>)[name];
   };
}
