// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test-only preload (bunfig.toml): fail the spec that leaves a restored spy
 * behind on a shared prototype.
 *
 * `spyOn(Sub.prototype, "m")` on a method `Sub` inherits puts an own `m` on
 * `Sub.prototype`, and `mockRestore()` sets it back to the inherited function
 * rather than deleting it. The prototype then has a member it did not have,
 * for every later spec in the process (`bun test ./src` is one process): a
 * shape audit such as duckdb_hard_close.ts's `dbDuckDBConnectionMembersMatch`
 * turns hard close and fatal recovery off, and a later spy on the base
 * prototype no longer reaches the subclass. Spy on the prototype that defines
 * the method instead (`Object.getPrototypeOf(Sub.prototype)`).
 *
 * The check: an own member of a watched prototype that it did not have when
 * this preload ran, whose value is the one its parent prototype gives, is a
 * restored spy left behind (a spy still active holds a mock, which differs).
 * It runs after each test, after the spec's own `afterEach` has restored its
 * spies, so the test that leaked fails, naming the member; and when the run
 * moves to the next file, for a spy restored in a file's `afterAll`. The
 * member is deleted either way, so no later spec inherits the damage.
 *
 * Watched: the classes whose prototypes specs spy on that the server's own
 * shape checks or patches read (db-duckdb's connection, DuckDB's node API,
 * the Postgres connections and `pg`'s client), each with its chain of
 * parents up to `Object.prototype`.
 */

import {
   DuckDBConnection as NativeConnection,
   DuckDBInstance,
} from "@duckdb/node-api";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   PooledPostgresConnection,
   PostgresConnection,
} from "@malloydata/db-postgres";
import { afterAll, afterEach, beforeEach } from "bun:test";
import { Client } from "pg";

/** `proto` and its parents, short of `Object.prototype`. */
function chain(proto: object): object[] {
   const found: object[] = [];
   for (
      let at: object | null = proto;
      at !== null && at !== Object.prototype;
      at = Object.getPrototypeOf(at) as object | null
   ) {
      found.push(at);
   }
   return found;
}

const watched = new Map<object, ReadonlySet<string>>();
for (const ctor of [
   DuckDBConnection,
   NativeConnection,
   DuckDBInstance,
   PostgresConnection,
   PooledPostgresConnection,
   Client,
]) {
   for (const proto of chain(ctor.prototype)) {
      if (!watched.has(proto)) {
         watched.set(proto, new Set(Object.getOwnPropertyNames(proto)));
      }
   }
}

function nameOf(proto: object): string {
   const ctor = (proto as { constructor?: { name?: string } }).constructor;
   return ctor?.name ? `${ctor.name}.prototype` : "a prototype";
}

/** The restored spies left on watched prototypes, deleted as they are found. */
function takeLeftovers(): string[] {
   const found: string[] = [];
   for (const [proto, original] of watched) {
      const parent = Object.getPrototypeOf(proto) as object | null;
      if (parent === null) continue;
      for (const key of Object.getOwnPropertyNames(proto)) {
         if (original.has(key)) continue;
         const own = Object.getOwnPropertyDescriptor(proto, key);
         if (own === undefined || !("value" in own)) continue;
         if (own.value !== (parent as Record<string, unknown>)[key]) continue;
         delete (proto as Record<string, unknown>)[key];
         found.push(`${nameOf(proto)}.${key}`);
      }
   }
   return found;
}

function leakError(members: string[], where: string): Error {
   return new Error(
      `${where} left ${members.join(", ")} behind as an own member: a spy on a method the prototype inherits, restored, stays as an own copy. ` +
         "Spy on the prototype that defines it (Object.getPrototypeOf(Sub.prototype)). Deleted, so later specs are unaffected.",
   );
}

let file: string | undefined;

beforeEach(() => {
   if (Bun.main === file) return;
   const previous = file;
   file = Bun.main;
   const members = takeLeftovers();
   if (members.length > 0) {
      throw leakError(members, `${previous ?? "A spec"} (in its afterAll)`);
   }
});

afterEach(() => {
   const members = takeLeftovers();
   if (members.length > 0) throw leakError(members, "This test");
});

afterAll(() => {
   const members = takeLeftovers();
   if (members.length > 0) throw leakError(members, file ?? "The last spec");
});
