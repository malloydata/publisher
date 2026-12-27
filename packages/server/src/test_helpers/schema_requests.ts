// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What schemas the compiles of a spec ask one connection for, and what
 * reaches its database: every call of the two methods a compiler asks through
 * (`asked`), and of the two a driver reads with (`read`), which a schema
 * cache may answer before. Each is filed under the kind of compile the spec
 * says is running.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { SQLSourceRequest } from "@malloydata/malloy";
import { spyOn } from "bun:test";

/** One kind of compile's requests, each `table <path>` or `sql <text>`, with how often. */
interface SchemaRequests {
   asked: Record<string, number>;
   read: Record<string, number>;
}

export interface SchemaRequestLog {
   /** Run `compile`, filing what it asks for under `kind`. One at a time. */
   during<T>(kind: string, compile: () => Promise<T>): Promise<T>;
   of(kind: string): SchemaRequests;
   /** What was asked for while no kind ran: a compile that outlived its call. */
   stray(): SchemaRequests;
   restore(): void;
}

const tableRequest = (path: string) => `table ${path}`;
const sqlRequest = (text: string) => `sql ${text.replace(/\s+/g, " ").trim()}`;

/** The kind while none runs. */
const NONE = "none named";

type Method = (...args: never[]) => unknown;

/** The prototype in `DuckDBConnection`'s chain that defines `method`. */
function ownerOf(method: string): Record<string, Method> {
   for (
      let at: object | null = DuckDBConnection.prototype;
      at;
      at = Object.getPrototypeOf(at) as object | null
   ) {
      if (Object.hasOwn(at, method)) return at as Record<string, Method>;
   }
   throw new Error(`No DuckDB connection class defines ${method}`);
}

export function logSchemaRequests(connectionName: string): SchemaRequestLog {
   const byKind = new Map<string, SchemaRequests>();
   let current = NONE;
   const of = (kind: string) => {
      const requests = byKind.get(kind) ?? { asked: {}, read: {} };
      byKind.set(kind, requests);
      return requests;
   };
   const watch = (
      method: string,
      level: keyof SchemaRequests,
      requestsOf: (args: unknown[]) => string[],
   ) => {
      const owner = ownerOf(method);
      const original = owner[method]!;
      return spyOn(owner, method).mockImplementation(function (
         this: { name: string },
         ...args: never[]
      ) {
         if (this.name === connectionName) {
            const counts = of(current)[level];
            for (const request of requestsOf(args)) {
               counts[request] = (counts[request] ?? 0) + 1;
            }
         }
         return original.apply(this, args);
      } as Method);
   };
   const ofSelect = ([sentence]: unknown[]) => [
      sqlRequest((sentence as SQLSourceRequest).selectStr),
   ];
   const spies = [
      watch("fetchSchemaForTables", "asked", ([tables]) =>
         Object.values(tables as Record<string, string>).map(tableRequest),
      ),
      watch("fetchSchemaForSQLStruct", "asked", ofSelect),
      watch("fetchTableSchema", "read", ([, path]) => [
         tableRequest(path as string),
      ]),
      watch("fetchSelectSchema", "read", ofSelect),
   ];
   return {
      async during(kind, compile) {
         current = kind;
         try {
            return await compile();
         } finally {
            current = NONE;
         }
      },
      of,
      stray: () => of(NONE),
      restore() {
         for (const spy of spies) spy.mockRestore();
      },
   };
}
