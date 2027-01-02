// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a load, or a compile check, waits for databases that do not answer.
 * Malloy gives a schema read no limit, and each compile of the package's
 * extracts reads schemas, so the limit is at the connection, on each read.
 *
 * A connection is silent once one read of it got no answer of any kind within
 * that limit. Each later read then has {@link SILENT_MS}, and those that are
 * not answered {@link ALL_SILENT_MS} together, so it is waited for once. Any
 * answer, an error too, however late, ends that.
 */

import { sqlKey, type Connection } from "@malloydata/malloy";
import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import { within } from "../core/deadline";
import {
   readSqlSchema,
   readTableSchemas,
   rememberedOf,
   withSchemaReads,
} from "../inputs/schema_reader";
import { DescribeTimeoutError } from "./describe_timeout";

/** What one read of a silent connection has. */
const SILENT_MS = 1_000;
/** What all reads that a silent connection does not answer have together. */
export const ALL_SILENT_MS = 5_000;

export class SchemaWaits {
   /** As {@link ofEnvironment}, for the package's own sandbox. */
   private readonly ofSandbox = new Map<string, number>();

   constructor(
      private readonly ms: number,
      /** Whether a read failed without an answer of its database: it was not reached. */
      private readonly notReached: (error: unknown) => boolean,
      /** Of each silent connection, what is left for its later reads. */
      private readonly ofEnvironment = new Map<string, number>(),
   ) {}

   /**
    * The same for one more package of the environment: a connection that is silent for
    * one is for all, but for the sandbox, which each package has its own of.
    */
   forPackage(): SchemaWaits {
      return new SchemaWaits(this.ms, this.notReached, this.ofEnvironment);
   }

   private leftOf(name: string): Map<string, number> {
      return name === PACKAGE_SANDBOX_CONNECTION
         ? this.ofSandbox
         : this.ofEnvironment;
   }

   /** `work`, which asks connection `name`, within the limit; else a {@link DescribeTimeoutError}. */
   async ask<T>(name: string, work: () => Promise<T>): Promise<T> {
      const all = this.leftOf(name);
      const left = all.get(name);
      const ms =
         left === undefined ? this.ms : Math.min(this.ms, SILENT_MS, left);
      return within(work(), ms, () => {
         const now = all.get(name);
         if (left === undefined) all.set(name, now ?? ALL_SILENT_MS);
         else if (now !== undefined) all.set(name, Math.max(0, now - ms));
         throw new DescribeTimeoutError(name, Math.max(1, ms));
      });
   }

   /** `connection`, each of its schemas read through {@link ask}. */
   reading(connection: Connection): Connection {
      const { name } = connection;
      const read = <T>(
         key: string,
         work: () => Promise<T>,
         errorOf: (answer: T) => unknown,
      ) => this.ask(name, () => this.heard(connection, key, work, errorOf));
      return withSchemaReads(connection, {
         // One at a time, as a connection reads them, each with its own limit.
         tables: async (tables, options) => {
            const all: Awaited<ReturnType<typeof readTableSchemas>> = {
               schemas: {},
               errors: {},
            };
            for (const [key, path] of Object.entries(tables)) {
               try {
                  const one = await read(
                     path,
                     () =>
                        readTableSchemas(connection, { [key]: path }, options),
                     ({ errors }) => errors[key],
                  );
                  Object.assign(all.schemas, one.schemas);
                  Object.assign(all.errors, one.errors);
               } catch (error) {
                  if (!(error instanceof DescribeTimeoutError)) throw error;
                  all.errors[key] = String(error);
               }
            }
            return all;
         },
         sql: (sentence, options) =>
            read(
               sqlKey(sentence.connection, sentence.selectStr),
               () => readSqlSchema(connection, sentence, options),
               ({ error }) => error,
            ),
      });
   }

   /** `work`, which reads `key`, after which `connection` is not silent if its database answered. */
   private async heard<T>(
      connection: Connection,
      key: string,
      work: () => Promise<T>,
      errorOf: (answer: T) => unknown,
   ): Promise<T> {
      // What the connection remembers, or a contract holds, says nothing of the
      // database. A contract's comes before the event loop turns.
      const before = rememberedOf(connection, key);
      let asked = false;
      const turn = setImmediate(() => (asked = true));
      let failure: unknown;
      try {
         const answer = await work();
         failure = errorOf(answer);
         return answer;
      } catch (error) {
         failure = error;
         throw error;
      } finally {
         clearImmediate(turn);
         const isRemembered =
            before !== undefined &&
            failure === undefined &&
            rememberedOf(connection, key) === before;
         if (
            asked &&
            !isRemembered &&
            !gaveUp(failure) &&
            !this.notReached(failure)
         ) {
            this.leftOf(connection.name).delete(connection.name);
         }
      }
   }
}

/** Whether `failure` is a limit that ran out here: `connection` can itself be one that is {@link SchemaWaits.reading read} so. */
function gaveUp(failure: unknown): boolean {
   return (
      failure instanceof DescribeTimeoutError ||
      String(failure).startsWith("DescribeTimeoutError:")
   );
}
