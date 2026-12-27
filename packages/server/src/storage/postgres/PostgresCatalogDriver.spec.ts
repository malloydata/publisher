// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import { Pool } from "pg";
import { StoreTransactionAbortedError } from "../catalog_driver";
import { isReadQuery, PostgresCatalogDriver } from "./PostgresCatalogDriver";

describe("isReadQuery", () => {
   it("is true only for a statement that cannot write", () => {
      for (const read of [
         "SELECT * FROM environments WHERE updated_at > ?",
         "\n   select 1",
         "WITH latest AS (SELECT 1) SELECT * FROM latest",
      ]) {
         expect([read, isReadQuery(read)]).toEqual([read, true]);
      }
      for (const write of [
         "INSERT INTO packages SELECT 1 RETURNING id",
         "UPDATE versions SET archived = TRUE",
         "DELETE FROM versions",
         "WITH gone AS (DELETE FROM versions RETURNING *) SELECT * FROM gone",
         "CREATE TABLE t (id INTEGER)",
         "DROP TABLE t",
      ]) {
         expect([write, isReadQuery(write)]).toEqual([write, false]);
      }
   });
});

describe("a transaction on a session that answers as Postgres does", () => {
   // Postgres answers the COMMIT of an aborted transaction with the tag
   // ROLLBACK and no error. The same case runs on a real one in
   // catalog_driver_postgres.spec.ts.
   function sessionThatRefuses(refused: string) {
      const refusal = new Error("duplicate key");
      const sent: string[] = [];
      let aborted = false;
      const session = {
         query: async (text: string) => {
            sent.push(text);
            if (text === refused) {
               aborted = true;
               throw refusal;
            }
            const command = text === "COMMIT" && aborted ? "ROLLBACK" : text;
            return { command, rows: [] };
         },
         on: () => session,
         off: () => session,
         release: () => undefined,
      };
      return { session, sent, refusal };
   }

   async function transact(
      fake: ReturnType<typeof sessionThatRefuses>,
   ): Promise<unknown> {
      const connect = spyOn(Pool.prototype, "connect").mockImplementation(
         (async () => fake.session) as never,
      );
      const driver = new PostgresCatalogDriver("postgres://nowhere/none");
      try {
         return await driver
            .transaction(async (tx) => {
               await tx.run("INSERT").catch(() => undefined);
               return "done";
            })
            .catch((e: unknown) => e);
      } finally {
         connect.mockRestore();
         await driver.close();
      }
   }

   it("fails when a statement had failed and its error was swallowed", async () => {
      const fake = sessionThatRefuses("INSERT");
      const outcome = await transact(fake);
      expect(outcome).toBeInstanceOf(StoreTransactionAbortedError);
      expect((outcome as Error).cause).toBe(fake.refusal);
   });

   it("commits when every statement succeeded", async () => {
      const fake = sessionThatRefuses("nothing");
      expect(await transact(fake)).toBe("done");
      expect(fake.sent).toEqual(["BEGIN", "INSERT", "COMMIT"]);
   });
});
