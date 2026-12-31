// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import { type MemberSpec, SessionBroker } from "./broker";
import { brokeredPgPool } from "./postgres_sessions";
import { BrokeredSqlServerPool } from "./sqlserver_sessions";

/** The spec each pool registers with the broker, by connection name. */
function registered(): {
   spyRestore: () => void;
   specOf: (name: string) => MemberSpec<unknown> | undefined;
} {
   const spy = spyOn(SessionBroker.prototype, "register");
   return {
      spyRestore: () => spy.mockRestore(),
      specOf: (name) =>
         spy.mock.calls
            .map(([spec]) => spec as MemberSpec<unknown>)
            .find((spec) => spec.connectionName === name),
   };
}

describe("a connection test's broker member", () => {
   it("marks a Postgres test's member a probe, and a live connection's not", async () => {
      const { spyRestore, specOf } = registered();
      try {
         const probe = brokeredPgPool({
            connectionName: "pg_probe_member",
            clientConfig: { host: "probe.example.com", database: "d" },
            setup: async () => undefined,
            probe: true,
         });
         const live = brokeredPgPool({
            connectionName: "pg_live_member",
            clientConfig: { host: "probe.example.com", database: "d" },
            setup: async () => undefined,
         });
         expect(specOf("pg_probe_member")?.probe).toBe(true);
         expect(specOf("pg_live_member")?.probe).toBeUndefined();
         await probe.end();
         await live.end();
      } finally {
         spyRestore();
      }
   });

   it("marks a SQL Server test's member a probe, and a live connection's not", async () => {
      const { spyRestore, specOf } = registered();
      const pools = ["mssql_probe_member", "mssql_live_member"].map(
         (connectionName) =>
            new BrokeredSqlServerPool({
               connectionName,
               config: { server: "probemember.example.com", database: "d" },
               ...(connectionName.includes("probe") ? { probe: true } : {}),
            }),
      );
      try {
         for (const pool of pools) pool.declare();
         expect(specOf("mssql_probe_member")?.probe).toBe(true);
         expect(specOf("mssql_live_member")?.probe).toBeUndefined();
      } finally {
         for (const pool of pools) await pool.retire();
         spyRestore();
      }
   });
});
