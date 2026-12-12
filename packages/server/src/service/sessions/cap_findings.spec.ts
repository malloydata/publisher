// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { installSettings } from "../../test_helpers/settings_env";
import {
   recordSessionCapConnections,
   sessionCapFindings,
   sessionCapFindingsOf,
} from "./cap_findings";
import { sessionBroker } from "./instance";

const duck = {
   name: "duck",
   type: "duckdb" as const,
   duckdbConnection: {
      attachedDatabases: [
         {
            name: "pg",
            type: "postgres" as const,
            postgresConnection: {
               host: "db.example",
               port: 5432,
               databaseName: "sales",
               userName: "u",
            },
         },
      ],
   },
};

const duck2 = { ...duck, name: "duck2" };

describe("sessions-cap-too-small", () => {
   // The default cap of 5, whatever the shell running the spec sets.
   let restoreCap: (() => void) | undefined;
   beforeEach(() => {
      restoreCap = installSettings({
         env: { PUBLISHER_SESSIONS_PER_DATABASE: "5" },
      }).restore;
   });
   afterEach(() => restoreCap?.());

   it("names the second long-lived attach on one database at cap 5, and the cap that holds both", () => {
      const [finding, ...rest] = sessionCapFindings([
         duck as never,
         duck2 as never,
      ]);
      expect(rest).toEqual([]);
      expect(finding).toMatchObject({
         code: "sessions-cap-too-small",
         connection: "duck2",
         cap: 5,
         attaches: 2,
         needed: 6,
      });
      expect(finding.message).toContain("Connection 'duck2'");
      expect(finding.message).toContain("sessions.perDatabase");
      expect(finding.message).toContain("at least 6");
   });

   it("is quiet for one attach at cap 5", () => {
      expect(sessionCapFindings([duck as never])).toEqual([]);
   });

   it("names the one attach at a cap of 1, with no room above the floor", () => {
      const { restore } = installSettings({
         env: { PUBLISHER_SESSIONS_PER_DATABASE: "1" },
      });
      try {
         expect(sessionCapFindings([duck as never])).toEqual([
            expect.objectContaining({ connection: "duck", cap: 1, needed: 4 }),
         ]);
      } finally {
         restore();
      }
   });

   it("reports to an environment's packages the attaches the broker refused for it, not a forecast, never another environment's", async () => {
      const broker = sessionBroker();
      const noSessions = {
         open: () => Promise.reject(new Error("none")),
         reset: async () => undefined,
         lend: async () => undefined,
         cancel: async () => undefined,
         close: () => undefined,
         broken: () => true,
         isRefusal: () => false,
      };
      const attach = (environment: string, connection: string) =>
         broker.register<never>({
            databaseKey: "postgres:refusals.example:5432/sales",
            groupKey: "duckdb-attach",
            connectionName: connection,
            environment,
            reuse: false,
            driver: noSessions,
            longLivedAttach: true,
         });
      // e1's attach holds the one slot above the floor; e2's same-named
      // connection is refused.
      const first = attach("e1", "duck");
      const release = await first.reserve("query", 1, "attach");
      const second = attach("e2", "duck");
      await second.reserve("query", 1, "attach").catch(() => undefined);
      const e1 = {};
      const e2 = {};
      // Neither environment's connections declare a second attach: a
      // forecast would find nothing.
      recordSessionCapConnections(e1, [duck as never], "e1");
      recordSessionCapConnections(e2, [], "e2");
      try {
         expect(sessionCapFindingsOf(e1)).toEqual([]);
         expect(sessionCapFindingsOf(e2)).toEqual([
            expect.objectContaining({
               code: "sessions-cap-too-small",
               environment: "e2",
               connection: "duck",
            }),
         ]);
      } finally {
         release();
         await second.close();
         await first.close();
         broker.forgetRefusedAttaches("duck", "e2");
      }
   });
});
