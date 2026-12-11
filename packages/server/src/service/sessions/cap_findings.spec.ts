// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { installSettings } from "../../test_helpers/settings_env";
import { sessionCapFindings } from "./cap_findings";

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
});
