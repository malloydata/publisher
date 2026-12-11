// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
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

describe("sessions-cap-too-small", () => {
   it("warns at a cap of 1, naming the connection, its cap and the minimum", () => {
      const { restore } = installSettings({
         env: { PUBLISHER_SESSIONS_PER_DATABASE: "1" },
      });
      try {
         const [finding, ...rest] = sessionCapFindings([duck as never]);
         expect(rest).toEqual([]);
         expect(finding).toMatchObject({
            code: "sessions-cap-too-small",
            connection: "duck",
            cap: 1,
         });
         expect(finding.message).toContain("Connection 'duck'");
         expect(finding.message).toContain("session cap is 1");
         expect(finding.message).toContain("minimum of 2");
      } finally {
         restore();
      }
   });

   it("is quiet at a cap of 2 or more", () => {
      expect(sessionCapFindings([duck as never])).toEqual([]);
   });
});
