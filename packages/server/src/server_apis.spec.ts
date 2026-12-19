// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { join } from "path";
import { getServerApiSettings, type ServerApiSettings } from "./config";
import { assertServerApis, roleWarnings } from "./server_apis";
import { withSettings } from "./test_helpers/settings_env";

const BOTH: ServerApiSettings = {
   role: "serve",
   adminApiEnabled: true,
   declaresEnvironments: false,
};

/**
 * The API settings of a server started on a root holding `config` (no config
 * file when undefined), with the variables `env`.
 */
function apisFrom(
   config?: string,
   env: Record<string, string> = {},
): ServerApiSettings {
   return withSettings({ file: config, env }, () => getServerApiSettings());
}

/**
 * Expect reading those settings to throw `message`, given the config file's
 * path, since a file value's error names the file it came from.
 */
function expectRefusal(
   config: string,
   env: Record<string, string>,
   message: (configPath: string) => string,
): void {
   withSettings({ file: config, env }, ({ serverRoot }) =>
      expect(() => getServerApiSettings()).toThrow(
         message(join(serverRoot, "publisher.config.json")),
      ),
   );
}

describe("getServerApiSettings", () => {
   it("enables both when the config does not mention them, or there is no config", () => {
      expect(apisFrom('{"environments": []}')).toEqual(BOTH);
      expect(apisFrom()).toEqual(BOTH);
   });

   it("reads each flag and whether environments are declared", () => {
      expect(
         apisFrom(
            JSON.stringify({
               role: "admin",
               adminApiEnabled: true,
               environments: [{ name: "sales", packages: [] }],
            }),
         ),
      ).toEqual({
         role: "admin",
         adminApiEnabled: true,
         declaresEnvironments: true,
      });
   });

   it("reads the build role", () => {
      expect(apisFrom('{"role": "build"}').role).toBe("build");
   });

   it("refuses a role that is not one of the three", () => {
      expectRefusal(
         '{"role": "worker"}',
         {},
         (file) =>
            `role from ${file}: expected one of "serve", "build" or "admin", got "worker"`,
      );
   });

   it("refuses a flag that is not a boolean, rather than reading it as on", () => {
      expectRefusal(
         '{"adminApiEnabled": "false"}',
         {},
         (file) =>
            `adminApiEnabled from ${file}: expected true or false as a JSON boolean, or a \${VAR} reference to one, got "false"`,
      );
   });

   it("lets the variable override the file, read as any variable boolean is", () => {
      const config = JSON.stringify({
         role: "serve",
         adminApiEnabled: false,
      });
      expect(
         apisFrom(config, {
            PUBLISHER_ROLE: "admin",
            PUBLISHER_ADMIN_API_ENABLED: "1",
         }),
      ).toEqual({
         role: "admin",
         adminApiEnabled: true,
         declaresEnvironments: false,
      });
      expectRefusal(
         config,
         { PUBLISHER_ADMIN_API_ENABLED: "maybe" },
         () =>
            'adminApiEnabled from PUBLISHER_ADMIN_API_ENABLED: expected a boolean (true/false, 1/0, yes/no or on/off), got "maybe"',
      );
   });

   it("reads a ${VAR} in the file as a boolean, and refuses one that is not", () => {
      const config = '{"adminApiEnabled": "${TEST_ADMIN_API}"}';
      expect(
         apisFrom(config, { TEST_ADMIN_API: "false" }).adminApiEnabled,
      ).toBe(false);
      expectRefusal(
         config,
         { TEST_ADMIN_API: "nope" },
         (file) =>
            `adminApiEnabled from ${file}: expected a boolean (true/false, 1/0, yes/no or on/off), got "\${TEST_ADMIN_API}"`,
      );
   });

   it("applies the variable when the config cannot be read", () => {
      expect(
         apisFrom("{ not json", { PUBLISHER_ADMIN_API_ENABLED: "false" })
            .adminApiEnabled,
      ).toBe(false);
   });

   it("answers the defaults for a config it cannot read, which the main server reports", () => {
      expect(apisFrom("{ not json")).toEqual(BOTH);
   });
});

/** Whether the APIs `apis` names may run with the variables `env` sets. */
function assertWith(apis: ServerApiSettings, env: Record<string, string>) {
   withSettings({ env }, () => assertServerApis(apis));
}

describe("assertServerApis", () => {
   it("lets both run, the admin API beside the main API", () => {
      expect(() =>
         assertWith(BOTH, {
            PUBLISHER_ADMIN_PORT: "4100",
            PUBLISHER_ADMIN_CATALOG_DATABASE: "postgres://h/ducklake",
         }),
      ).not.toThrow();
   });

   it("refuses an admin-only process with the admin API off", () => {
      expect(() =>
         assertWith(
            { ...BOTH, role: "admin", adminApiEnabled: false },
            { PUBLISHER_ADMIN_PORT: "4100" },
         ),
      ).toThrow("role is admin and adminApiEnabled is false");
   });

   it("lets a build process run the main API, with the admin API off or with no admin port", () => {
      expect(() => assertWith({ ...BOTH, role: "build" }, {})).not.toThrow();
      expect(() =>
         assertWith({ ...BOTH, role: "build", adminApiEnabled: false }, {}),
      ).not.toThrow();
   });

   it("refuses a build process with the admin API on and its port set", () => {
      expect(() =>
         assertWith(
            { ...BOTH, role: "build" },
            { PUBLISHER_ADMIN_PORT: "4100" },
         ),
      ).toThrow("role is build and PUBLISHER_ADMIN_PORT is set");
   });

   it("refuses a build process holding the admin catalog database, with or without the admin port or the admin API", () => {
      const catalog = {
         PUBLISHER_ADMIN_CATALOG_DATABASE: "postgres://h/ducklake",
      };
      const refusal =
         "role is build and PUBLISHER_ADMIN_CATALOG_DATABASE is set";
      for (const apis of [
         { ...BOTH, role: "build" as const },
         { ...BOTH, role: "build" as const, adminApiEnabled: false },
      ]) {
         expect(() => assertWith(apis, catalog)).toThrow(refusal);
         expect(() =>
            assertWith(apis, { ...catalog, PUBLISHER_ADMIN_PORT: "4100" }),
         ).toThrow(/role is build and PUBLISHER_ADMIN_/);
      }
      expect(() =>
         assertWith(
            { ...BOTH, role: "build" },
            { PUBLISHER_ADMIN_CATALOG_DATABASE: "" },
         ),
      ).not.toThrow();
   });

   it("refuses the admin API off with the admin port or the catalog database set", () => {
      const off = { ...BOTH, adminApiEnabled: false };
      expect(() => assertWith(off, { PUBLISHER_ADMIN_PORT: "4100" })).toThrow(
         "adminApiEnabled is false, but PUBLISHER_ADMIN_PORT is set.",
      );
      expect(() =>
         assertWith(off, {
            PUBLISHER_ADMIN_PORT: "4100",
            PUBLISHER_ADMIN_CATALOG_DATABASE: "postgres://h/ducklake",
         }),
      ).toThrow(
         "but PUBLISHER_ADMIN_PORT and PUBLISHER_ADMIN_CATALOG_DATABASE are set.",
      );
      expect(() => assertWith(off, { PUBLISHER_ADMIN_PORT: "" })).not.toThrow();
   });

   it("lets a process that runs syncs hold the catalog database with the admin API off, and refuses it without sync.command", () => {
      const off = { ...BOTH, role: "build" as const, adminApiEnabled: false };
      const catalog = {
         PUBLISHER_ADMIN_CATALOG_DATABASE: "postgres://h/ducklake",
      };
      withSettings(
         { file: { sync: { command: ["dlt-child"] } }, env: catalog },
         () => expect(() => assertServerApis(off)).not.toThrow(),
      );
      expect(() => assertWith({ ...off, role: "serve" }, catalog)).toThrow(
         "adminApiEnabled is false, but PUBLISHER_ADMIN_CATALOG_DATABASE is set. Without the admin API only a process with sync.command set may hold it.",
      );
      withSettings(
         {
            file: { sync: { command: ["dlt-child"] } },
            env: { ...catalog, PUBLISHER_ADMIN_PORT: "4100" },
         },
         () =>
            expect(() => assertServerApis(off)).toThrow(
               "adminApiEnabled is false, but PUBLISHER_ADMIN_PORT is set.",
            ),
      );
   });

   it("answers every combination of role, admin API, admin port, catalog database and sync.command", () => {
      const roles = ["serve", "build"] as const;
      for (const role of roles) {
         for (const adminApiEnabled of [true, false]) {
            for (const port of [false, true]) {
               for (const catalog of [false, true]) {
                  for (const syncs of [false, true]) {
                     const env: Record<string, string> = {
                        ...(port ? { PUBLISHER_ADMIN_PORT: "4100" } : {}),
                        ...(catalog
                           ? {
                                PUBLISHER_ADMIN_CATALOG_DATABASE:
                                   "postgres://h/ducklake",
                             }
                           : {}),
                     };
                     // The admin port never runs with the admin API off, nor beside a build.
                     const refused =
                        (port && (!adminApiEnabled || role === "build")) ||
                        (catalog &&
                           !syncs &&
                           (!adminApiEnabled || role === "build"));
                     const label = `${role} api=${adminApiEnabled} port=${port} catalog=${catalog} syncs=${syncs}`;
                     withSettings(
                        {
                           env,
                           ...(syncs
                              ? { file: { sync: { command: ["dlt-child"] } } }
                              : {}),
                        },
                        () => {
                           const run = () =>
                              assertServerApis({
                                 ...BOTH,
                                 role,
                                 adminApiEnabled,
                              });
                           if (refused) expect(run, label).toThrow();
                           else expect(run, label).not.toThrow();
                        },
                     );
                  }
               }
            }
         }
      }
   });

   it("refuses a build process the catalog database unless it runs syncs, with the admin API on too", () => {
      expect(() =>
         assertWith(
            { ...BOTH, role: "build" },
            { PUBLISHER_ADMIN_CATALOG_DATABASE: "postgres://h/ducklake" },
         ),
      ).toThrow(
         "role is build and PUBLISHER_ADMIN_CATALOG_DATABASE is set without sync.command",
      );
   });

   it("requires the admin port for role admin, and no declared environments", () => {
      const off = { ...BOTH, role: "admin" as const };
      expect(() => assertWith(off, {})).toThrow(
         "PUBLISHER_ADMIN_PORT is required.",
      );
      expect(() =>
         assertWith(
            { ...off, declaresEnvironments: true },
            { PUBLISHER_ADMIN_PORT: "4100" },
         ),
      ).toThrow("but the config declares some.");
      expect(() =>
         assertWith(off, { PUBLISHER_ADMIN_PORT: "4100" }),
      ).not.toThrow();
   });
});

describe("roleWarnings", () => {
   const warningsWith = (role: "serve" | "build" | "admin", env = {}) =>
      withSettings({ env }, () => roleWarnings(role));

   it("says a build process binds no MCP port when one is set", () => {
      expect(warningsWith("build", { PUBLISHER_MCP_PORT: "4041" })).toEqual([
         "role is build, which binds no MCP server, so PUBLISHER_MCP_PORT is not used.",
      ]);
   });

   it("says nothing for a build process with no MCP port set, or for another role", () => {
      expect(warningsWith("build")).toEqual([]);
      expect(warningsWith("serve", { PUBLISHER_MCP_PORT: "4041" })).toEqual([]);
   });
});
