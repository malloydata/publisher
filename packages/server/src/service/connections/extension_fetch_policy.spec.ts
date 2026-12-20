// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import path from "path";
import sinon from "sinon";
import { getExtensionFetchPolicy } from "../../config";
import { installSettings } from "../../test_helpers/settings_env";
import { buildEnvironmentMalloyConfig } from "./connection";
import { applyExtensionSessionSettings } from "../duckdb/duckdb_session_setup";

let restoreSettings: (() => void) | undefined;

/** Make `env` the only variables the settings were loaded from. */
function installEnv(env: Record<string, string>): void {
   restoreSettings?.();
   // No memory limit, so the statements asserted are the extension pins'
   // (and the allocator threshold every session gets).
   restoreSettings = installSettings({
      env: { PUBLISHER_DUCKDB_MEMORY_LIMIT: "off", ...env },
   }).restore;
}

afterEach(() => {
   restoreSettings?.();
   restoreSettings = undefined;
});

describe("getExtensionFetchPolicy", () => {
   it("defaults to on-demand when unset or empty", () => {
      installEnv({});
      expect(getExtensionFetchPolicy()).toBe("on-demand");
      installEnv({ EXTENSION_FETCH_POLICY: "   " });
      expect(getExtensionFetchPolicy()).toBe("on-demand");
   });

   it("accepts the two policies case-insensitively", () => {
      installEnv({ EXTENSION_FETCH_POLICY: "local-only" });
      expect(getExtensionFetchPolicy()).toBe("local-only");
      installEnv({ EXTENSION_FETCH_POLICY: "On-Demand" });
      expect(getExtensionFetchPolicy()).toBe("on-demand");
   });

   it("throws loudly on an unrecognised value", () => {
      installEnv({ EXTENSION_FETCH_POLICY: "offline" });
      expect(() => getExtensionFetchPolicy()).toThrow(
         'duckdb.extensionFetchPolicy from EXTENSION_FETCH_POLICY: expected one of "on-demand" or "local-only", got "offline"',
      );
   });
});

describe("EXTENSION_FETCH_POLICY=local-only extension loading", () => {
   const envPath = path.join(process.cwd(), "test-extension-policy");

   beforeEach(async () => {
      await fs.mkdir(envPath, { recursive: true });
   });
   afterEach(async () => {
      sinon.restore();
      await fs.rm(envPath, { recursive: true, force: true }).catch(() => {});
   });

   it("never runs INSTALL and raises a loud, actionable error when a required extension is missing", async () => {
      installEnv({ EXTENSION_FETCH_POLICY: "local-only" });

      // Session PRAGMAs and metadata probes succeed; the first extension LOAD
      // fails, simulating an extension that was never baked into the image.
      const runSQL = sinon
         .stub(DuckDBConnection.prototype, "runSQL")
         .resolves({ rows: [] } as never);
      runSQL
         .withArgs(sinon.match(/^LOAD ducklake/))
         .rejects(new Error('Extension "ducklake" not found'));

      const config = buildEnvironmentMalloyConfig(
         [
            {
               name: "ducklake_localonly",
               type: "ducklake",
               ducklakeConnection: {
                  catalog: {
                     postgresConnection: {
                        host: "192.0.2.1",
                        port: 5432,
                        userName: "nobody",
                        password: "nobody",
                        databaseName: "catalog",
                     },
                  },
                  storage: {
                     bucketUrl: "s3://test-bucket",
                     s3Connection: {
                        accessKeyId: "test",
                        secretAccessKey: "test",
                     },
                  },
               },
            },
         ] as never,
         envPath,
      );

      await expect(
         config.malloyConfig.connections.lookupConnection("ducklake_localonly"),
      ).rejects.toThrow(/local-only.*ducklake|ducklake.*local-only/s);

      // local-only must never issue an INSTALL — not even for a missing extension.
      const ranInstall = runSQL
         .getCalls()
         .some((c) => /^\s*INSTALL\s/i.test(String(c.args[0])));
      expect(ranInstall).toBe(false);

      // And it did pin implicit auto-install off on the session (item 3).
      const setAutoinstallOff = runSQL
         .getCalls()
         .some((c) =>
            /autoinstall_known_extensions\s*=\s*false/i.test(String(c.args[0])),
         );
      expect(setAutoinstallOff).toBe(true);

      await config.releaseConnections().catch(() => {});
   });
});

describe("applyExtensionSessionSettings", () => {
   afterEach(() => {
      sinon.restore();
   });

   // Minimal stand-in — the helper only ever calls runSQL.
   const mockConn = (runSQL: sinon.SinonStub) =>
      ({ runSQL }) as unknown as DuckDBConnection;

   it("pins autoinstall off (autoload on) under local-only", async () => {
      installEnv({ EXTENSION_FETCH_POLICY: "local-only" });
      const runSQL = sinon.stub().resolves({ rows: [] });
      await applyExtensionSessionSettings(mockConn(runSQL));
      const sql = runSQL.getCalls().map((c) => String(c.args[0]));
      expect(
         sql.some((s) => /autoinstall_known_extensions\s*=\s*false/i.test(s)),
      ).toBe(true);
      expect(
         sql.some((s) => /autoload_known_extensions\s*=\s*true/i.test(s)),
      ).toBe(true);
   });

   it("pins no extension setting on a generic session under on-demand", async () => {
      installEnv({});
      const runSQL = sinon.stub().resolves({ rows: [] });
      await applyExtensionSessionSettings(mockConn(runSQL));
      // Only the session's allocator flush threshold, which every session gets.
      expect(runSQL.getCalls().map((c) => String(c.args[0]))).toEqual([
         "SET allocator_bulk_deallocation_flush_threshold = '64MB'",
      ]);
   });

   it("pins a tier session even under on-demand (alwaysDisableAutoinstall)", async () => {
      installEnv({});
      const runSQL = sinon.stub().resolves({ rows: [] });
      await applyExtensionSessionSettings(mockConn(runSQL), {
         alwaysDisableAutoinstall: true,
      });
      expect(
         runSQL
            .getCalls()
            .some((c) =>
               /autoinstall_known_extensions\s*=\s*false/i.test(
                  String(c.args[0]),
               ),
            ),
      ).toBe(true);
   });

   it("pins each connection only once (dedup)", async () => {
      installEnv({ EXTENSION_FETCH_POLICY: "local-only" });
      const runSQL = sinon.stub().resolves({ rows: [] });
      const conn = mockConn(runSQL);
      await applyExtensionSessionSettings(conn);
      await applyExtensionSessionSettings(conn);
      // The flush threshold and the two pins, from the first call only.
      expect(runSQL.callCount).toBe(3);
   });

   it("fails closed under local-only when the pin cannot be applied", async () => {
      installEnv({ EXTENSION_FETCH_POLICY: "local-only" });
      const runSQL = sinon.stub().rejects(new Error("pragma unsupported"));
      await expect(
         applyExtensionSessionSettings(mockConn(runSQL)),
      ).rejects.toThrow(/PUBLISHER_DUCKDB_EXTENSION_FETCH_POLICY=local-only/);
   });

   it("does NOT fail a tier attach under on-demand when the pin fails", async () => {
      installEnv({});
      const runSQL = sinon.stub().rejects(new Error("pragma unsupported"));
      // Resolves (warn-and-continue), does not throw.
      await applyExtensionSessionSettings(mockConn(runSQL), {
         alwaysDisableAutoinstall: true,
      });
      expect(runSQL.callCount).toBeGreaterThan(0);
   });
});

describe("EXTENSION_FETCH_POLICY=on-demand (default) — no behaviour change", () => {
   const envPath = path.join(process.cwd(), "test-extension-policy-ondemand");

   beforeEach(async () => {
      await fs.mkdir(envPath, { recursive: true });
   });
   afterEach(async () => {
      sinon.restore();
      await fs.rm(envPath, { recursive: true, force: true }).catch(() => {});
   });

   it("leaves autoinstall at DuckDB's default on a generic attach session", async () => {
      // Default policy: an ordinary DuckDB connection with an attachment must
      // behave exactly as before — Publisher installs the attachment's extension
      // explicitly, but it must NOT disable DuckDB's implicit auto-install (that
      // would regress a user whose query references an un-provisioned extension).
      installEnv({});

      const runSQL = sinon
         .stub(DuckDBConnection.prototype, "runSQL")
         .resolves({ rows: [] } as never);

      const config = buildEnvironmentMalloyConfig(
         [
            {
               name: "gen_duck",
               type: "duckdb",
               duckdbConnection: {
                  attachedDatabases: [
                     {
                        name: "pg_attached",
                        type: "postgres",
                        postgresConnection: {
                           connectionString: "postgresql://localhost/test",
                        },
                     },
                  ],
               },
            },
         ] as never,
         envPath,
      );

      await config.malloyConfig.connections.lookupConnection("gen_duck");

      const issued = runSQL.getCalls().map((c) => String(c.args[0]));
      // The attachment path ran (postgres explicitly installed)...
      expect(issued.some((sql) => /^\s*INSTALL\s+postgres/i.test(sql))).toBe(
         true,
      );
      // ...but implicit auto-install was left untouched — no behaviour change.
      expect(
         issued.some((sql) =>
            /autoinstall_known_extensions\s*=\s*false/i.test(sql),
         ),
      ).toBe(false);

      await config.releaseConnections().catch(() => {});
   });
});

// The `aws` extension implements PROVIDER credential_chain, and a chain secret
// resolves when it is CREATEd rather than on first object access — so the load
// has to happen first or the attach fails. The DuckLake attach path loads `aws`
// unconditionally; this generic path reaches the same `attachCloudStorage`
// through the handler table and does not, which is why the load lives with the
// secret rather than with the caller.
describe("credential_chain loads the aws extension before the secret", () => {
   const envPath = path.join(process.cwd(), "test-extension-policy-chain");

   beforeEach(async () => {
      await fs.mkdir(envPath, { recursive: true });
   });
   afterEach(async () => {
      sinon.restore();
      await fs.rm(envPath, { recursive: true, force: true }).catch(() => {});
   });

   const attachGenericS3 = async (
      s3Connection: Record<string, unknown>,
   ): Promise<string[]> => {
      const runSQL = sinon
         .stub(DuckDBConnection.prototype, "runSQL")
         .resolves({ rows: [] } as never);
      const config = buildEnvironmentMalloyConfig(
         [
            {
               name: "duckdb_generic_s3",
               type: "duckdb",
               duckdbConnection: {
                  attachedDatabases: [
                     { name: "root", type: "s3", s3Connection },
                  ],
               },
            },
         ] as never,
         envPath,
      );
      await config.malloyConfig.connections.lookupConnection(
         "duckdb_generic_s3",
      );
      await config.releaseConnections().catch(() => {});
      return runSQL.getCalls().map((c) => String(c.args[0]));
   };

   it("issues LOAD aws ahead of CREATE SECRET on the generic attach path", async () => {
      const sql = await attachGenericS3({ provider: "credential_chain" });
      const loadedAws = sql.findIndex((s) => /^\s*LOAD aws/i.test(s));
      const createdSecret = sql.findIndex((s) =>
         /CREATE OR REPLACE SECRET/i.test(s),
      );
      expect(loadedAws).toBeGreaterThanOrEqual(0);
      expect(createdSecret).toBeGreaterThanOrEqual(0);
      expect(loadedAws).toBeLessThan(createdSecret);
   });

   it("does not load aws for a key-based attachment", async () => {
      const sql = await attachGenericS3({
         accessKeyId: "AKIA",
         secretAccessKey: "shhh",
      });
      expect(sql.some((s) => /CREATE OR REPLACE SECRET/i.test(s))).toBe(true);
      expect(sql.some((s) => /^\s*LOAD aws/i.test(s))).toBe(false);
   });

   // `aws` is baked into the image, so naming it does not reach the network and
   // stays inside the policy. If it is ever dropped from the bake list, this is
   // the test that should start failing.
   it("never issues INSTALL aws under local-only", async () => {
      installEnv({ EXTENSION_FETCH_POLICY: "local-only" });
      const sql = await attachGenericS3({ provider: "credential_chain" });
      expect(sql.some((s) => /^\s*LOAD aws/i.test(s))).toBe(true);
      expect(sql.some((s) => /^\s*INSTALL\s/i.test(s))).toBe(false);
   });
});
