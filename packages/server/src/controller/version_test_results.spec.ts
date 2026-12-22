// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import express from "express";
import fs from "fs";
import os from "os";
import path from "path";
import request from "supertest";
import type { Version } from "../storage/DatabaseInterface";
import { registerVersionRoutes } from "../routes/versions";
import { VersionController } from "./version.controller";
import { fakeOf } from "../test_helpers/store_fakes";
import type {
   ConfigFreezeReader,
   PackageLookup,
} from "../service/server_root/environment_ports";
import { testResults } from "../service/testing/results_store";
import { sharedResult } from "../service/testing/results";

// Archiving or deleting one version takes its test results with it, in
// memory and on disk, and leaves the package's other versions' alone.

const BASE = "/api/v0/environments/env/packages/pkg";

function row(versionId: string, archived = false): Version {
   const at = new Date("2026-01-01T00:00:00Z");
   return {
      versionId,
      environmentId: "env-1",
      packageName: "pkg",
      dirName: versionId,
      contentHash: "hash",
      sourceLocation: null,
      manifestPath: null,
      hostOwned: false,
      archived,
      archivedAt: null,
      promotedAt: null,
      demotedAt: null,
      description: null,
      gitCommitSha: null,
      gitRef: null,
      createdAt: at,
      updatedAt: at,
      revision: 1,
      seq: 1,
      origin: "publish",
      parentVersion: null,
      pinned: false,
   };
}

function server(packageRemoved = false) {
   const versions = {
      getVersion: async (_pkg: string, version: string) => row(version),
      latestOf: async () => "2.0.0",
      setArchived: async (_pkg: string, version: string, archived: boolean) =>
         row(version, archived),
      deleteVersion: async (_pkg: string, version: string) => ({
         version: row(version),
         packageRemoved,
      }),
   };
   const environment = {
      assertPackageSpelling: async () => {},
      assertNoPackageCaseConflict: async () => {},
      getVersionService: () => versions,
      getPackageStatus: () => ({}),
   };
   const app = express();
   app.use(express.json());
   registerVersionRoutes(
      app,
      "/api/v0/environments/:environmentName/packages/:packageName",
      new VersionController(
         fakeOf<PackageLookup & ConfigFreezeReader>({
            publisherConfigIsFrozen: false,
            getEnvironment: async () => environment,
         }),
      ),
   );
   return app;
}

const stored = sharedResult(
   {
      name: "orders.rows",
      subject: "orders",
      kind: "rows",
      status: "failed",
      severity: "error",
      failures: 1,
      maxFailures: 0,
      audience: "readers",
      runAs: "system",
      on: "data",
      tags: [],
      environment: "env",
      package: "pkg",
      durationMs: 1,
      message: "1 row",
      details: [],
      affects: [],
   },
   { id: "run-1", startedAt: "2026-12-10T00:00:00.000Z" },
);

describe("a version's test results follow the version", () => {
   let root: string;
   const file = (versionId: string) =>
      path.join(root, "env", "pkg", `${versionId.replace(/\./g, "%2E")}.json`);
   const held = (versionId: string) =>
      testResults.latest("env", "pkg", versionId, "sha").length;

   beforeEach(() => {
      root = fs.mkdtempSync(path.join(os.tmpdir(), "version-results-"));
      testResults.configure(root);
      for (const versionId of ["1.0.0", "2.0.0"]) {
         testResults.record(
            { environment: "env", package: "pkg", versionId },
            "sha",
            [stored],
         );
      }
      expect([held("1.0.0"), held("2.0.0")]).toEqual([1, 1]);
      expect(fs.existsSync(file("1.0.0"))).toBe(true);
   });
   afterEach(() => {
      testResults.configure(undefined);
      fs.rmSync(root, { recursive: true, force: true });
   });

   it("archiving a version forgets its results, and only its", async () => {
      const res = await request(server())
         .patch(`${BASE}/versions/1.0.0`)
         .send({ archived: true });
      expect(res.status).toBe(200);
      expect([held("1.0.0"), held("2.0.0")]).toEqual([0, 1]);
      expect(fs.existsSync(file("1.0.0"))).toBe(false);
      expect(fs.existsSync(file("2.0.0"))).toBe(true);
   });

   it("putting a version back in service forgets nothing", async () => {
      const res = await request(server())
         .patch(`${BASE}/versions/1.0.0`)
         .send({ archived: false });
      expect(res.status).toBe(200);
      expect([held("1.0.0"), held("2.0.0")]).toEqual([1, 1]);
   });

   it("deleting a version forgets its results, and only its", async () => {
      const res = await request(server()).delete(`${BASE}/versions/2.0.0`);
      expect(res.status).toBe(200);
      expect([held("1.0.0"), held("2.0.0")]).toEqual([1, 0]);
      expect(fs.existsSync(file("2.0.0"))).toBe(false);
      expect(fs.existsSync(file("1.0.0"))).toBe(true);
   });

   it("deleting the version that took the package forgets every version's", async () => {
      const res = await request(server(true)).delete(`${BASE}/versions/2.0.0`);
      expect(res.status).toBe(200);
      expect([held("1.0.0"), held("2.0.0")]).toEqual([0, 0]);
   });
});
