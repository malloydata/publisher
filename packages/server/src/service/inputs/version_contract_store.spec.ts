// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Where a published version's input contract lives (docs/inputs.md, §2):
// standalone, in publisher.db, captured by the version's publish and read by
// its later loads; behind a host, at the `contractLocation` a placement names,
// read in place of a capture; and the host's one-time capture load.
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { BadRequestError } from "../../errors";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import type {
   ResourceRepository,
   VersionContractStore,
} from "../../storage/DatabaseInterface";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "../environment";
import { parsePackageName, VersionRef } from "../identity";
import type { Package } from "../package";

const ENV_ID = "env-1";
const PKG = "sales";

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let store: VersionContractStore;
const opened: Environment[] = [];

function source(version: string): string {
   const dir = path.join(root, "sources", version);
   writePackageFiles(
      dir,
      {
         "model.malloy": `source: numbers is duckdb.sql("SELECT 1 AS answer, 'x' AS label")\n`,
      },
      { manifest: { name: PKG, version } },
   );
   return dir;
}

async function newEnvironment(): Promise<Environment> {
   const env = await Environment.create("testEnv", envPath, []);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      contracts: store,
   });
   opened.push(env);
   return env;
}

async function publish(
   env: Environment,
   location: string,
   contractLocation?: string,
): Promise<Package> {
   return (
      await env.getVersionService()!.publish(
         PKG,
         async (stagingPath) => {
            await fs.promises.cp(location, stagingPath, { recursive: true });
         },
         {
            sourceLocation: location,
            promotion: "on-publish",
            ...(contractLocation ? { contractLocation } : {}),
         },
      )
   ).loaded;
}

async function version(env: Environment, versionId: string): Promise<Package> {
   return env.getPackage(parsePackageName(PKG), false, {
      versionId: VersionRef.parse(versionId),
   });
}

beforeEach(async () => {
   ({ root, envPath, db, repo } = await openTempStorage("version-contracts-", {
      id: ENV_ID,
      name: "testEnv",
   }));
   store = repo as VersionContractStore;
});

afterEach(async () => {
   opened.splice(0);
   await disposeTempStorage({ db, root });
});

describe("a version's input contract, standalone", () => {
   it("is captured by its publish, kept in publisher.db, and read by its next load", async () => {
      const published = await publish(await newEnvironment(), source("1.0.0"));
      const captured = published.getInputContract();
      expect(captured?.inputs.map((i) => i.kind)).toEqual(["sql"]);
      expect(published.inputsAnswer().contract?.contractsMalloy).toContain(
         "answer :: number",
      );

      const row = await store.getVersionContract(ENV_ID, PKG, "1.0.0");
      const versionRow = await repo.getVersion(ENV_ID, PKG, "1.0.0");
      expect(row?.contentHash).toBe(versionRow!.contentHash);
      expect(JSON.parse(row!.contract!)).toEqual(captured);
      expect(row?.contractsMalloy).toContain("answer :: number");

      // A restart: the version compiles from its registry row, with the
      // contract it stored, and captures none.
      const restarted = await version(await newEnvironment(), "1.0.0");
      expect(restarted.getInputContract()).toEqual(captured);
      expect(restarted.capturedInputContract()).toBe(false);
      expect(restarted.inputsAnswer().contract).toBeUndefined();
   });

   it("is not read for content other than the one it was captured from", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      const row = (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))!;
      const marked = {
         ...JSON.parse(row.contract!),
         capturedAt: "2001-01-01T00:00:00.000Z",
      };
      await store.putCapturedVersionContract(ENV_ID, PKG, "1.0.0", {
         contentHash: "other-content",
         contract: JSON.stringify(marked),
         contractsMalloy: "",
         capturedAt: marked.capturedAt,
      });
      const restarted = await version(await newEnvironment(), "1.0.0");
      expect(restarted.capturedInputContract()).toBe(true);
      expect(restarted.getInputContract()?.capturedAt).not.toBe(
         marked.capturedAt,
      );
   });

   it("goes with its version", async () => {
      const env = await newEnvironment();
      await publish(env, source("1.0.0"));
      await publish(env, source("2.0.0"));
      await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
      // The delete's hook runs after it returns.
      await new Promise((r) => setTimeout(r, 50));
      expect(await store.getVersionContract(ENV_ID, PKG, "1.0.0")).toBeNull();
      expect(
         await store.getVersionContract(ENV_ID, PKG, "2.0.0"),
      ).not.toBeNull();
   });
});

describe("a version's input contract, behind a host", () => {
   it("is read from the contractLocation a placement names, in place of a capture", async () => {
      // What a first publish returned, kept by the host with a marker.
      const first = await publish(await newEnvironment(), source("1.0.0"));
      const forms = first.inputsAnswer().contract!;
      const hosted = path.join(root, "hosted-contract.json");
      fs.writeFileSync(
         hosted,
         JSON.stringify({
            ...forms,
            machine: {
               ...forms.machine,
               capturedAt: "2001-01-01T00:00:00.000Z",
            },
         }),
      );
      const placed = await publish(
         await newEnvironment(),
         source("1.1.0"),
         hosted,
      );
      expect(placed.capturedInputContract()).toBe(false);
      expect(placed.getInputContract()?.capturedAt).toBe(
         "2001-01-01T00:00:00.000Z",
      );
      expect(placed.inputsAnswer().contract).toBeUndefined();
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "1.1.0"))
            ?.contractLocation,
      ).toBe(hosted);
      // A restart reads the location again.
      const restarted = await version(await newEnvironment(), "1.1.0");
      expect(restarted.getInputContract()?.capturedAt).toBe(
         "2001-01-01T00:00:00.000Z",
      );
   });

   it("refuses, as the caller's, a contractLocation with nothing at it", async () => {
      const env = await newEnvironment();
      await expect(
         publish(env, source("1.0.0"), path.join(root, "absent.json")),
      ).rejects.toBeInstanceOf(BadRequestError);
   });

   it("refuses a contractLocation that holds no contract", async () => {
      const bad = path.join(root, "not-a-contract.json");
      fs.writeFileSync(bad, JSON.stringify({ hello: "world" }));
      const env = await newEnvironment();
      await expect(publish(env, source("1.0.0"), bad)).rejects.toBeInstanceOf(
         BadRequestError,
      );
   });

   it("loads a host's version with no contract live, and captures it once on the capture load", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      // A version a host owns, with no contract: as one published before
      // contracts existed.
      await repo.markVersionHostOwned(ENV_ID, PKG, "1.0.0");
      await store.deleteVersionContract(ENV_ID, PKG, "1.0.0");

      const env = await newEnvironment();
      const served = await version(env, "1.0.0");
      expect(served.getInputContract()).toBeUndefined();

      const row = (await repo.getVersion(ENV_ID, PKG, "1.0.0"))!;
      const answer = await env.captureVersionContract(PKG, row, served);
      expect(answer.contract?.contractsMalloy).toContain("answer :: number");
      expect(answer.inferredContracts?.length).toBe(1);
      expect(
         (await store.getVersionContract(ENV_ID, PKG, "1.0.0"))?.contentHash,
      ).toBe(row.contentHash);
      // Once only.
      await expect(
         env.captureVersionContract(PKG, row, served),
      ).rejects.toBeInstanceOf(BadRequestError);
   });
});
