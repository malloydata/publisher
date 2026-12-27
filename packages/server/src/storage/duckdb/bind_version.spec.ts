// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What a host binds a version to: the version's row and its contract's, together.
import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import { sha256Hex } from "../../service/address/digest";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import type {
   ResourceRepository,
   VersionBindWrite,
   VersionContractStore,
} from "../DatabaseInterface";
import { createDuckDBRepository } from "./DuckDBRepository";

const KEY = ["env-1", "sales", "1.0.0"] as const;
const FILE = '{"a":1}';
const LOCATION = "https://files.example.com/contracts/c.json";
const NAMED = {
   file: FILE,
   hash: sha256Hex(FILE),
   location: LOCATION,
   inputsHash: "inputs-1",
};

let close: () => Promise<void>;
let db: Awaited<ReturnType<typeof openSpecCatalog>>["db"];
let repo: ResourceRepository & Required<VersionContractStore>;
beforeEach(async () => {
   const catalog = await openSpecCatalog();
   close = () => catalog.close();
   db = catalog.db;
   repo = createDuckDBRepository(db) as typeof repo;
   await catalog.db.run(
      "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES ('env-1', 'env', '/env', now(), now())",
   );
   await repo.createPackage({ environmentId: "env-1", name: "sales" });
   await publish("1.0.0");
});
afterEach(() => close());

const publish = (versionId: string) =>
   repo.commitPublish(
      {
         versionId,
         environmentId: "env-1",
         packageName: "sales",
         dirName: versionId,
         contentHash: "content-1",
         sourceLocation: "/src",
         manifestPath: null,
         description: "",
      },
      () => true,
   );
const boundTo = (over: Partial<VersionBindWrite> = {}, content = "content-1") =>
   repo.bindVersion(...KEY, content, {
      manifestPath: "s3://b/m.json",
      hostOwned: true,
      ...over,
   });
const bind = async (...to: Parameters<typeof boundTo>) =>
   (await boundTo(...to))?.version;

it("writes the manifest, its owner and the contract that the host names", async () => {
   const before = (await repo.getVersion(...KEY))!;
   const bound = await bind({ namedContract: NAMED });
   expect(bound).toMatchObject({
      manifestPath: "s3://b/m.json",
      hostOwned: true,
      owner: "host:legacy",
      revision: before.revision + 1,
   });
   expect(await repo.getVersion(...KEY)).toEqual(bound!);
   expect(await repo.getWholeVersionContract(...KEY)).toMatchObject({
      hash: NAMED.hash,
      named: true,
   });

   // One that names no contract leaves it, and a host's stays a host's.
   const next = await bind({ manifestPath: null, hostOwned: false });
   expect(next).toMatchObject({ manifestPath: null, hostOwned: true });
   expect(await repo.getWholeVersionContract(...KEY)).toMatchObject({
      hash: NAMED.hash,
   });
});

it("puts the contract that completes a host's file in the place of the one before", async () => {
   const whole = (text: string) => ({
      text,
      inputsHash: "inputs-2",
      capturedAt: new Date("2026-12-25T10:00:00.000Z"),
   });
   await repo.keepWholeVersionContract(...KEY, "content-1", whole('{"b":1}'));
   await bind({ contractLocation: LOCATION, wholeContract: whole('{"b":2}') });
   expect(await repo.getWholeVersionContract(...KEY)).toMatchObject({
      file: '{"schema":{"b":2}}',
      named: false,
   });
   // A release before this one reads the file that its host names.
   expect(await repo.getVersionContract(...KEY)).toMatchObject({
      contract: null,
      contractLocation: LOCATION,
   });
});

it("keeps the contract that the version has when only its location is new", async () => {
   await bind({ namedContract: NAMED });
   const before = await repo.getWholeVersionContract(...KEY);
   const contractLocation = "https://files.example.com/contracts/moved.json";
   await bind({ contractLocation });
   expect(await repo.getWholeVersionContract(...KEY)).toEqual(before);
   expect(await repo.getVersionContract(...KEY)).toMatchObject({
      contractLocation,
   });
});

it("does not mark a version that its bind leaves to this server", async () => {
   const bound = await bind({ manifestPath: null, hostOwned: false });
   expect(bound).toMatchObject({ hostOwned: false, owner: "standalone" });
});

it("writes nothing for other content, an archived version or one that is gone", async () => {
   const before = await repo.getVersion(...KEY);
   expect(await bind({ namedContract: NAMED }, "content-2")).toBeUndefined();
   expect(await repo.getVersion(...KEY)).toEqual(before);
   expect(await repo.getWholeVersionContract(...KEY)).toBeNull();

   await publish("2.0.0");
   await repo.setVersionArchived(...KEY, true);
   expect(await bind({ namedContract: NAMED })).toBeUndefined();
   expect(await repo.getWholeVersionContract(...KEY)).toBeNull();

   await repo.deleteVersion(...KEY);
   expect(await bind()).toBeUndefined();
});

it("writes what the request sets of the package with the bind, or none of it", async () => {
   const ofPackage = { packageDescription: "new", isLatestIfNone: true };
   const thePackage = async () =>
      (await repo.getPackageByName("env-1", "sales"))!;
   // Its first publish made it the latest.
   expect((await boundTo(ofPackage))!.promoted).toBe(false);
   expect(await thePackage()).toMatchObject({
      description: "new",
      latestVersion: "1.0.0",
   });

   await db.run("UPDATE packages SET latest_version = NULL");
   const { promoted, version } = (await boundTo(ofPackage))!;
   expect(promoted).toBe(true);
   expect(await repo.getVersion(...KEY)).toEqual(version);
   expect((await thePackage()).latestVersion).toBe("1.0.0");

   const transaction = db.transaction.bind(db);
   const failing = spyOn(db, "transaction").mockImplementation((fn) =>
      transaction((tx) => {
         const run = tx.run.bind(tx);
         tx.run = async (sql, params) => {
            if (sql.startsWith("UPDATE packages")) throw new Error("disk");
            return run(sql, params);
         };
         return fn(tx);
      }),
   );
   try {
      await expect(
         bind({
            packageDescription: "newer",
            manifestPath: null,
            namedContract: NAMED,
         }),
      ).rejects.toThrow("disk");
   } finally {
      failing.mockRestore();
   }
   expect((await thePackage()).description).toBe("new");
   expect(await repo.getVersion(...KEY)).toEqual(version);
   expect(await repo.getWholeVersionContract(...KEY)).toBeNull();
});
