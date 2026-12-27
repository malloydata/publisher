// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The contract file that a version's host names, in the store.
import { afterEach, beforeEach, expect, it } from "bun:test";
import { sha256Hex } from "../../service/address/digest";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import type { CatalogDriver } from "../catalog_driver";
import type {
   NamedVersionContract,
   ResourceRepository,
   VersionContractStore,
} from "../DatabaseInterface";
import { createDuckDBRepository } from "./DuckDBRepository";

const KEY = ["env-1", "sales", "1.0.0"] as const;
const AT = new Date("2026-12-25T10:00:00.000Z");
const FILE = '{ "schema" : {"a":1} }\n';
const NAMED: NamedVersionContract = {
   file: FILE,
   hash: sha256Hex(FILE),
   location: "https://files.example.com/contracts/c.json",
   inputsHash: "inputs-1",
};

let db: CatalogDriver;
let close: () => Promise<void>;
let repo: ResourceRepository & Required<VersionContractStore>;

beforeEach(async () => {
   const catalog = await openSpecCatalog();
   ({ db } = catalog);
   close = () => catalog.close();
   repo = createDuckDBRepository(db) as typeof repo;
   await db.run(
      "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES ('env-1', 'env', '/env', now(), now())",
   );
   await repo.createPackage({ environmentId: "env-1", name: "sales" });
});
afterEach(() => close());

const publish = (
   options: Parameters<ResourceRepository["commitPublish"]>[2] = {},
) =>
   repo.commitPublish(
      {
         versionId: "1.0.0",
         environmentId: "env-1",
         packageName: "sales",
         dirName: "1.0.0",
         contentHash: "content-1",
         sourceLocation: "/src",
         manifestPath: null,
         description: "",
      },
      () => true,
      options,
   );
const name = (
   over: Partial<NamedVersionContract> = {},
   content = "content-1",
) => repo.nameVersionContract(...KEY, content, { ...NAMED, ...over });
const whole = () => repo.getWholeVersionContract(...KEY);
const old = () => repo.getVersionContract(...KEY);

it("is kept as the host wrote it, with its hash, and is the host's", async () => {
   await publish();
   expect(await name()).toBe(true);
   expect(await whole()).toMatchObject({
      hash: sha256Hex(FILE),
      named: true,
      inputsHash: "inputs-1",
      capturedAt: null,
   });
   const row = await db.get<{ contract_file: string }>(
      "SELECT contract_file FROM version_contracts",
      [],
   );
   expect(row?.contract_file).toBe(FILE);
   // 0.30.x reads the location, and no capture beside it.
   expect(await old()).toEqual({
      contentHash: "content-1",
      contract: null,
      contractLocation: NAMED.location,
   });
});

it("takes the place of a capture, whose old column stays, and of one named before", async () => {
   await publish({
      wholeContract: {
         text: '{"b":2}',
         inputsHash: "inputs-0",
         capturedAt: AT,
      },
   });
   const captured = (await whole())!;
   expect(captured.named).toBe(false);
   await name();
   expect(await whole()).toMatchObject({ hash: NAMED.hash, named: true });
   expect((await old())?.contract).toBe('{"b":2}');
   // Naming this server's own capture keeps when it was captured.
   const own = { hash: captured.hash, inputsHash: "inputs-0" };
   await repo.deleteVersionContract(...KEY);
   await repo.keepWholeVersionContract(...KEY, "content-1", {
      text: '{"b":2}',
      inputsHash: "inputs-0",
      capturedAt: AT,
   });
   await name(own);
   expect(await whole()).toMatchObject({ named: true, capturedAt: AT });
});

it("is no whole contract where it lacks an input", async () => {
   await publish();
   expect(await name({ inputsHash: null })).toBe(true);
   expect(await whole()).toBeNull();
   expect((await old())?.contractLocation).toBe(NAMED.location);
});

it("keeps what the version's capture asked for", async () => {
   await publish({ captureRequests: "[1]" });
   await name({ inputsHash: null });
   expect(await repo.getCaptureRequests(...KEY)).toBe("[1]");
});

it("is written with the version's row, whole or not, with what was asked for", async () => {
   await publish({ namedContract: NAMED });
   expect(await whole()).toMatchObject({ hash: NAMED.hash, named: true });
   await db.run("DELETE FROM version_contracts");
   await db.run("DELETE FROM versions");
   await publish({
      namedContract: { ...NAMED, inputsHash: null },
      captureRequests: "[1]",
   });
   expect(await whole()).toBeNull();
   expect((await old())?.contractLocation).toBe(NAMED.location);
   expect(await repo.getCaptureRequests(...KEY)).toBe("[1]");
});

it("is not written for a version that is gone or has other content", async () => {
   expect(await name()).toBe(false);
   await publish();
   expect(await name({}, "content-2")).toBe(false);
   expect(await old()).toBeNull();
});
