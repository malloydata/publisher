// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a host asks of the contract of a version that the server holds, and what a
 * bind leaves of what its host said before.
 */

import { unloadVersion } from "../../test_helpers/unload_version";
import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   ContractLocationNotAllowedError,
   ContractLocationUnreadableError,
   InputsRefusedError,
} from "../../errors";
import { logger } from "../../logger";
import type { VersionRecord } from "../compile/saves/version_record";
import type { ContractServer } from "../../test_helpers/contract_server";
import { putContractLocation } from "../../test_helpers/contract_location";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { installSettings } from "../../test_helpers/settings_env";
import { makeKeyring, seal } from "../../storage/secret_cipher";
import { sha256Hex } from "../address/digest";
import type { StartingEnvironment } from "../environment/environment";
import { finishFinding } from "../inputs/binding_check";
import { withModel } from "../package/load_package";
import type { Package } from "../package/package";
import {
   packageLoadSignal,
   withPackageLoadDeadline,
} from "../sessions/package_load_deadline";
import { packageLoadProblems } from "../server_root/environment_store";

const FILES = {
   "orders.malloy": `source: orders is warehouse.table('orders') extend {
   measure: n is count()
}
source: customers is warehouse.table('customers') extend {
   measure: people is count()
}`,
};
const ORDERS = "run: orders -> n";
const KEY = ["pkg", "1.0.0"] as const;

let stand: HeldServer;
let server: ContractServer;
let hangs: Promise<void> | undefined;
let told: Partial<StartingEnvironment>;
let restore = () => {};
/** The load that each job for saves is a part of, by its signal. */
let ofLoads: (AbortSignal | undefined)[];
beforeEach(async () => {
   hangs = undefined;
   told = {};
   ofLoads = [];
   stand = await heldServer(
      (makeSaves) => (request) => {
         ofLoads.push(packageLoadSignal());
         return makeSaves({
            ...request,
            read: async (missing, stopped) => {
               await hangs;
               return request.read(missing, stopped);
            },
         });
      },
      () => told,
   );
   ({ server } = stand);
});
afterEach(async () => {
   restore();
   restore = () => {};
   await stand.close();
});

const versions = () => server.environment.getVersionService()!;
const row = () => versions().getVersion(...KEY);
const kept = () => server.store.getWholeVersionContract!("env-1", ...KEY);
const answer = (pkg: Package, query = ORDERS) =>
   withModel(pkg, "orders.malloy", (model) => answerTo(model!, query));
const thrownBy = (run: Promise<unknown>) =>
   run.then(
      () => undefined,
      (error: unknown) => error as Error,
   );
const reload = async (
   inputs: Parameters<typeof server.environment.reloadVersionInputs>[2],
) => server.environment.reloadVersionInputs("pkg", await row(), inputs);

/** The version's own contract as a file of its host's, captured at another time. */
async function hostsFile(
   /** The table that it says nothing of. */
   lacks?: string,
): Promise<{ location: string; hash: string }> {
   const forms = JSON.parse((await kept())!.file);
   forms.schema.capturedAt = "2026-01-01T00:00:00.000Z";
   forms.schema.inputs = forms.schema.inputs.filter(
      ({ handle }: { handle: string }) => handle !== lacks,
   );
   const text = JSON.stringify(forms);
   const location = path.join(await versions().folderPath(await row()), "..");
   const file = path.join(location, "hosts-contract.json");
   fs.writeFileSync(file, text);
   return { location: file, hash: sha256Hex(text) };
}

it("answers the contract that it captured to a reload with strict", async () => {
   await server.publish(FILES);
   const { contract, inputs, inferredContracts } = await reload({
      strict: true,
   });
   const { file } = (await kept())!;
   expect(contract!.schema).toEqual(JSON.parse(file).schema);
   expect(contract!.contractsMalloy).toContain("orders");
   expect(inputs).toHaveLength(2);
   expect(inferredContracts).toHaveLength(2);
});

it("takes over the contract that a reload names, by its hash", async () => {
   await server.publish(FILES);
   const own = (await kept())!.hash;
   const contract = await hostsFile();
   const wrong = await thrownBy(
      reload({ contract: { ...contract, hash: sha256Hex("another") } }),
   );
   expect(wrong).toBeInstanceOf(ContractLocationUnreadableError);
   expect(await kept()).toMatchObject({ hash: own });

   expect(await reload({ contract })).toEqual({});
   expect(await kept()).toMatchObject({ hash: contract.hash, named: true });
   expect(await answer(await server.loaded())).toMatchObject({
      rows: ['{"n":3}'],
   });
   expect((await thrownBy(reload({ strict: true })))?.message).toContain(
      "already has a contract",
   );
});

it("says what a version still waits for to a reload with strict, and answers once it is there", async () => {
   await server.warehouse.runSQL("ALTER TABLE customers RENAME TO away");
   const location = path.join(stand.directory, "source");
   fs.mkdirSync(location);
   fs.writeFileSync(
      path.join(location, "publisher.json"),
      '{"name":"pkg","version":"1.0.0"}',
   );
   fs.writeFileSync(
      path.join(location, "orders.malloy"),
      FILES["orders.malloy"],
   );
   await versions().publish(
      "pkg",
      (staging) => fs.promises.cp(location, staging, { recursive: true }),
      { sourceLocation: location, promotion: "on-publish", accepted: true },
   );
   const found = async () =>
      (await server.loaded()).getInputFindings().map(({ code }) => code);
   expect(await found()).toContain("load-contract-absent");
   const refused = await thrownBy(reload({ strict: true }));
   if (!(refused instanceof InputsRefusedError)) throw refused;
   expect(refused.message).toContain("1 of its inputs");
   expect(refused.findings.map(({ code }) => code)).toEqual([
      "load-table-missing",
   ]);
   await server.warehouse.runSQL("ALTER TABLE away RENAME TO customers");
   expect((await reload({ strict: true })).inputs).toHaveLength(2);
   expect(await found()).not.toContain("load-contract-absent");
});

it("knows by its hash the file of its host that a capture completed", async () => {
   await server.publish(FILES);
   const contract = await hostsFile("customers");
   expect(await reload({ contract })).toEqual({});
   const completed = await kept();
   expect(completed).toMatchObject({ named: false });
   fs.rmSync(contract.location);
   expect(await reload({ contract })).toEqual({});
   expect(await kept()).toEqual(completed);
   expect(await answer(await server.loaded())).toMatchObject({
      rows: ['{"n":3}'],
   });
});

it("answers from what the tables hold now over a contract of a later release, and leaves it", async () => {
   await server.publish(FILES);
   const { location } = await hostsFile();
   const forms = JSON.parse(fs.readFileSync(location, "utf8"));
   forms.schema.formatVersion = 2;
   const file = JSON.stringify(forms);
   fs.writeFileSync(location, file);
   const { store } = server;
   const whole = (await kept())!;
   let keeps = 0;
   await putContractLocation(
      server.db,
      ["env-1", ...KEY],
      location,
      (await row()).contentHash,
   );
   // One that this server kept before it went back, and one that its host keeps.
   for (const now of [{ ...whole, file }, null]) {
      told = {
         contracts: Object.assign(Object.create(store) as typeof store, {
            getWholeVersionContract: async () => now,
            keepWholeVersionContract: async () => {
               keeps++;
               return null;
            },
         }),
      };
      stand.held.release({
         environmentName: "e1",
         packageName: KEY[0],
         versionId: KEY[1],
      });
      unloadVersion(server.environment, ...KEY);
      const pkg = await server.loaded();
      expect(await answer(pkg)).toMatchObject({ rows: ['{"n":3}'] });
      expect(pkg.getInputFindings()).toMatchObject([
         { code: "load-contract-unreadable", severity: "warn" },
      ]);
   }
   expect(keeps).toBe(0);
   expect(await kept()).toEqual(whole);

   const { getWholeVersionContract } = store;
   store.getWholeVersionContract = async () => ({ ...whole, file });
   try {
      expect(
         await server.environment.storedVersionContract(
            KEY[0],
            (await row()) as never,
         ),
      ).toBeNull();
      const refused = await thrownBy(reload({ strict: true }));
      if (!(refused instanceof ContractLocationUnreadableError)) throw refused;
      expect(refused.why).toBe("format_unsupported");
   } finally {
      store.getWholeVersionContract = getWholeVersionContract;
   }
});

it("reads no contract from a place that its settings do not allow", async () => {
   const pkg = await server.publish(FILES);
   const own = (await kept())!.hash;
   const { location, hash } = await hostsFile();
   const outside = path.join(stand.directory, "contract.json");
   fs.copyFileSync(location, outside);
   const link = "https://host.example/contract.json?signature=s3cr3t";
   for (const contract of [{ location: outside, hash }, { location: link }]) {
      const refused = await thrownBy(
         versions().setManifest(...KEY, null, contract),
      );
      expect(refused).toBeInstanceOf(ContractLocationNotAllowedError);
      expect(refused!.message).not.toContain("s3cr3t");
      expect(await kept()).toMatchObject({ hash: own });
      expect(await server.loaded()).toBe(pkg);
   }
});

it("keeps what its host refused when a later bind says nothing of it", async () => {
   const pkg = await server.publish(FILES);
   const { inputs } = await server.contract();
   const { handle } = inputs.find((each) => each.handle.includes("orders"))!;
   const finding = finishFinding(
      {
         scope: "package",
         cause: "origin",
         code: "load-table-missing",
         severity: "error",
         message: "The host refuses it.",
         why: "It says so.",
      },
      { environment: "e1", package: "pkg", versionId: "1.0.0" },
      new Date(),
   );
   const refused = await versions().setManifest(...KEY, null, undefined, {
      generation: 1,
      handles: [
         {
            connectionName: "warehouse",
            handle,
            verdict: "refused",
            reason: "refused",
            findings: [finding],
         },
      ],
   });
   const isRefused = { refused: { name: "SourceRefusedError" } };
   expect(await answer(refused)).toMatchObject(isRefused);
   const later = await versions().setManifest(...KEY, null);
   expect(later).not.toBe(pkg);
   expect(await answer(later)).toMatchObject(isRefused);
   expect(await answer(later, "run: customers -> people")).toMatchObject({
      rows: ['{"people":2}'],
   });
});

it("binds again after a bind that ran out of time, whose work then ends", async () => {
   const pkg = await server.publish(FILES);
   const contract = await hostsFile("customers");
   const { promise, resolve } = Promise.withResolvers<void>();
   hangs = promise;
   ({ restore } = installSettings({
      env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "200" },
   }));
   const late = await thrownBy(versions().setManifest(...KEY, null, contract));
   expect(late?.name).toBe("PackageLoadTimeoutError");
   expect(await server.loaded()).toBe(pkg);
   restore();
   hangs = undefined;
   const bound = await versions().setManifest(...KEY, null, contract);
   resolve();
   await Bun.sleep(50);
   // What the host's file lacks was read, and is in the server's own.
   expect((await kept())!.hash).not.toBe(contract.hash);
   const { file } = (await kept())!;
   expect(JSON.parse(file).schema.inputs).toHaveLength(2);
   expect(await server.loaded()).toBe(bound);
   expect(await answer(bound)).toMatchObject({ rows: ['{"n":3}'] });
});

it("says of an input that this release cannot read its connection, and its table to the log alone", async () => {
   await server.publish(FILES);
   const contract = await server.contract();
   const strange = { ...contract.inputs[0]!, handle: "ledger", kind: "graph" };
   const { store } = server;
   await store.deleteVersionContract("env-1", ...KEY);
   await store.putCapturedVersionContract("env-1", ...KEY, {
      contentHash: (await row()).contentHash,
      contract: JSON.stringify({
         ...contract,
         inputs: [...contract.inputs, strange],
      }),
   });
   stand.held.release({
      environmentName: "e1",
      packageName: KEY[0],
      versionId: KEY[1],
   });
   unloadVersion(server.environment, ...KEY);
   const logged = spyOn(logger, "warn");
   try {
      const pkg = await server.loaded();
      const [finding] = pkg.getInputFindings();
      expect(finding).toMatchObject({ code: "load-contract-unreadable" });
      const said = JSON.stringify(finding);
      expect(said).toContain("an input on warehouse");
      expect(said).not.toContain("ledger");
      expect(JSON.stringify(logged.mock.calls)).toContain("ledger");
   } finally {
      logged.mockRestore();
   }
});

it("tells of a version whose connection has a secret that cannot be decrypted, though it answers", async () => {
   await server.publish(FILES);
   expect(packageLoadProblems("e1", server.environment)).toEqual([]);
   const password = seal(
      JSON.stringify("the-password"),
      makeKeyring("ab".repeat(32), undefined).current!,
      {
         table: "connections",
         rowId: "some-row",
         field: ["postgresConnection", "password"],
      },
   );
   Object.assign(server.environment, {
      apiConnections: [
         {
            name: "warehouse",
            type: "postgres",
            postgresConnection: { host: "db.invalid", password },
         },
      ],
   });
   const [problem, ...others] = packageLoadProblems("e1", server.environment);
   expect(others).toEqual([]);
   expect(problem).toMatchObject({ package: "pkg", versionId: "1.0.0" });
   expect(problem!.message).toStartWith('Connection "warehouse"');
   expect(problem!.message).toContain("postgresConnection.password");
   expect(problem!.message).toContain("store.secretsKey");
   expect(problem!.message).not.toContain(password);
   expect(problem).not.toHaveProperty("transient");
});

const recordNow = () =>
   server.environment.heldVersion(...KEY)!.record as VersionRecord;

it("makes a save that is gone for all who wait, and not as a part of the load that asked first", async () => {
   await server.publish(FILES);
   const pkg = await server.loaded();
   const [{ key }] = recordNow().current.compiled!.version.files as {
      key: string;
   }[];
   const files = fs
      .readdirSync(stand.directory, { recursive: true, encoding: "utf8" })
      .filter((file) => path.basename(file).includes(key!));
   expect(files.length).toBeGreaterThan(0);
   for (const file of files) fs.rmSync(path.join(stand.directory, file));
   ofLoads = [];
   const rows = await withPackageLoadDeadline("pkg", async () => {
      expect(packageLoadSignal()).toBeDefined();
      return await answer(pkg);
   });
   expect(rows).toMatchObject({ rows: ['{"n":3}'] });
   expect(ofLoads).toEqual([undefined]);
});

it("forgets what it asked of a database once the connection is edited, also with nothing stored", async () => {
   await server.publish(FILES);
   const factsNow = () => recordNow().current.factsOf("any");
   const facts = factsNow();
   expect(factsNow()).toBe(facts);
   stand.held.connectionsChanged("e1", new Set(["warehouse"]));
   expect(factsNow()).not.toBe(facts);
   expect(await answer(await server.loaded())).toMatchObject({
      rows: ['{"n":3}'],
   });
});
