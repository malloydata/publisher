// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Two environments whose names differ only in letter case (`Sales` and
 * `sales`), which a store written before 0.29.0 may hold, share one folder on
 * a case-insensitive file system (the default on macOS and Windows). Deleting
 * one leaves that folder and every file in it, and the other is served
 * through the delete and through later starts. On a case-sensitive file
 * system the same sharing is made here with a link, and one case leaves the
 * folders apart. The same through the HTTP route, on both catalogs and with
 * stored tables: tests/integration/durability/
 * environment_case_twin.integration.spec.ts.
 */

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { FrozenConfigError, type PackageVersionError } from "../../errors";
import {
   bootDomainServer,
   type DomainServer,
} from "../../test_helpers/domain_harness";
import { answerTo } from "../../test_helpers/every_query";
import { installSettings } from "../../test_helpers/settings_env";
import { parsePackageName, VersionRef } from "../core/identity";
import { withModel } from "../package/load_package";

let server: DomainServer;
afterEach(() => server?.close());

const answering = (n: number) =>
   `source: numbers is duckdb.sql("SELECT ${n} AS answer")\n`;
const data = () => path.join(server.serverRoot, "publisher_data");

/** Every package file under the shared folder, by path. */
const files = (folder: string) =>
   (fs.readdirSync(path.join(data(), folder), { recursive: true }) as string[])
      .map((file) => file.split(path.sep).join("/"))
      .filter((file) => !file.startsWith(".") && file.endsWith(".malloy"))
      .sort();

/** A server holding `first`, with package `both` 1.0.0, whose folder is spelled as it is. */
async function serverWith(first: string): Promise<void> {
   server = await bootDomainServer([{ name: first, packages: ["both"] }]);
}

/**
 * Add `name` as a store from an earlier release holds it: through the boot's
 * path, which a create's case check does not run on. It shares `folder`.
 */
async function addTwin(name: string, folder: string): Promise<void> {
   const own = path.join(data(), name);
   if (!fs.existsSync(own)) fs.symlinkSync(path.join(data(), folder), own);
   await server.store.addEnvironment(
      { name, connections: [], packages: [] } as never,
      true,
   );
}

async function publish(
   environment: string,
   name: string,
   version: string,
   n: number,
): Promise<void> {
   await server.packages.addPackage(environment, {
      name,
      location: server.source(name, version, answering(n)),
   } as never);
   await server.settle();
}

/** What each published version of a package answers. */
async function answers(environment: string, name: string): Promise<unknown[]> {
   const held = await server.environment(environment);
   const { versions } = await (
      await server.versionService(environment)
   ).listVersions(name);
   const given: unknown[] = [];
   for (const { versionId } of versions) {
      const pkg = await held.getPackage(parsePackageName(name), false, {
         versionId: VersionRef.parse(versionId),
      });
      const { rows } = (await withModel(pkg, "model.malloy", (model) =>
         answerTo(model!, "run: numbers -> { group_by: answer }"),
      )) as { rows: string[] };
      given.push([versionId, ...rows]);
   }
   return given;
}

const names = () =>
   server.store
      .getLoadedEnvironments()
      .map((environment) => environment.getEnvironmentName())
      .sort();

/**
 * Restart with no package source left, so files a start removed cannot be
 * fetched again unnoticed.
 */
async function restart(): Promise<void> {
   fs.rmSync(path.join(server.root, "sources"), {
      recursive: true,
      force: true,
   });
   await server.restart();
   await server.settle();
   expect(server.store.getInitError()).toBeNull();
}

/**
 * `Sales` and `sales` in the folder named `folder`. Each has a version of
 * `both` and a package of its own; `sales` has two versions of its own one.
 */
async function pairIn(folder: "Sales" | "sales"): Promise<void> {
   const other = folder === "Sales" ? "sales" : "Sales";
   await serverWith(folder);
   await addTwin(other, folder);
   await publish("Sales", "both", "2.0.0", 2);
   await publish("sales", "both", "3.0.0", 3);
   await publish("Sales", "upper", "1.0.0", 10);
   await publish("sales", "lower", "1.0.0", 20);
   await publish("sales", "lower", "1.1.0", 21);
   // A publish into a folder the other's rows own takes that folder's files
   // away (as before): put back, as each environment's start would.
   for (const version of ["1.0.0", "2.0.0", "3.0.0"]) {
      fs.cpSync(
         path.join(server.root, "sources", `both-${version}`),
         path.join(data(), folder, "both", version),
         { recursive: true },
      );
   }
}

const SERVED = {
   Sales: { own: "upper", ownAnswers: [["1.0.0", '{"answer":10}']] },
   sales: {
      own: "lower",
      ownAnswers: [
         ["1.1.0", '{"answer":21}'],
         ["1.0.0", '{"answer":20}'],
      ],
   },
};

describe.each([
   ["sales", "Sales"],
   ["sales", "sales"],
   ["Sales", "Sales"],
   ["Sales", "sales"],
] as const)("deleting %s, in a folder named %s", (gone, folder) => {
   const kept = gone === "sales" ? "Sales" : "sales";

   it("leaves the folder and its files, and the other answers now and after two starts", async () => {
      await pairIn(folder);
      const both = await answers(kept, "both");
      const before = files(folder);
      const row = await server.store.storageManager
         .getRepository()
         .getEnvironmentByName(gone);

      await server.store.deleteEnvironment(gone);

      expect(names()).toEqual([kept]);
      expect(files(folder)).toEqual(before);
      const repository = server.store.storageManager.getRepository();
      expect(await repository.getEnvironmentByName(gone)).toBeNull();
      expect(await repository.listPackages(row!.id)).toEqual([]);
      const { own, ownAnswers } = SERVED[kept];
      for (let start = 0; start < 3; start++) {
         if (start > 0) await restart();
         expect(names()).toEqual([kept]);
         expect(await answers(kept, "both")).toEqual(both);
         expect(await answers(kept, own)).toEqual(ownAnswers);
      }
      // What only the deleted one had is removed by a start.
      expect(files(folder).join()).not.toContain(SERVED[gone].own);

      // The last one's delete removes the folder.
      await server.store.deleteEnvironment(kept);
      expect(fs.existsSync(path.join(data(), kept, "both"))).toBe(false);
   }, 120_000);
});

describe("a start with the pair", () => {
   it("serves both, each with its own packages, so either can be deleted", async () => {
      await pairIn("Sales");
      const before = files("Sales");
      await restart();
      expect(names()).toEqual(["Sales", "sales"]);
      expect(files("Sales")).toEqual(before);
      expect(await answers("Sales", "upper")).toEqual(SERVED.Sales.ownAnswers);
      expect(await answers("sales", "lower")).toEqual(SERVED.sales.ownAnswers);
      await server.store.deleteEnvironment("Sales");
      await restart();
      expect(names()).toEqual(["sales"]);
      expect(await answers("sales", "lower")).toEqual(SERVED.sales.ownAnswers);
   }, 120_000);

   it("with a third name, deleting one leaves the other two served", async () => {
      await pairIn("Sales");
      await addTwin("SALES", "Sales");
      await publish("SALES", "third", "1.0.0", 30);
      await server.store.deleteEnvironment("Sales");
      await restart();
      expect(names()).toEqual(["SALES", "sales"]);
      expect(await answers("sales", "lower")).toEqual(SERVED.sales.ownAnswers);
      expect(await answers("SALES", "third")).toEqual([
         ["1.0.0", '{"answer":30}'],
      ]);
   }, 120_000);
});

describe("what a later start settles", () => {
   it("a package delete that was cut short is put back, in a folder spelled as the deleted environment", async () => {
      await pairIn("sales");
      await server.store.deleteEnvironment("sales");
      // As a process stopped before the rows' delete leaves it.
      const folder = path.join(data(), "sales");
      const aside = `upper-${crypto.randomUUID()}`;
      fs.mkdirSync(path.join(folder, ".retired"), { recursive: true });
      fs.renameSync(
         path.join(folder, "upper"),
         path.join(folder, ".retired", aside),
      );
      const intents = path.join(folder, ".staging", ".deleting");
      fs.mkdirSync(intents, { recursive: true });
      fs.writeFileSync(path.join(intents, "upper"), aside);
      await restart();
      expect(await answers("Sales", "upper")).toEqual(SERVED.Sales.ownAnswers);
   }, 120_000);

   it.each(["Sales", "sales"])(
      "packages whose names differ in case, one in each, keep their versions: deleting %s",
      async (gone) => {
         await pairIn("Sales");
         await publish("Sales", "Reports", "1.0.0", 50);
         // As a store from before 0.27.0 may hold it: a publish now refuses
         // the second beside the first's folder, and so is made without it.
         fs.rmSync(path.join(data(), "Sales", "Reports"), { recursive: true });
         await publish("sales", "reports", "2.0.0", 60);
         fs.cpSync(
            path.join(server.root, "sources", "Reports-1.0.0"),
            path.join(data(), "Sales", "Reports", "1.0.0"),
            { recursive: true },
         );
         const served = {
            Sales: ["Reports", [["1.0.0", '{"answer":50}']]],
            sales: ["reports", [["2.0.0", '{"answer":60}']]],
         } as const;
         await restart();
         for (const name of ["Sales", "sales"] as const) {
            const [pkg, expected] = served[name];
            expect(await answers(name, pkg)).toEqual(expected as never);
         }
         await server.store.deleteEnvironment(gone);
         const [pkg, expected] = served[gone === "Sales" ? "sales" : "Sales"];
         for (let start = 0; start < 2; start++) {
            await restart();
            expect(await answers(names()[0], pkg)).toEqual(expected as never);
         }
      },
      120_000,
   );
});

describe("a later publish into the folder", () => {
   it("of a version the deleted environment had is served, and kept by a start", async () => {
      await pairIn("Sales");
      await server.store.deleteEnvironment("sales");
      await publish("Sales", "lower", "1.0.0", 40);
      const published = [["1.0.0", '{"answer":40}']];
      expect(await answers("Sales", "lower")).toEqual(published);
      await restart();
      expect(await answers("Sales", "lower")).toEqual(published);
      expect(files("Sales").join()).not.toContain("lower/1.1.0");
   }, 120_000);
});

describe("when the other one is not served", () => {
   it("a delete still leaves its files", async () => {
      await pairIn("Sales");
      const before = files("Sales");
      // As a start that could not restore it leaves the server.
      const { environments } = server.store as unknown as {
         environments: Map<string, { closeAllConnections(): Promise<void> }>;
      };
      await environments.get("Sales")!.closeAllConnections();
      environments.delete("Sales");
      await server.store.deleteEnvironment("sales");
      expect(files("Sales")).toEqual(before);
      await restart();
      expect(await answers("Sales", "upper")).toEqual(SERVED.Sales.ownAnswers);
   }, 120_000);
});

/** Whether the temp directory's file system takes `X` and `x` for one name. */
const ignoresCase = fs.existsSync(
   path.join(path.dirname(os.tmpdir()), swapCase(path.basename(os.tmpdir()))),
);
function swapCase(name: string): string {
   const upper = name.toUpperCase();
   return upper === name ? name.toLowerCase() : upper;
}

describe("on a case-sensitive file system", () => {
   it.skipIf(ignoresCase)("a delete removes its own folder", async () => {
      await serverWith("Sales");
      await server.store.addEnvironment(
         { name: "sales", connections: [], packages: [] } as never,
         true,
      );
      await publish("sales", "lower", "1.0.0", 20);
      const before = files("Sales");
      await server.store.deleteEnvironment("sales");
      expect(fs.existsSync(path.join(data(), "sales"))).toBe(false);
      expect(files("Sales")).toEqual(before);
   });
});

describe("publisher.config.json", () => {
   const configPath = () =>
      path.join(server.serverRoot, "publisher.config.json");
   const configure = (change: (config: Config) => void) => {
      const config = JSON.parse(fs.readFileSync(configPath(), "utf8"));
      change(config);
      fs.writeFileSync(configPath(), JSON.stringify(config));
   };
   type Config = { frozenConfig: boolean; environments: { name: string }[] };

   it("a deleted environment it names does not come back while the other is there", async () => {
      await pairIn("Sales");
      // The config names `Sales`.
      await server.store.deleteEnvironment("Sales");
      await restart();
      expect(names()).toEqual(["sales"]);
      const refused = await server
         .environment("Sales")
         .catch((error: unknown) => error);
      expect((refused as PackageVersionError).reason).toBe(
         "ENVIRONMENT_NAME_CASE_CONFLICT",
      );
      expect(await answers("sales", "lower")).toEqual(SERVED.sales.ownAnswers);
   }, 120_000);

   it("naming both, it fails the start; naming one, the start and the delete go ahead", async () => {
      await pairIn("Sales");
      configure((config) =>
         config.environments.push({ ...config.environments[0], name: "sales" }),
      );
      await server.restart();
      expect(server.store.getInitError()).toContain("Sales and sales");
      configure((config) => config.environments.pop());
      await restart();
      await server.store.deleteEnvironment("sales");
      expect(names()).toEqual(["Sales"]);
   }, 120_000);

   it("with frozenConfig the delete is refused, and nothing changes", async () => {
      await pairIn("Sales");
      configure((config) => (config.frozenConfig = true));
      const { restore } = installSettings({ cwd: server.serverRoot });
      try {
         await restart();
         const before = files("Sales");
         const refused = await server.store
            .deleteEnvironment("sales")
            .catch((error: unknown) => error);
         expect(refused).toBeInstanceOf(FrozenConfigError);
         expect(names()).toEqual(["Sales", "sales"]);
         expect(files("Sales")).toEqual(before);
      } finally {
         restore();
      }
   }, 120_000);
});
