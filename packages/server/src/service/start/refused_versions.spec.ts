// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version whose models no load may serve: each reason, on each way by which a
 * server comes to hold a version. A start is in start_versions.spec.ts.
 */

import { unloadVersion } from "../../test_helpers/unload_version";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { ServiceUnavailableError, VersionRefusedError } from "../../errors";
import { parsePackageName, VersionRef } from "../core/identity";
import type { StartingEnvironment } from "../environment/environment";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { REFUSED_FILES } from "../../test_helpers/refused_files";
import { writePackageFiles } from "../../test_helpers/temp_package";

const FILES = {
   "orders.malloy": `source: orders is warehouse.table('orders') extend { measure: n is count() }`,
};
const KEY = ["pkg", "1.0.0"] as const;
const NAME = {
   environmentName: "e1",
   packageName: KEY[0],
   versionId: KEY[1],
};

let stand: HeldServer;
let told: Partial<StartingEnvironment>;
beforeEach(async () => {
   told = {};
   stand = await heldServer(undefined, () => told);
});
afterEach(() => stand.close());

const versions = () => stand.server.environment.getVersionService()!;
const now = async () => (await versions().getLoaded(...KEY))!.loaded;
const thrownBy = async (run: Promise<unknown>) =>
   String(
      await run.then(
         () => "It was served.",
         (error: unknown) => error,
      ),
   );

/** The version has these files from now on, and nothing is saved of them. */
function hasFiles(
   files: Record<string, string>,
   root: Record<string, unknown> = {},
): void {
   const folder = path.join(stand.directory, "refused");
   writePackageFiles(folder, files, {
      manifest: { name: KEY[0], version: KEY[1], ...root },
   });
   told = { ...told, folderOf: async () => folder };
   for (const each of fs.readdirSync(stand.directory)) {
      if (each !== "refused") {
         fs.rmSync(path.join(stand.directory, each), { recursive: true });
      }
   }
}

describe.each(Object.entries(REFUSED_FILES))("%s", (_, [text, why]) => {
   const refused = { ...FILES, "refused.malloy": text };

   it("is refused at a publish, accepted or not, and holds nothing", async () => {
      const source = path.join(stand.directory, "source");
      writePackageFiles(source, refused, {
         manifest: { name: KEY[0], version: KEY[1] },
      });
      for (const accepted of [false, true]) {
         const publish = versions().publish(
            KEY[0],
            (staging) => fs.promises.cp(source, staging, { recursive: true }),
            { sourceLocation: source, promotion: "on-publish", accepted },
         );
         expect(await thrownBy(publish)).toContain(why);
      }
      expect(stand.held.all()).toEqual([]);
      expect(await versions().listAllVersions()).toEqual([]);
   }, 60_000);

   it("is refused when its lost file is made again, at a reload and at a bind", async () => {
      await stand.server.publish(FILES);
      const { row } = stand.held.get(NAME)!;
      hasFiles(refused);
      stand.held.release(NAME);
      unloadVersion(stand.server.environment, ...KEY);
      const refusal = await now().catch((error: unknown) => error);
      expect(String(refusal)).toContain(why);
      // As a load of it answers: nothing but a new version cures it.
      expect(refusal).toBeInstanceOf(VersionRefusedError);

      const reloaded = stand.server.environment.getPackage(
         parsePackageName(KEY[0]),
         true,
         { versionId: VersionRef.parse(KEY[1]) },
      );
      expect(await thrownBy(reloaded)).toContain(why);

      const prepared = stand.held.prepare("e1", row, {
         signal: new AbortController().signal,
      });
      expect(await thrownBy(prepared)).toContain(why);
      const bound = versions().setManifest(...KEY, null);
      expect(await thrownBy(bound)).toContain(why);
      expect(await thrownBy(now())).toContain(why);
   }, 60_000);

   it("is refused once a later capture finds it, also where it answered in part", async () => {
      await stand.server.publish(FILES);
      const before = stand.held.get(NAME)!;
      if (before.state !== "loaded") throw new Error(before.state);
      hasFiles(refused);
      told = { ...told, contractOf: async () => ({ state: "none" }) };
      stand.held.hold({ ...before, uncaptured: true });
      // Its copy is still in memory.
      expect(await thrownBy(now())).toBe("It was served.");
      expect(await stand.held.tryNow(NAME)).toMatchObject({
         state: "failed",
         isRefused: true,
      });
      expect(await thrownBy(now())).toContain(why);
   }, 60_000);
});

it("refuses a freshness at the root of publisher.json, at a publish and at a later load", async () => {
   const why = '"freshness" at the root of publisher.json is not read';
   const root = { freshness: { window: "24h" } };
   const source = path.join(stand.directory, "source");
   writePackageFiles(source, FILES, {
      manifest: { name: KEY[0], version: KEY[1], ...root },
   });
   const publish = versions().publish(
      KEY[0],
      (staging) => fs.promises.cp(source, staging, { recursive: true }),
      { sourceLocation: source, promotion: "on-publish" },
   );
   expect(await thrownBy(publish)).toContain(why);
   expect(await versions().listAllVersions()).toEqual([]);

   await stand.server.publish(FILES);
   hasFiles(FILES, root);
   stand.held.release(NAME);
   unloadVersion(stand.server.environment, ...KEY);
   expect(await thrownBy(now())).toContain(why);
}, 60_000);

/** Each try reads the version anew, which has no contract. */
async function triedWithNoContract(
   root: Record<string, unknown>,
): Promise<unknown> {
   await stand.server.publish(FILES);
   const before = stand.held.get(NAME)!;
   if (before.state !== "loaded") throw new Error(before.state);
   hasFiles(FILES, root);
   told = { ...told, contractOf: async () => ({ state: "none" }) };
   stand.held.hold({ ...before, uncaptured: true });
   await stand.held.tryNow(NAME).catch(() => undefined);
   return now().catch((error: unknown) => error);
}

it("refuses what publisher.json says of a version with no contract, as of any other", async () => {
   const refusal = await triedWithNoContract({ freshness: { window: "24h" } });
   expect(refusal).toBeInstanceOf(VersionRefusedError);
   expect(String(refusal)).toContain("[freshness-key-unknown]");
}, 60_000);

const PROMPT = { retrieval: { prompts: { judge: "judge.md" } } };

it("leaves a version that answers as it is when a file that publisher.json names cannot be read", async () => {
   expect(await triedWithNoContract(PROMPT)).not.toBeInstanceOf(Error);
}, 60_000);

it("does not refuse a version for good when a file that publisher.json names cannot be read", async () => {
   await stand.server.publish(FILES);
   hasFiles(FILES, PROMPT);
   stand.held.release(NAME);
   unloadVersion(stand.server.environment, ...KEY);
   const away = await now().catch((error: unknown) => error);
   expect(away).toBeInstanceOf(ServiceUnavailableError);
   expect(String(away)).toContain("To try now, reload the package.");

   fs.writeFileSync(
      path.join(stand.directory, "refused", "judge.md"),
      "Judge it.",
   );
   // As a reload does.
   await stand.held.tryNow(NAME);
   expect(await thrownBy(now())).toBe("It was served.");
}, 60_000);
