// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The harmless annotation mistakes that refuse a new publish and no load: what a
 * publish and its dry run answer, and what a version that its host accepted does
 * (docs/annotation-rules.md).
 */
import { afterEach, beforeEach, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { internalErrorToHttpError } from "../errors";
import { Environment } from "../service/environment/environment";
import { parsePackageName } from "../service/core/identity";
import type { Package } from "../service/package/package";
import type { PackageAdmin } from "../service/server_root/environment_ports";
import { fakeOf } from "../test_helpers/store_fakes";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../test_helpers/temp_storage";
import { testRetrieval } from "../test_helpers/test_retrieval";
import { PackageController } from "./package.controller";

const PKG = "sales";
const SOURCE = `source: s is duckdb.sql("select 1 as a")`;
const given = (note: string) =>
   `##! experimental.givens\n${note}\ngiven: g :: string is 'x'\n${SOURCE}\n`;

/** Each mistake, by its code and the line to write. */
const MISTAKES: Record<string, [text: string, code: string, write: string]> = {
   "#(docs) on a source": [
      `#(docs) Orders\n${SOURCE}\n`,
      "annotation-near-miss",
      "#(doc) Orders",
   ],
   "the description inside the brackets of #(doc)": [
      `${SOURCE} extend {\n  #(doc "Net revenue, after returns")\n  measure: m is count()\n}\n`,
      "annotation-near-miss",
      "#(doc) Net revenue, after returns",
   ],
   "#(description) on a given": [
      given(`#(description) Region to show`),
      "description-deprecated",
      "#(doc) Region to show",
   ],
   "the text inside the brackets of #(description) on a given": [
      given(`#(description "Region to show")`),
      "description-deprecated",
      "#(doc) Region to show",
   ],
   "#(description=…) on a given": [
      given(`#(description="Region")`),
      "description-deprecated",
      "#(doc) Region",
   ],
   "# description= on a given": [
      given(`# description="Region"`),
      "description-deprecated",
      "#(doc) Region",
   ],
   "#(markdown) on a source": [
      `#(markdown) Orders\n${SOURCE}\n`,
      "markdown-misplaced",
      "#(doc) Orders",
   ],
};

let root: string;
let close: () => Promise<void>;
let env: Environment;
let controller: PackageController;

usePackageLoadPool();
beforeEach(async () => {
   const storage = await openTempStorage("publish-mistakes-", {
      id: "env-1",
      name: "e",
   });
   root = storage.root;
   env = await Environment.create("e", storage.envPath, []);
   const copy = (location: string, to: string) =>
      fs.promises.cp(location, to, { recursive: true });
   env.bindVersions(storage.repo, "env-1", {
      downloaderFor: (_, location) => (to) => copy(location, to),
   });
   const admin = fakeOf<PackageAdmin>({
      publisherConfigIsFrozen: false,
      getEnvironment: async () => env,
      downloadPackageInto: async (
         _environment: string,
         _package: string,
         location: string,
         to: string,
      ) => copy(location, to),
   });
   controller = new PackageController(admin, testRetrieval(admin));
   close = async () => {
      await env.closeAllConnections();
      await disposeTempStorage(storage);
   };
});
afterEach(() => close());

const bodyOf = (files: Record<string, string>, extra: object = {}) => {
   const location = path.join(root, "source");
   fs.rmSync(location, { recursive: true, force: true });
   writePackageFiles(location, files, {
      manifest: { name: PKG, version: "1.0.0" },
   });
   return { name: PKG, location, ...extra };
};
const publish = (
   files: Record<string, string>,
   strict?: boolean,
   extra?: object,
) => controller.addPackage("e", bodyOf(files, extra), strict);
const refusalOf = (asked: Promise<unknown>) =>
   asked.then(
      () => undefined,
      (error: Error) => {
         const { status, json } = internalErrorToHttpError(error, {
            log: false,
         });
         return { status, message: (json as { message: string }).message };
      },
   );
const codesOf = (pkg: Package) =>
   (pkg.getPackageMetadata().warnings ?? []).map(({ code }) => code);

it.each(Object.entries(MISTAKES))(
   "refuses a new publish with %s, and its dry run, and loads what its host accepted",
   async (_, [text, code, write]) => {
      const files = { "m.malloy": text };
      for (const asked of [
         () => controller.dryRunPackage("e", bodyOf(files)),
         () => controller.dryRunPackage("e", bodyOf(files), true),
         () => publish(files),
         () => publish(files, true),
      ]) {
         const refusal = await refusalOf(asked());
         expect(refusal?.status).toBe(400);
         expect(refusal?.message).toMatch(/^m\.malloy line \d+: /);
         expect(refusal?.message).toContain(`\`${write}\``);
         expect(refusal?.message).toEndWith(`[${code}]`);
      }
      expect(await env.getVersionService()!.isVersioned(PKG)).toBe(false);

      expect(
         await refusalOf(controller.dryRunPackage("e", bodyOf(files), false)),
      ).toBeUndefined();
      expect(codesOf(await publish(files, false))).toContain(code);
      const reloaded = await env.getPackage(parsePackageName(PKG), true);
      expect(codesOf(reloaded)).toContain(code);
      // The version is there already, so this is no new publish.
      expect(codesOf(await publish(files))).toContain(code);
   },
   60_000,
);

it("accepts a placement that sends no strict", async () => {
   const [text, code] = MISTAKES["#(docs) on a source"];
   const placed = await publish({ "m.malloy": text }, undefined, {
      bindingRecord: { generation: 1, handles: [] },
   });
   expect(codesOf(placed)).toContain(code);
}, 60_000);

it("lists every mistake of every file in one refusal", async () => {
   const files = Object.values(MISTAKES).map(([text], i) => [
      `m${i}.malloy`,
      text,
   ]);
   const refusal = await refusalOf(publish(Object.fromEntries(files)));
   expect(refusal?.message.split("\n")).toEqual(
      Object.values(MISTAKES).map(([, code], i) =>
         expect.stringMatching(
            new RegExp(`^m${i}\\.malloy line \\d+: .*\\[${code}\\]$`),
         ),
      ),
   );
}, 60_000);

it("leaves #(agent-hidden) a warning, as 1.0.0 refuses it", async () => {
   const pkg = await publish({
      "m.malloy": `#(agent-hidden)\n${SOURCE}\n`,
   });
   expect(codesOf(pkg)).toEqual(["deprecated-agent-hidden"]);
}, 60_000);
