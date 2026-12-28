// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Search over a package that keeps no model in memory between its queries. */

import { afterAll, beforeAll, expect, it } from "bun:test";
import * as path from "path";
import { parsePackageName } from "../../service/core/identity";
import { Environment } from "../../service/environment/environment";
import type { Package } from "../../service/package/package";
import { storeServing } from "../../test_helpers/get_context_join_fixture";
import { writePackageFiles } from "../../test_helpers/temp_package";
import * as fs from "fs";
import * as os from "os";
import type { ResolvedRequest } from "../model/types";
import { getPackageIndex } from "../model/package_entities";
import { authorize } from "./authorize";

const VIEW = "by_label is { group_by: label }";

let root: string;
let env: Environment;
let pkg: Package;
let pkgIndex: Awaited<ReturnType<typeof getPackageIndex>>;

beforeAll(async () => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "held-models-"));
   writePackageFiles(path.join(root, "pkg"), {
      "base.malloy": `source: base is duckdb.sql("select 'a' as label") extend { view: ${VIEW} }`,
      "index.malloy": `##! experimental.givens
import "base.malloy"
given: ROLE :: string
#(authorize) 'analyst' = $ROLE
source: locked is base
export { locked }
`,
   });
   env = await Environment.create("env", root, []);
   env.registerConfiguredPackage("pkg");
   pkg = await env.getPackage(parsePackageName("pkg"), false);
   pkgIndex = await getPackageIndex(
      new WeakMap(),
      storeServing(pkg),
      "env",
      "pkg",
   );
});

afterAll(async () => {
   await env?.closeAllConnections();
   fs.rmSync(root, { recursive: true, force: true });
});

it("has the code of a view that a hidden file declares", () => {
   const view = pkgIndex.retrievalEntities.find((e) => e.name === "by_label");
   expect(view?.code).toBe(VIEW);
});

it("asks a source's lock of its model", async () => {
   const index = {
      catalog: {
         sources: new Map([
            [
               "locked",
               {
                  key: "locked",
                  name: "locked",
                  hasAuthorize: true,
                  partitionKey: [],
                  modelPaths: ["index.malloy"],
               },
            ],
         ]),
         nodes: new Map([["locked.label", { sourceKey: "locked" }]]),
      },
   };
   const keyFor = async (givens?: Record<string, string>) => {
      const asked = await authorize({
         request: {
            givens,
            searches: [],
            valueSearches: [],
         } as unknown as ResolvedRequest,
         pkgIndex,
         state: { status: "ready", index } as unknown as Parameters<
            typeof authorize
         >[0]["state"],
         warnings: [],
      });
      if ("refusal" in asked) throw new Error(JSON.stringify(asked.refusal));
      return asked.callerKey("locked.label");
   };
   expect(await keyFor({ ROLE: "analyst" })).toBe("");
   expect(await keyFor({ ROLE: "viewer" })).toBeUndefined();
   expect(await keyFor()).toBeUndefined();
});
