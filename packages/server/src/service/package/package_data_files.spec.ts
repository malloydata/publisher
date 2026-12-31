// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a package that serves lists of its own data files: each with its columns
 * and its row count, and no count where a model of the package has a gate.
 */

import { afterEach, beforeEach, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { parsePackageName } from "../core/identity";
import { Environment } from "../environment/environment";

const PLAIN = "source: rows is duckdb.table('rows.csv')\n";
const GATED = `##! experimental.givens
given: ROLE :: string

#(authorize) $ROLE = 'admin'
source: rows is duckdb.table('rows.csv')
`;

let root: string;
let env: Environment;

beforeEach(async () => {
   root = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-data-files-"));
   env = await Environment.create("testEnv", root, []);
});
afterEach(async () => {
   await env.closeAllConnections().catch(() => {});
   await fs.rm(root, { recursive: true, force: true });
});

async function served(model: string, rows: string) {
   writePackageFiles(path.join(root, "pkg"), {
      "m.malloy": model,
      "rows.csv": rows,
   });
   const pkg = await env.getPackage(parsePackageName("pkg"), true);
   return pkg.listDatabases();
}

it("lists a data file with its columns and its count, as the files are since the last reload", async () => {
   const columns = [
      { name: "id", type: "number" },
      { name: "name", type: "string" },
   ];
   for (const [rows, rowCount] of [
      ["id,name\n1,a\n2,b\n", 2],
      ["id,name\n1,a\n", 1],
   ] as const) {
      expect(await served(PLAIN, rows)).toEqual([
         {
            path: "rows.csv",
            type: "embedded",
            info: { name: "rows.csv", columns, rowCount },
         },
      ]);
   }
}, 60_000);

it("lists no count beside a gate", async () => {
   const [file, ...others] = await served(GATED, "id\n1\n");
   expect(others).toEqual([]);
   expect(file!.info).toEqual({
      name: "rows.csv",
      columns: [{ name: "id", type: "number" }],
   });
}, 60_000);
