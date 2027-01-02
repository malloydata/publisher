// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version is deleted and published again at once, while work left over from the
 * deleted one still has to open that one's DuckDB. The new version reads its own
 * files.
 */

import type { DuckDBConnection as MalloyDuckDB } from "@malloydata/db-duckdb";
import { MalloyConfig } from "@malloydata/malloy";
import { afterEach, beforeEach, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { parsePackageName } from "../../src/service/core/identity";
import { Environment } from "../../src/service/environment/environment";
import { PackageSandboxEras } from "../../src/service/environment/package_sandbox_eras";
import { Package } from "../../src/service/package/package";
import type { ResourceRepository } from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";

const PKG = "pkg";
const VERSION = "1.0.0";
const FILE = "republished_data/rows.csv";

let root: string;
let db: DuckDBConnection;
let env: Environment;
let restore: () => void;

beforeEach(async () => {
   restore = installSettings({ env: {} }).restore;
   let envPath: string;
   let repo: ResourceRepository;
   ({ root, envPath, db, repo } = await openTempStorage("republished-", {
      id: "env-1",
      name: "e1",
   }));
   env = await Environment.create("e1", envPath, []);
   env.bindVersions(repo, "env-1", {
      downloaderFor: () => {
         throw new Error("Nothing is downloaded here.");
      },
   });
   writePackageFiles(
      path.join(root, "source"),
      {
         "m.malloy": `source: rows is duckdb.table('${FILE}')\n`,
         [FILE]: "id\n1\n",
      },
      { manifest: { name: PKG, version: VERSION } },
   );
});

afterEach(async () => {
   await env?.closeAllConnections().catch(() => undefined);
   await disposeTempStorage({ db, root });
   restore();
});

async function publish(): Promise<void> {
   const source = path.join(root, "source");
   await env
      .getVersionService()!
      .publish(
         PKG,
         (staging) => fs.promises.cp(source, staging, { recursive: true }),
         { sourceLocation: source, promotion: "on-publish" },
      );
}

/**
 * Looks up the DuckDB of `folder` once `during` has ended the era of its version
 * (package_sandbox_eras.ts), before it removes the folder, as work that is given
 * its connections right then does. The connection is built, and not opened.
 */
async function builtInTheNextEra(
   folder: string,
   during: () => Promise<unknown>,
): Promise<{ late: MalloyDuckDB; end: () => Promise<void> }> {
   const proto = PackageSandboxEras.prototype;
   const endEra = proto.end;
   let end!: () => void;
   const ended = new Promise<void>((resolve) => (end = resolve));
   let late: MalloyDuckDB | undefined;
   let had: string[] = [];
   let work: Promise<void> | undefined;
   proto.end = function (of) {
      endEra.call(this, of);
      if (of !== folder || work) return;
      work = Package.withConnectionsOf(
         { packageName: PKG, packagePath: folder },
         () => new MalloyConfig({ connections: {} }),
         env.extractEnvironment(),
         async ({ connections }) => {
            late = (await connections.lookupConnection(
               "duckdb",
            )) as MalloyDuckDB;
            had = fs.existsSync(folder) ? fs.readdirSync(folder) : [];
            await ended;
         },
      );
   };
   try {
      await during();
   } finally {
      proto.end = endEra;
   }
   // Else this proves nothing.
   expect(had).toContain(path.dirname(FILE));
   expect(fs.existsSync(folder)).toBe(false);
   return {
      late: late!,
      end: () => {
         end();
         return work!;
      },
   };
}

it("reads its own files, whatever work left over from the deleted one opened late", async () => {
   await publish();
   const folder = (
      await env.getPackage(parsePackageName(PKG), false)
   ).getPackagePath();
   const { late, end } = await builtInTheNextEra(folder, () =>
      env.getVersionService()!.deleteVersion(PKG, VERSION),
   );
   await late.runSQL("SELECT 1");
   try {
      await publish();
      const again = await env.getPackage(parsePackageName(PKG), false);
      const duckdb = await again.getMalloyConnection("duckdb");
      expect(
         (await duckdb.runSQL(`SELECT id::INT AS id FROM '${FILE}'`)).rows,
      ).toEqual([{ id: 1 }]);
   } finally {
      await end();
   }
});
