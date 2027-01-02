// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package sandbox that is built, and opened only after its package's folder
 * changed. What it may read by a relative path is settled when it is built, as
 * its instance's name is. What a path leads to is still checked at each read.
 */
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
// Installs every patch on db-duckdb, in production's order.
import "../connections/connection";
import { buildPackageSandbox } from "../package/package";

const REFUSED = /file system operations are disabled/;

let temp: string;
let root: string;
const built: DuckDBConnection[] = [];

const fill = () => {
   fs.mkdirSync(path.join(root, "late_open_data"), { recursive: true });
   fs.writeFileSync(path.join(root, "late_open_data/rows.csv"), "id\n1\n");
   fs.writeFileSync(path.join(root, "late_open_top.csv"), "id\n2\n");
};
const build = () => {
   const sandbox = buildPackageSandbox(root);
   built.push(sandbox);
   return sandbox;
};
const read = async (sandbox: DuckDBConnection, file: string) =>
   (await sandbox.runSQL(`SELECT id::INT AS id FROM '${file}'`)).rows;

beforeEach(() => {
   temp = fs.realpathSync.native(
      fs.mkdtempSync(path.join(os.tmpdir(), "late-open-")),
   );
   root = path.join(temp, "pkg");
   fill();
});

afterEach(async () => {
   for (const sandbox of built.splice(0)) await sandbox.close();
   fs.rmSync(temp, { recursive: true, force: true });
});

describe("a sandbox opened after its package's folder changed", () => {
   it("refuses no file to the sandbox of the package put back in its place", async () => {
      const late = build();
      fs.rmSync(root, { recursive: true });
      await late.runSQL("SELECT 1");
      fill();
      const next = build();
      expect(await read(next, "late_open_data/rows.csv")).toEqual([{ id: 1 }]);
      expect(await read(next, "late_open_top.csv")).toEqual([{ id: 2 }]);
   });

   it("gives a name added since to the next sandbox, not to this one", async () => {
      const late = build();
      fs.writeFileSync(path.join(root, "late_open_new.csv"), "id\n3\n");
      await expect(read(late, "late_open_new.csv")).rejects.toThrow(REFUSED);
      expect(await read(build(), "late_open_new.csv")).toEqual([{ id: 3 }]);
   });

   it.skipIf(process.platform === "win32")(
      "follows no link that took the place of a folder or a file",
      async () => {
         const outside = path.join(temp, "outside");
         fs.cpSync(root, outside, { recursive: true });
         const late = build();
         for (const name of ["late_open_data", "late_open_top.csv"]) {
            fs.rmSync(path.join(root, name), { recursive: true });
            fs.symlinkSync(path.join(outside, name), path.join(root, name));
         }
         await expect(read(late, "late_open_data/rows.csv")).rejects.toThrow(
            REFUSED,
         );
         await expect(read(late, "late_open_top.csv")).rejects.toThrow(REFUSED);
      },
   );

   it("reads nothing of a name that came to be in the server's own directory", async () => {
      const before = process.cwd();
      const cwd = path.join(temp, "cwd");
      fs.mkdirSync(cwd);
      process.chdir(cwd);
      try {
         const late = build();
         fs.cpSync(root, cwd, { recursive: true });
         await expect(read(late, "late_open_data/rows.csv")).rejects.toThrow(
            REFUSED,
         );
         await expect(read(late, "late_open_top.csv")).rejects.toThrow(REFUSED);
      } finally {
         process.chdir(before);
      }
   });
});
