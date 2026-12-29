// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import * as fs from "fs";
import * as path from "path";
import { fileURLToPath } from "url";

export const REPOSITORY = path.resolve(import.meta.dir, "../../../..");

/** The folder of every example package and every package of the test fixtures. */
export const REPOSITORY_PACKAGES: readonly string[] = [
   "examples",
   "packages/server/tests/fixtures",
].flatMap((dir) =>
   fs
      .readdirSync(path.join(REPOSITORY, dir), {
         recursive: true,
         encoding: "utf8",
      })
      .filter((file) => path.basename(file) === "publisher.json")
      .map((file) => path.join(REPOSITORY, dir, path.dirname(file)))
      .sort(),
);

/** The model files of the package in `dir`, by their path in it, sorted. */
export function malloyFilesOf(dir: string): string[] {
   return fs
      .readdirSync(dir, { recursive: true, encoding: "utf8" })
      .filter((file) => file.endsWith(".malloy"))
      .map((file) => file.split(path.sep).join("/"))
      .sort();
}

/** Reads a model's files from disk. */
export const diskReader = {
   readURL: async (url: URL) => fs.readFileSync(fileURLToPath(url), "utf8"),
};

/** Whether a model may fail to compile: its data is downloaded, not kept in the repository. */
export const lacksItsData = (file: string) => file.includes("feederwatch");
