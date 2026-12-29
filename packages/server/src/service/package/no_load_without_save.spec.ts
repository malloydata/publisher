// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";

const SRC = path.join(import.meta.dir, "..", "..");
/** What compiles a package's files into models of its own, with no save of them. */
const LOADS = /\bpackageFromFolder\b|\bPackage\.create\b/;

it("serves no package whose models were not saved: only specs load one from its folder", () => {
   const found = fs
      .readdirSync(SRC, { recursive: true, encoding: "utf8" })
      .map((file) => file.replaceAll("\\", "/"))
      .filter(
         (file) =>
            /\.tsx?$/.test(file) &&
            !/\.spec\.tsx?$/.test(file) &&
            !file.startsWith("test_helpers/") &&
            // Where they are defined.
            !/^service\/package\/(load_)?package\.ts$/.test(file),
      )
      .filter((file) => {
         const code = fs
            .readFileSync(path.join(SRC, file), "utf8")
            .replace(/\/\*[\s\S]*?\*\/|^\s*\/\/.*$/gm, "");
         return LOADS.test(code);
      });
   expect(found).toEqual([]);
});
