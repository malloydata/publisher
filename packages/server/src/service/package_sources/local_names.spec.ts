// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { findLocalNameCollision, localNameRules } from "./local_names";

const entries = (...relativePaths: string[]) =>
   relativePaths.map((relativePath) => ({ relativePath }));

describe("findLocalNameCollision (#2643)", () => {
   const sensitive = {
      caseInsensitive: false,
      normalizationInsensitive: false,
   };
   const insensitive = {
      caseInsensitive: true,
      normalizationInsensitive: true,
   };

   it("keeps names that differ only in case apart on a case-sensitive volume", () => {
      expect(
         findLocalNameCollision(
            entries("Model.malloy", "model.malloy"),
            sensitive,
         ),
      ).toBeUndefined();
   });

   it("finds names that differ only in case on a case-insensitive volume, in any directory", () => {
      const found = findLocalNameCollision(
         entries("a.malloy", "Dir/Model.malloy", "dir/model.malloy"),
         insensitive,
      );
      expect(found?.map((e) => e.relativePath)).toEqual([
         "Dir/Model.malloy",
         "dir/model.malloy",
      ]);
   });

   it("finds composed and decomposed spellings on a normalization-insensitive volume only", () => {
      const names = entries("café.malloy", "café.malloy");
      expect(findLocalNameCollision(names, sensitive)).toBeUndefined();
      expect(findLocalNameCollision(names, insensitive)).toBeDefined();
   });

   it("finds two spellings of one path on every volume", () => {
      expect(
         findLocalNameCollision(
            entries("a/b.malloy", "a/./b.malloy"),
            sensitive,
         ),
      ).toBeDefined();
   });

   it("finds an object stored as a folder of another, in either order", () => {
      for (const order of [
         ["data", "data/x.csv"],
         ["data/deep/x.csv", "data"],
         ["Data", "data/x.csv"],
      ]) {
         const found = findLocalNameCollision(entries(...order), insensitive);
         expect(found?.map((e) => e.relativePath)).toEqual(order);
      }
      expect(
         findLocalNameCollision(entries("Data", "data/x.csv"), sensitive),
      ).toBeUndefined();
      expect(
         findLocalNameCollision(
            entries("data/x.csv", "data/y.csv", "data.csv"),
            sensitive,
         ),
      ).toBeUndefined();
   });

   it("probes a volume without leaving anything behind", async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "local-names-"));
      try {
         const rules = await localNameRules(dir);
         expect(fs.readdirSync(dir)).toEqual([]);
         fs.writeFileSync(path.join(dir, "probe"), "");
         expect(rules.caseInsensitive).toBe(
            fs.existsSync(path.join(dir, "PROBE")),
         );
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});
