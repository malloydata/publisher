// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * The logs package's app (src/logs-package/public/) ships a committed copy of
 * the data app kit (skills/malloy-html-data-apps/assets/data-app/kit), which
 * is tested at its source. The copy stays byte-identical to it, so what those
 * specs check is what the logs app runs. After a kit change, copy the kit's
 * directory over the logs package's `public/kit/`.
 */
import { describe, expect, it } from "bun:test";
import { readdirSync, readFileSync } from "fs";
import path from "path";

const REPO = path.resolve(import.meta.dir, "../../../../..");
const KIT = path.join(REPO, "skills/malloy-html-data-apps/assets/data-app/kit");
const LOGS_KIT = path.join(REPO, "packages/server/src/logs-package/public/kit");

const filesOf = (dir: string): string[] =>
   readdirSync(dir, { recursive: true, withFileTypes: true })
      .filter((e) => e.isFile())
      .map((e) =>
         path
            .relative(dir, path.join(e.parentPath, e.name))
            .split(path.sep)
            .join("/"),
      )
      .sort();

describe("the logs package's copy of the data app kit", () => {
   const files = filesOf(KIT);

   it("holds the kit's files, and no others", () => {
      expect(files).toContain("kit.js");
      expect(filesOf(LOGS_KIT)).toEqual(files);
   });

   it.each(files)("matches the kit's %s byte for byte", (file) => {
      expect(
         readFileSync(path.join(LOGS_KIT, file)).equals(
            readFileSync(path.join(KIT, file)),
         ),
      ).toBe(true);
   });
});
