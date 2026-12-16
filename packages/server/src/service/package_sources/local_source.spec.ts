// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   internalErrorToHttpError,
   PackageArchiveInvalidError,
   PackageFetchFailedError,
} from "../../errors";
import { LocalPackageSource } from "./local_source";

describe("LocalPackageSource", () => {
   let root: string;
   beforeEach(() => {
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "local-src-")),
      );
   });
   afterEach(() => {
      fs.rmSync(root, { recursive: true, force: true });
   });

   it("answers a missing path as 424 PACKAGE_FETCH_FAILED, like a 404 from any location, naming the package and no server path", async () => {
      const error = await new LocalPackageSource()
         .fetch(path.join(root, "no-such-dir"), path.join(root, "target"), {
            environmentName: "env",
            packageName: "sales",
         })
         .then(
            () => undefined,
            (e: Error) => e,
         );
      expect(error).toBeInstanceOf(PackageFetchFailedError);
      expect(internalErrorToHttpError(error!, { log: false })).toMatchObject({
         status: 424,
         json: { reason: "PACKAGE_FETCH_FAILED" },
      });
      expect(error!.message).toContain("sales");
      expect(error!.message).not.toContain(root);
   });

   it("answers a path that exists but is neither a directory nor a .zip as 400 PACKAGE_ARCHIVE_INVALID", async () => {
      const file = path.join(root, "notes.txt");
      fs.writeFileSync(file, "not a package");
      const error = await new LocalPackageSource()
         .fetch(file, path.join(root, "target"), {
            environmentName: "env",
            packageName: "sales",
         })
         .then(
            () => undefined,
            (e: Error) => e,
         );
      expect(error).toBeInstanceOf(PackageArchiveInvalidError);
      expect(internalErrorToHttpError(error!, { log: false })).toMatchObject({
         status: 400,
         json: { reason: "PACKAGE_ARCHIVE_INVALID" },
      });
      expect(error!.message).not.toContain(root);
   });
});
