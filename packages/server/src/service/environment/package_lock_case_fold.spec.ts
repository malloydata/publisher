// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's folder is named after it, and on a case-insensitive file system
 * (macOS, Windows) `Sales` and `sales` are one folder. Its locks (the package
 * lock, and each version's and each version folder's) are keyed by the folded
 * name, so an install of one spelling and a delete of the other never run
 * side by side over that folder.
 */
import { afterEach, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { Environment } from "./environment";
import { VersionService } from "../versions/version_service";
import { standaloneVersionSlots } from "../../test_helpers/version_slots";

/** Whether `second` runs while `first` holds its lock. */
async function overlaps(
   first: (fn: () => Promise<void>) => Promise<void>,
   second: (fn: () => Promise<void>) => Promise<void>,
): Promise<boolean> {
   let release!: () => void;
   const held = first(() => new Promise<void>((r) => (release = r)));
   let ran = false;
   const waiting = second(async () => {
      ran = true;
   });
   await new Promise((r) => setTimeout(r, 30));
   const overlapped = ran;
   release();
   await Promise.all([held, waiting]);
   return overlapped;
}

describe("package locks fold the package name", () => {
   let root: string | undefined;
   let env: Environment | undefined;

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => {});
      if (root) fs.rmSync(root, { recursive: true, force: true });
      root = undefined;
      env = undefined;
   });

   it("serializes the package lock of `Sales` and `sales`", async () => {
      root = fs.mkdtempSync(path.join(os.tmpdir(), "package-lock-fold-"));
      env = await Environment.create("env", root, []);
      const e = env;
      expect(
         await overlaps(
            (fn) => e.withPackageLock("Sales", fn),
            (fn) => e.withPackageLock("sales", fn),
         ),
      ).toBe(false);
      // Different packages still run side by side.
      expect(
         await overlaps(
            (fn) => e.withPackageLock("Sales", fn),
            (fn) => e.withPackageLock("orders", fn),
         ),
      ).toBe(true);
   });

   it("serializes a version's lock across the package name's spellings", async () => {
      const versions = new VersionService<unknown>(
         {} as ConstructorParameters<typeof VersionService>[0],
         "env",
         undefined,
         // The slots a version's locks live on (SD-Q14).
         standaloneVersionSlots() as never,
      );
      expect(
         await overlaps(
            (fn) => versions.withVersionLock("Sales", "1.0.0", fn),
            (fn) => versions.withVersionLock("sales", "1.0.0", fn),
         ),
      ).toBe(false);
   });
});
