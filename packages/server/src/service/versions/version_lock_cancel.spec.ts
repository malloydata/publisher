// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A publish's wait for a version's lock ends when the publish's load is
 * cancelled (packageLoad.timeoutMs or its client going away), and the lock
 * is left free for the next holder.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { PackageLoadTimeoutError } from "../../errors";
import { installSettings } from "../../test_helpers/settings_env";
import { withPackageLoadDeadline } from "../sessions/package_load_deadline";
import { VersionService } from "./version_service";
import { standaloneVersionSlots } from "../../test_helpers/version_slots";

describe("a publish waiting for a version's lock", () => {
   let restore: () => void;
   beforeEach(() => {
      ({ restore } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "200" },
      }));
   });
   afterEach(() => restore());

   it("stops waiting at the deadline, and leaves the lock free", async () => {
      const versions = new VersionService<unknown>(
         {} as ConstructorParameters<typeof VersionService>[0],
         "env",
         undefined,
         // The slots a version's locks live on (SD-Q14).
         standaloneVersionSlots() as never,
      );
      let release!: () => void;
      const held = versions.withVersionLock(
         "pkg",
         "1.0.0",
         () => new Promise<void>((r) => (release = r)),
      );
      let ran = false;
      const failure = await withPackageLoadDeadline(
         "pkg",
         () =>
            versions.withVersionLock("pkg", "1.0.0", async () => {
               ran = true;
            }),
         { startedAt: performance.now() },
      ).catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect((failure as PackageLoadTimeoutError).phase).toBe(
         "waiting for the version's lock",
      );
      release();
      await held;
      const next = await Promise.race([
         versions.withVersionLock("pkg", "1.0.0", async () => "free"),
         new Promise((r) => setTimeout(() => r("held"), 30_000)),
      ]);
      expect(next).toBe("free");
      // The cancelled waiter's work never ran, then or once the lock came free.
      await new Promise((r) => setTimeout(r, 50));
      expect(ran).toBe(false);
   });
});
