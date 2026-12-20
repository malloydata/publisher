// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A VersionHost's `versionSlotLock` for a spec that builds a VersionService
 * over a fake host: the slots live on package nodes of a registry of its
 * own, as an Environment's do (docs/design/server-domain.md §1.2, SD-Q14).
 * Each node is registered on first use and kept: a fake host's package lock
 * is a lock of its own, not the node's, so a version lock taken under it
 * must not reserve a node under the registry's lock.
 */

import { PackageRegistry } from "../service/environment/package_node";
import type { SlotLock } from "../service/versions/version_service";

export function standaloneVersionSlots(): {
   versionSlotLock(
      packageName: string,
      versionId: string,
      kind: "versionSlot" | "versionSlotFiles",
   ): Promise<SlotLock>;
} {
   const registry = new PackageRegistry();
   return {
      versionSlotLock: async (packageName, versionId, kind) => {
         const node = registry.ensure(packageName);
         const slot = node.versionSlot(versionId);
         const lock = kind === "versionSlot" ? slot.lock : slot.filesLock;
         const granted = lock.acquire();
         return {
            acquire: () =>
               granted.then((release) => () => {
                  release();
                  node.releaseSlot(slot);
               }),
            holding: (fn) => lock.holding(fn),
         };
      },
   };
}
