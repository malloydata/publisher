// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Environment } from "../service/environment/environment";
import type { Package } from "../service/package/package";
import type { VersionSlot as Slot } from "../service/environment/version_slot";

type VersionSlot = Slot<Package>;

interface SlotReader {
   peekSlot(packageName: string, versionId?: string): VersionSlot | undefined;
   stateSlot(packageName: string, versionId?: string): VersionSlot;
}

/**
 * The slot a version's runtime state lives on (docs/design/server-domain.md
 * §1.5), when it has one: what a spec reads in place of the environment's
 * per-version maps the slot replaced.
 */
export function peekVersionSlot(
   env: Environment,
   packageName: string,
   versionId?: string,
): VersionSlot | undefined {
   return (env as unknown as SlotReader).peekSlot(packageName, versionId);
}

/** {@link peekVersionSlot}, made when there is none: for a spec that seeds state. */
export function versionSlotOf(
   env: Environment,
   packageName: string,
   versionId?: string,
): VersionSlot {
   return (env as unknown as SlotReader).stateSlot(packageName, versionId);
}

/**
 * One field of every version slot, read and written as the per-version map
 * it replaced: keyed by `JSON.stringify([package, version])`.
 */
export function versionSlotField<V>(
   env: Environment,
   field: {
      get(slot: VersionSlot): V | undefined;
      set(slot: VersionSlot, value: V | undefined): void;
   },
): {
   get(key: string): V | undefined;
   has(key: string): boolean;
   set(key: string, value: V): void;
   delete(key: string): void;
} {
   const parse = (key: string) => JSON.parse(key) as [string, string];
   return {
      get: (key) => {
         const slot = peekVersionSlot(env, ...parse(key));
         return slot ? field.get(slot) : undefined;
      },
      has: (key) => {
         const slot = peekVersionSlot(env, ...parse(key));
         return slot !== undefined && field.get(slot) !== undefined;
      },
      set: (key, value) => field.set(versionSlotOf(env, ...parse(key)), value),
      delete: (key) => {
         const slot = peekVersionSlot(env, ...parse(key));
         if (slot) field.set(slot, undefined);
      },
   };
}
