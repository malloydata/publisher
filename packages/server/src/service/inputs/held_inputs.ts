// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The inputs of the versions this server holds, in memory: what a query's
 * permit and a check ask of each contract. Versions that
 * have an equal input share one copy.
 */

import type { VersionInput } from "./checker";
import type { InputContract, VersionContract } from "./contract";
import { type NeededColumn, neededColumns } from "./judge";
import { type HeldContract, nameOf, versionInput } from "./query_reads";
import type { InputName } from "./read_inputs";
import { columnKey } from "./check_round";
import type { InputVerdict } from "./verdict";

/** Names one version of one environment. */
export interface VersionKey {
   environmentId: string;
   packageName: string;
   versionId: string;
}

export class HeldInputs {
   /** By environment, then by version. */
   private readonly versions = new Map<string, Map<string, HeldContract>>();
   /** Each distinct input, with how often a held version has it. */
   private readonly shared = new Map<
      string,
      { input: InputContract; uses: number }
   >();

   /**
    * Holds `contract` for `version`, in place of the one it had.
    * `refusedBefore` has the last verdict of an earlier release on each input
    * that it refused, by {@link inputKey}. Nothing vouches for an input of `unread`
    * until a check has read it.
    */
   hold(
      version: VersionKey,
      contract: VersionContract,
      refusedBefore: ReadonlyMap<string, InputVerdict> = new Map(),
      unread: readonly string[] = [],
   ): void {
      // The new one first: what both have stays shared.
      const inputs = contract.inputs.map((input) => this.share(small(input)));
      this.release(version);
      const { environmentId } = version;
      const held =
         this.versions.get(environmentId) ?? new Map<string, HeldContract>();
      held.set(keyOf(version), {
         inputs,
         refusedBefore: new Map([
            ...[...refusedBefore].map(
               ([key, verdict]) => [key, whyOf(verdict)] as const,
            ),
            ...unread.map((key) => [key, "unread"] as const),
         ]),
         ...(contract.capturedBy ? { capturedBy: contract.capturedBy } : {}),
      });
      this.versions.set(environmentId, held);
   }

   release(version: VersionKey): void {
      const held = this.versions.get(version.environmentId);
      for (const input of held?.get(keyOf(version))?.inputs ?? []) {
         const key = JSON.stringify(input);
         const one = this.shared.get(key);
         if (one && --one.uses === 0) this.shared.delete(key);
      }
      held?.delete(keyOf(version));
      if (held?.size === 0) this.versions.delete(version.environmentId);
   }

   /** Undefined for a version whose contract is not held, or not yet. */
   of(version: VersionKey): HeldContract | undefined {
      return this.versions.get(version.environmentId)?.get(keyOf(version));
   }

   /** Every distinct input that a held version reads through the connection. */
   on(environmentId: string, connectionName: string): VersionInput[] {
      const found = new Map<InputContract, Map<string, VersionInput>>();
      for (const held of this.heldIn(environmentId)) {
         for (const input of held.inputs) {
            if (input.connectionName !== connectionName) continue;
            const one = versionInput(held, input, BY_NAME);
            // An equal input is the same object, and a release judges its own.
            const others = found.get(input) ?? new Map<string, VersionInput>();
            others.set(
               JSON.stringify([one.capturedBy, one.refusedBefore]),
               one,
            );
            found.set(input, others);
         }
      }
      return [...found.values()].flatMap((others) => [...others.values()]);
   }

   /** Every input of a held version. */
   inputsOf(version: VersionKey): VersionInput[] | undefined {
      const held = this.of(version);
      return held?.inputs.map((input) => versionInput(held, input, BY_NAME));
   }

   /** The columns that the held versions read of `input`, joined over all of them. */
   columns(environmentId: string, input: InputName): readonly NeededColumn[] {
      const needed = new Map<string, NeededColumn>();
      for (const { capturedBy, inputs } of this.heldIn(environmentId)) {
         for (const one of inputs) {
            if (one.connectionName !== input.connectionName) continue;
            const { kind, asked } = nameOf(one, BY_NAME);
            if (kind !== input.kind || asked !== input.asked) continue;
            for (const column of neededColumns(one, capturedBy)) {
               needed.set(columnKey(column), column);
            }
         }
      }
      return [...needed.values()];
   }

   private heldIn(environmentId: string): Iterable<HeldContract> {
      return this.versions.get(environmentId)?.values() ?? [];
   }

   private share(input: InputContract): InputContract {
      const key = JSON.stringify(input);
      const one = this.shared.get(key) ?? { input, uses: 0 };
      one.uses += 1;
      this.shared.set(key, one);
      return one.input;
   }
}

export const keyOf = ({ packageName, versionId }: VersionKey): string =>
   JSON.stringify([packageName, versionId]);

/** Why `verdict` refused, or undefined for one that did not. */
function whyOf(verdict: InputVerdict): VersionInput["refusedBefore"] {
   if (verdict.verdict !== "refused") return undefined;
   const found = verdict.findings.find(
      (f) => f.code !== "load-check-incomplete",
   );
   return found ? { code: found.code, cause: found.cause } : "unread";
}

/** A `virtual()` handle is asked for as the table of its name. */
const BY_NAME = { tableOf: (_: string, handle: string) => handle };

/** `input` with only what the judge and an explanation read of it. */
function small({ alsoAskedAs: _, ...input }: InputContract): InputContract {
   return input;
}
