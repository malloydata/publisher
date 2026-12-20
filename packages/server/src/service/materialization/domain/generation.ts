// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A build's generation, one rule for stored tables and extracts alike
 * (docs/design/stored-generations.md): every build of a table commits a
 * generation, an integer of 1 or more, monotonic per the address the table
 * was built at.
 *
 * - {@link isGeneration}: whether a value is one;
 * - {@link entryGeneration}, {@link namedGeneration}: the generation an
 *   entry or instruction names;
 * - {@link generationAddress}: the address its counter is scoped to (a
 *   stored entry's `builtAddress`, an extract's `extract.address`); two
 *   generations of different addresses are never equal and never ordered;
 * - {@link nextGeneration}: one past every generation known for an address,
 *   what a standalone run writes;
 * - {@link instructionGeneration}: the one check a build instruction's
 *   generation is held to, whatever it builds.
 *
 * The physical write stays per mechanism: only an extract names its table
 * after its generation (`<address>__g<N>`, extract_generation.ts).
 *
 * Pure.
 */

/** Whether `n` is a generation number: an integer of 1 or more. */
export const isGeneration = (n: unknown): n is number =>
   typeof n === "number" && Number.isSafeInteger(n) && n >= 1;

/** A build instruction or a manifest entry: what names a generation. */
export type GenerationCarrier = { generation?: unknown; extract?: object };

/**
 * The generation a manifest entry names, read as {@link namedGeneration}
 * reads it (the top-level field first), or undefined when it names none or
 * its two fields differ. An entry written before stored generations names
 * none, and is still read.
 */
export function entryGeneration(entry: GenerationCarrier): number | undefined {
   const named = namedGeneration(entry);
   return "problem" in named || typeof named.generation !== "number"
      ? undefined
      : named.generation;
}

/**
 * The generation a build instruction or a manifest entry names: its
 * top-level `generation`, else `extract.generation`, an extract's
 * deprecated alias read for one release (`viaAlias`). A problem when both
 * are present and differ. Neither is checked here to be a generation
 * ({@link isGeneration}).
 * deprecation:extract-generation
 */
export function namedGeneration(
   x: GenerationCarrier,
): { generation: unknown; viaAlias: boolean } | { problem: string } {
   const top = x.generation;
   const alias = (x.extract as { generation?: unknown } | undefined)
      ?.generation;
   if (top !== undefined && alias !== undefined && top !== alias) {
      return {
         problem: `its generation ${String(top)} and its extract.generation ${String(alias)} differ: send generation alone (extract.generation is its deprecated alias)`,
      };
   }
   return top !== undefined
      ? { generation: top, viaAlias: false }
      : { generation: alias, viaAlias: alias !== undefined };
}

/**
 * The address an entry's generation counts at: an extract's
 * `extract.address`, a stored table's `builtAddress` (an entry filed under
 * one address may hold a table built at another). Undefined when the entry
 * names neither, so its generation is comparable with none.
 */
export function generationAddress(entry: {
   extract?: { address?: unknown };
   builtAddress?: unknown;
}): string | undefined {
   const address =
      entry.extract !== undefined ? entry.extract.address : entry.builtAddress;
   return typeof address === "string" && address !== "" ? address : undefined;
}

/**
 * The generation a standalone run builds at each address: one past every
 * generation `known` names at it ({@link generationAddress}), 1 at an
 * address none names.
 */
export function generationMinter(
   known: Iterable<GenerationCarrier & { builtAddress?: unknown }>,
): (address: string) => number {
   const byAddress = new Map<string, number[]>();
   for (const entry of known) {
      const address = generationAddress(
         entry as Parameters<typeof generationAddress>[0],
      );
      const generation = entryGeneration(entry);
      if (address === undefined || generation === undefined) continue;
      byAddress.set(address, [...(byAddress.get(address) ?? []), generation]);
   }
   return (address) => nextGeneration(byAddress.get(address) ?? []);
}

/** One past the largest generation in `known` (1 when it holds none). */
export function nextGeneration(known: Iterable<unknown>): number {
   let max = 0;
   for (const g of known) if (isGeneration(g) && g > max) max = g;
   return max + 1;
}

/**
 * The generation a build instruction names, held to the one rule every
 * instruction is: present (when `required`), and an integer of 1 or more.
 * `{ generation: undefined }` when it names none and none is required. A
 * problem is the text of a 400, to follow `buildInstructions for '<id>'`
 * (or an extract's `buildInstructions for extract <target> ('<id>')`).
 */
export function instructionGeneration(
   instruction: GenerationCarrier,
   required: boolean,
): { generation: number | undefined; viaAlias: boolean } | { problem: string } {
   const named = namedGeneration(instruction);
   if ("problem" in named) {
      return {
         problem: `carry a generation that does not hold: ${named.problem}`,
      };
   }
   if (named.generation === undefined) {
      return required
         ? {
              problem:
                 "carry no generation: a build instruction names the generation it builds, as generation: <n>",
           }
         : { generation: undefined, viaAlias: false };
   }
   if (!isGeneration(named.generation)) {
      return {
         problem: `name generation ${String(named.generation)}, which is not an integer of 1 or more`,
      };
   }
   return { generation: named.generation, viaAlias: named.viaAlias };
}
