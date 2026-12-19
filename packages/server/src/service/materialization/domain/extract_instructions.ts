// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A host's extract instructions held to the contract (docs/extracts.md,
 * "Building a generation"): which instructions build an extract, each
 * checked for its generation, its table's name, its destination, its mode
 * and base, and the generations it echoes (`readEchoedGeneration`), or
 * refused with a 400's text.
 *
 * Pure.
 */

import type { BuildInstruction, ManifestEntry } from "./types";
import {
   generationTable,
   isGeneration,
   namedGeneration,
   tableGeneration,
   type EchoedGeneration,
   type ExtractBuildOrder,
   type PlannedExtract,
} from "./extract_generation";

/**
 * An echoed manifest entry of an extract's generation, read against what
 * this version plans for it (`expected`): the generation it names, its table
 * by the name rule (`<address>__g<generation>`, or with `extract.snapshot`
 * its base's `<address>__g<base.generation>`, the base before it), its
 * destination, and its address and target. A problem is the text of a 400.
 */
export function readEchoedGeneration(
   entry: ManifestEntry | undefined,
   expected: { target: string; address: string; destination: string },
): EchoedGeneration | { problem: string } {
   const x = entry?.extract;
   if (!entry || !x) {
      return { problem: "it is not an extract's manifest entry (no extract)" };
   }
   if (
      typeof x.target !== "string" ||
      x.target.toLowerCase() !== expected.target.toLowerCase()
   ) {
      return {
         problem: `its extract.target ${String(x.target)} is not ${expected.target}`,
      };
   }
   if (x.address !== expected.address) {
      return {
         problem: `its extract.address ${String(x.address)} is not this version's plan's, ${expected.address}`,
      };
   }
   const named = namedGeneration(entry);
   if ("problem" in named) return { problem: named.problem };
   if (!isGeneration(named.generation)) {
      return {
         problem: `its generation ${String(named.generation)} is not an integer of 1 or more`,
      };
   }
   const generation = named.generation;
   const snapshot = x.snapshot;
   const base = x.base?.generation;
   if (snapshot === undefined) {
      return {
         problem:
            "it names no snapshot: every generation's entry names the snapshot it is read at",
      };
   }
   if (
      typeof snapshot !== "number" ||
      !Number.isSafeInteger(snapshot) ||
      snapshot < 0
   ) {
      return {
         problem: `its extract.snapshot ${String(snapshot)} is not a DuckLake snapshot id`,
      };
   }
   if (x.base !== undefined && (!isGeneration(base) || base >= generation)) {
      return {
         problem: `its extract.base.generation ${String(base)} is not a generation before ${generation}`,
      };
   }
   // A full generation is read from its own table. An incremental one is
   // read from the table of the full generation its chain of bases starts
   // at: `<address>__g<k>`, k no later than its base (k is its base itself
   // when the base is full).
   let table: string;
   if (base === undefined) {
      table = generationTable(expected.address, generation);
      if (entry.physicalTableName !== table) {
         return {
            problem: `it names the table ${String(entry.physicalTableName)}, where generation ${generation} is written to ${table}`,
         };
      }
   } else {
      const k = tableGeneration(entry.physicalTableName, expected.address);
      if (k === undefined || k > base) {
         return {
            problem: `it names the table ${String(entry.physicalTableName)}, where incremental generation ${generation} is read from ${expected.address}__g<n>, the table of a generation no later than its base ${base}`,
         };
      }
      table = entry.physicalTableName;
   }
   if (
      (entry.destination ?? "").toLowerCase() !==
      expected.destination.toLowerCase()
   ) {
      return {
         problem: `it names destination ${String(entry.destination)}, not ${expected.destination}, the storage destination over the target's catalog`,
      };
   }
   return {
      target: expected.target,
      address: expected.address,
      generation,
      table,
      snapshot,
      ...(base !== undefined ? { base } : {}),
      ...(entry.dataAsOf !== undefined ? { dataAsOf: entry.dataAsOf } : {}),
   };
}

/**
 * A host's instructions, split: those whose `sourceEntityId` is an extract's
 * plan entry, each checked against the contract, and the rest, untouched.
 * Every problem found is listed in `problems` (each the text of a 400):
 * an extract's instruction with no `extract`, or one that is not an
 * extract's with one; a generation, on any instruction, that is not an
 * integer of 1 or more (a stored table's is optional); a
 * table name that is not exactly `<address>__g<generation>`, bare (its
 * base's for an incremental generation); a destination that is not the one
 * over the target connection's catalog; an `incremental` mode on an extract
 * that does not declare it, or with no base before its generation, or with
 * `reseed`; two instructions for one extract; an extract refused at load.
 */
export function checkExtractInstructions(
   instructions: readonly BuildInstruction[],
   planned: readonly PlannedExtract[],
): {
   extracts: ExtractBuildOrder[];
   others: BuildInstruction[];
   problems: string[];
   /** The extracts whose instructions named their generation by the deprecated `extract.generation` alone, by sourceEntityId. */
   generationAliases: string[];
} {
   const byEntity = new Map(planned.map((p) => [p.sourceEntityId, p]));
   const extracts: ExtractBuildOrder[] = [];
   const others: BuildInstruction[] = [];
   const problems: string[] = [];
   const seen = new Set<string>();
   const generationAliases: string[] = [];
   for (const instruction of instructions) {
      const p = byEntity.get(instruction.sourceEntityId);
      if (!p) {
         if (instruction.extract !== undefined) {
            problems.push(
               `buildInstructions for '${instruction.sourceEntityId}' carry extract, which only an extract's instruction takes: it is not an extract's plan entry`,
            );
         }
         // A stored table's generation is optional: written back on its
         // entry, never read to decide a build.
         if (
            instruction.generation !== undefined &&
            !isGeneration(instruction.generation)
         ) {
            problems.push(
               `buildInstructions for '${instruction.sourceEntityId}' name generation ${String(instruction.generation)}, which is not an integer of 1 or more`,
            );
         }
         others.push(instruction);
         continue;
      }
      const at = `buildInstructions for extract ${p.target} ('${p.sourceEntityId}')`;
      if (seen.has(p.sourceEntityId)) {
         problems.push(
            `${at} appear more than once: a run builds one generation of an extract`,
         );
         continue;
      }
      seen.add(p.sourceEntityId);
      const checked = checkExtractInstruction(instruction, p, planned);
      if (typeof checked === "string") {
         problems.push(`${at} ${checked}`);
         continue;
      }
      extracts.push(checked);
      const named = namedGeneration(instruction);
      if (!("problem" in named) && named.viaAlias) {
         generationAliases.push(instruction.sourceEntityId);
      }
   }
   return { extracts, others, problems, generationAliases };
}

/** One extract's instruction as an order, or what is wrong with it. */
function checkExtractInstruction(
   given: BuildInstruction,
   p: PlannedExtract,
   planned: readonly PlannedExtract[],
): ExtractBuildOrder | string {
   if (p.refusal) {
      return `name an extract refused when the package loaded (${p.refusal.code}): it is never built`;
   }
   if (given.generation === undefined && given.extract === undefined) {
      return "carry no generation: an extract's instruction names the generation it builds, as generation: <n>";
   }
   const named = namedGeneration(given);
   if ("problem" in named)
      return `carry a generation that does not hold: ${named.problem}`;
   if (!isGeneration(named.generation)) {
      return `name generation ${String(named.generation)}, which is not an integer of 1 or more`;
   }
   const generation = named.generation;
   // The instruction as the rest of the run reads it: its generation in
   // both places, whichever the host sent.
   const extract = { ...given.extract, generation };
   const instruction: BuildInstruction = { ...given, generation, extract };
   const mode = extract.mode ?? "full";
   if (mode !== "full" && mode !== "incremental") {
      return `name mode ${String(mode)}, where an extract's build is full or incremental`;
   }
   const base = checkMode(instruction, p, mode);
   if (typeof base === "string") return base;
   // An incremental generation's table is its base entry's, checked below.
   if (
      mode === "full" &&
      instruction.physicalTableName !== generationTable(p.address, generation)
   ) {
      return `name the table ${instruction.physicalTableName}, where generation ${generation} is written to ${generationTable(p.address, generation)}, bare: it is written in the destination's destinationSchema`;
   }
   if (!p.destination) {
      return `cannot build: no storage destination builds extracts for ${p.connection}`;
   }
   if (
      (instruction.destination ?? "").toLowerCase() !==
      p.destination.name.toLowerCase()
   ) {
      return `name destination ${String(instruction.destination)}, where it is built in ${p.destination.name}, the storage destination over ${p.connection}'s catalog`;
   }
   if (
      instruction.realization !== undefined &&
      instruction.realization !== "COPY"
   ) {
      return `name realization ${instruction.realization}`;
   }
   // Where it starts from: the base generation's entry, and each upstream
   // generation's, as the host echoes them, held to this version's plan.
   let baseEntry: EchoedGeneration | undefined;
   if (mode === "incremental") {
      const read = readEchoedGeneration(extract.base?.entry, {
         target: p.target,
         address: p.address,
         destination: p.destination.name,
      });
      if ("problem" in read) {
         return `carry a base.entry that does not hold: ${read.problem}`;
      }
      if (read.generation !== base) {
         return `carry a base.entry of generation ${read.generation}, not base generation ${String(base)}`;
      }
      if (instruction.physicalTableName !== read.table) {
         return `name the table ${instruction.physicalTableName}, where an incremental generation commits onto its base's table, ${read.table}, bare: it is written in the destination's destinationSchema`;
      }
      baseEntry = read;
   }
   const upstreamEntries = checkUpstreamEntries(
      extract.upstreams ?? [],
      p,
      planned,
   );
   if (typeof upstreamEntries === "string") return upstreamEntries;
   return {
      instruction,
      planned: p,
      generation,
      mode,
      ...(base !== undefined ? { base } : {}),
      table: instruction.physicalTableName,
      ...(baseEntry ? { baseEntry } : {}),
      upstreamEntries,
   };
}

/** An incremental instruction's base generation, undefined for a full one, or what is wrong. */
function checkMode(
   instruction: BuildInstruction,
   p: PlannedExtract,
   mode: "full" | "incremental",
): number | undefined | string {
   const extract = instruction.extract!;
   if (mode === "full") {
      return extract.base !== undefined
         ? "name a base generation for a full generation: only an incremental one has a base"
         : undefined;
   }
   if (!p.incremental) {
      return 'ask for an incremental generation of an extract that does not declare refresh="incremental"';
   }
   if (instruction.reseed === true) {
      return "ask for an incremental generation and a reseed: a reseed builds a full generation";
   }
   if (!isGeneration(extract.base?.generation)) {
      return "ask for an incremental generation with no base generation: name the generation whose table it commits onto, as base: {generation: <n>}";
   }
   const base = extract.base!.generation;
   if (base >= extract.generation!) {
      return `name base generation ${base}, which is not before generation ${String(extract.generation)}`;
   }
   return base;
}

/** A chained extract's echoed upstream entries, by upstream target (lower case), or what is wrong. */
function checkUpstreamEntries(
   entries: readonly ManifestEntry[],
   p: PlannedExtract,
   planned: readonly PlannedExtract[],
): Record<string, EchoedGeneration> | string {
   const out: Record<string, EchoedGeneration> = {};
   for (const entry of entries) {
      const target = String(entry?.extract?.target ?? "").toLowerCase();
      const upstream = planned.find((u) => u.target.toLowerCase() === target);
      if (!p.upstreams.includes(target) || !upstream) {
         return `carry an upstreams entry for ${String(entry?.extract?.target)}, which ${p.target} does not read`;
      }
      if (out[target]) {
         return `carry two upstreams entries for ${upstream.target}`;
      }
      if (!upstream.destination) {
         return `carry an upstreams entry for ${upstream.target}, which no storage destination builds`;
      }
      const read = readEchoedGeneration(entry, {
         target: upstream.target,
         address: upstream.address,
         destination: upstream.destination.name,
      });
      if ("problem" in read) {
         return `carry an upstreams entry for ${upstream.target} that does not hold: ${read.problem}`;
      }
      out[target] = read;
   }
   return out;
}
