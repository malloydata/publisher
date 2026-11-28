// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Compiling a declaring file's `#@ persist` companion, for one thing only:
 * each persist-leg source's `BuildTarget` (its address and build SQL). Every
 * other fact is read off the author's source, in the author's compile, by
 * the build plan.
 *
 * The companion is the declaring file itself, flagged, with every
 * source-level `#@` line blanked and one build source appended per source
 * (`text/persist_companion.ts`), compiled over the file's own URL. Isolation
 * is per source:
 *
 *  - a source the companion cannot write (its build name taken, a chain line
 *    that is not one `#@` line, a parameter it cannot forward) is left out;
 *  - a compile error inside one appended build source leaves that source
 *    out, and the companion is compiled again, up to a bound;
 *  - every appended build source must come back as a target or as
 *    unbuildable, and every target must be one: a build source that does
 *    not is left out, and a target that is not one (a `#@` line the
 *    blanking missed) fails the whole companion closed;
 *  - a build source's resolved `#@` route must equal its author's source's;
 *    one that does not is left out.
 *
 * Over a persisted upstream, the companion is compiled again with that
 * upstream's own `#@` notes kept, so Malloy's `buildSQL` reads its table; the
 * target's SQL, and so the address, must be the first compile's.
 *
 * Never throws for a source's sake: a failure is an omission, which the
 * caller reports as `persist_companion_failed`.
 */

import {
   MalloyError,
   type BuildTarget,
   type PersistSource,
} from "@malloydata/malloy";
import { overlayKey } from "../../overlay_key";
import { routeOfNote } from "../../annotation_reader";
import type { GeneratedFiles } from "../text/generated_files";
import { noteSpanKey } from "../text/persist_blanking";
import {
   appendedAt,
   persistCompanionText,
   type ForwardedParameter,
} from "../text/persist_companion";
import {
   declaredStorage,
   deriveAnnotationFields,
} from "./persist_source_fields";

/** One persist-leg source of the declaring file, as the leg selected it. */
export interface PersistLegSource {
   sourceID: string;
   sourceName: string;
   /** Its compiled definition, in the declaring file's compile. */
   def: Record<string, unknown>;
   /** The author's source, in the declaring file's compile. */
   author: PersistSource;
   /**
    * The sourceIDs of the persisted upstreams its build reads (its nearest
    * stored sources the persist leg owns), whose own `#@` notes the second
    * compile keeps.
    */
   persistUpstreams: readonly string[];
}

/** What the companion gave each source. */
interface CompanionTargets {
   /** A target, or why the compile could not key it, by sourceID. */
   built: Map<string, { target: BuildTarget } | { unkeyable: string }>;
   /** Why each source left out was left out, by sourceID. */
   omitted: Map<string, string>;
}

/** How many build sources one companion may leave out, at most. */
const MAX_LEFT_OUT = 32;

interface NoteLike {
   text: string;
   at?: { url: string; range: { start: { line: number; character: number } } };
}

/** A source's effective note chain, inherited levels first. */
function chainNotes(annotations: unknown, depth = 0): NoteLike[] {
   if (!annotations || typeof annotations !== "object" || depth > 64) return [];
   const a = annotations as {
      notes?: NoteLike[];
      blockNotes?: NoteLike[];
      inherits?: unknown;
   };
   return [
      ...chainNotes(a.inherits, depth + 1),
      ...(a.blockNotes ?? []),
      ...(a.notes ?? []),
   ];
}

/** A source's full effective `#@` chain, inherited notes first. */
function persistChain(def: Record<string, unknown>): NoteLike[] {
   return chainNotes(def.annotations).filter(
      (note) => routeOfNote(note.text) === "@",
   );
}

const ATOMIC_TYPES = new Set([
   "string",
   "number",
   "boolean",
   "date",
   "timestamp",
]);

/**
 * A literal default, as a compiled parameter's `value` holds one: a date at
 * day grain (a coarser one would be written back finer) and a timestamp with
 * no zone, as their text.
 */
function literalDefault(
   value: unknown,
): string | number | boolean | { time: string } | undefined {
   const v = value as
      | {
           node?: unknown;
           literal?: unknown;
           timezone?: unknown;
           typeDef?: { timeframe?: unknown };
        }
      | null
      | undefined;
   if (!v || typeof v !== "object") return undefined;
   if (
      (v.node === "dateLiteral" || v.node === "timestampLiteral") &&
      typeof v.literal === "string" &&
      v.timezone === undefined &&
      (v.node === "timestampLiteral" ||
         v.typeDef?.timeframe === undefined ||
         v.typeDef.timeframe === "day")
   ) {
      return { time: v.literal };
   }
   if (v.node === "stringLiteral" && typeof v.literal === "string") {
      return v.literal;
   }
   if (v.node === "numberLiteral" && typeof v.literal === "string") {
      const n = Number(v.literal);
      return Number.isFinite(n) ? n : undefined;
   }
   if (v.node === "true") return true;
   if (v.node === "false") return false;
   return undefined;
}

/** The parameters a source forwards, or why one cannot be. */
function forwardedParameters(
   def: Record<string, unknown>,
): ForwardedParameter[] | { refuse: string } {
   const params = def.parameters;
   if (!params || typeof params !== "object") return [];
   const out: ForwardedParameter[] = [];
   for (const [name, raw] of Object.entries(
      params as Record<string, unknown>,
   )) {
      const p = raw as { type?: unknown; value?: unknown };
      if (typeof p.type !== "string" || !ATOMIC_TYPES.has(p.type)) {
         return {
            refuse: `its parameter '${name}' is of a type the companion cannot forward`,
         };
      }
      const forwarded: ForwardedParameter = {
         name,
         type: p.type as ForwardedParameter["type"],
      };
      if (p.value !== undefined && p.value !== null) {
         const d = literalDefault(p.value);
         if (d === undefined) {
            return {
               refuse: `its parameter '${name}' has a default the companion cannot forward`,
            };
         }
         forwarded.default = d;
      }
      out.push(forwarded);
   }
   return out;
}

/** Every target and unbuildable source a companion compile came back with. */
type CompiledTargets = Awaited<
   ReturnType<
      Awaited<
         ReturnType<GeneratedFiles["compile"]>
      >["runtime"]["getBuildTargets"]
   >
>;

/** The compile errors located in the declaring file, by zero-based line. */
function errorLines(err: unknown, href: string): number[] | undefined {
   if (!(err instanceof MalloyError)) return undefined;
   const lines: number[] = [];
   for (const p of err.problems as {
      severity?: string;
      at?: { url?: string; range?: { start: { line: number } } };
   }[]) {
      if ((p.severity ?? "error") !== "error") continue;
      const line = p.at?.range?.start.line;
      if (
         p.at?.url === undefined ||
         overlayKey(p.at.url) !== overlayKey(href)
      ) {
         return undefined;
      }
      if (line === undefined) return undefined;
      lines.push(line);
   }
   return lines;
}

/** One compile of the companion, leaving out build sources that fail. */
async function compileLeavingOut(args: {
   files: GeneratedFiles;
   href: string;
   blanked: ReadonlyMap<string, string>;
   authorText: string;
   declaredNames: ReadonlySet<string>;
   sources: readonly PersistLegSource[];
   omitted: Map<string, string>;
}): Promise<
   | {
        targets: CompiledTargets;
        appended: ReturnType<typeof persistCompanionText>["appended"];
     }
   | { failed: string }
> {
   let remaining = args.sources.filter((s) => !args.omitted.has(s.sourceID));
   for (let pass = 0; pass <= MAX_LEFT_OUT; pass++) {
      const inputs = [];
      for (const s of remaining) {
         const parameters = forwardedParameters(s.def);
         if ("refuse" in parameters) {
            args.omitted.set(s.sourceID, parameters.refuse);
            continue;
         }
         inputs.push({
            sourceName: s.sourceName,
            notes: persistChain(s.def).map((n) => n.text),
            parameters,
         });
      }
      const text = persistCompanionText(
         args.authorText,
         inputs,
         args.declaredNames,
      );
      for (const r of text.refused) {
         const s = remaining.find((x) => x.sourceName === r.sourceName);
         if (s) args.omitted.set(s.sourceID, r.reason);
      }
      remaining = remaining.filter((s) => !args.omitted.has(s.sourceID));
      if (text.appended.length === 0) return { failed: "no build source" };
      const overlay = new Map(args.blanked);
      overlay.set(overlayKey(args.href), text.text);
      try {
         const compiled = await args.files.compile(new URL(args.href), overlay);
         const targets = await compiled.runtime.getBuildTargets(compiled.model);
         return { targets, appended: text.appended };
      } catch (err) {
         const lines = errorLines(err, args.href);
         const hit = lines?.map((l) => appendedAt(text.appended, l));
         if (!hit || hit.length === 0 || hit.some((h) => h === undefined)) {
            return { failed: err instanceof Error ? err.message : String(err) };
         }
         for (const h of hit) {
            const s = remaining.find((x) => x.sourceName === h?.sourceName);
            if (s) {
               args.omitted.set(
                  s.sourceID,
                  "its build source did not compile in the persist companion",
               );
            }
         }
         remaining = remaining.filter((s) => !args.omitted.has(s.sourceID));
      }
   }
   return { failed: "too many build sources failed to compile" };
}

/**
 * Each appended build source's outcome, by its author's sourceID, the
 * two-way invariant applied: undefined when a target is not an appended
 * build source of this file.
 */
function collectTargets(
   targets: CompiledTargets,
   appended: ReturnType<typeof persistCompanionText>["appended"],
   href: string,
   sources: readonly PersistLegSource[],
):
   | Map<
        string,
        { target: BuildTarget; source: PersistSource } | { unkeyable: string }
     >
   | undefined {
   const out = new Map<
      string,
      { target: BuildTarget; source: PersistSource } | { unkeyable: string }
   >();
   // A build source is ours by its sourceID: an appended name, in this file.
   const ours = (source: PersistSource): string | undefined => {
      const at = source.sourceID.lastIndexOf("@");
      if (at < 0) return undefined;
      if (overlayKey(source.sourceID.slice(at + 1)) !== overlayKey(href)) {
         return undefined;
      }
      const buildName = source.sourceID.slice(0, at);
      const a = appended.find((x) => x.buildSourceName === buildName);
      return sources.find((x) => x.sourceName === a?.sourceName)?.sourceID;
   };
   for (const connection of targets.connections) {
      for (const target of connection.targets) {
         for (const source of target.sources) {
            const id = ours(source);
            if (id === undefined) return undefined;
            out.set(id, { target, source });
         }
      }
   }
   for (const { source, problem } of targets.unbuildable) {
      const id = ours(source);
      if (id === undefined) return undefined;
      out.set(id, { unkeyable: problem.message });
   }
   return out;
}

/** Whether `sourceID` names the source `name` declared in the file at `href`. */
function sameSourceID(sourceID: string, name: string, href: string): boolean {
   const at = sourceID.lastIndexOf("@");
   return (
      at >= 0 &&
      sourceID.slice(0, at) === name &&
      overlayKey(sourceID.slice(at + 1)) === overlayKey(href)
   );
}

/** Whether a build source's resolved `#@` route is its author's source's. */
function sameRoute(a: PersistSource, b: PersistSource): boolean {
   try {
      return (
         JSON.stringify(deriveAnnotationFields(a)) ===
            JSON.stringify(deriveAnnotationFields(b)) &&
         declaredStorage(a) === declaredStorage(b)
      );
   } catch {
      return false;
   }
}

/**
 * Each source's `BuildTarget` from the companion of the file at `href`, whose
 * compiled definition is `modelDef`, or why the source was left out.
 */
export async function companionTargets(args: {
   files: GeneratedFiles;
   href: string;
   modelDef: { contents?: Record<string, unknown> };
   sources: readonly PersistLegSource[];
   /** Each persist-leg source of the package's compile, by sourceID: an upstream. */
   upstreamDefs: ReadonlyMap<string, Record<string, unknown>>;
}): Promise<CompanionTargets> {
   const omitted = new Map<string, string>();
   const built: CompanionTargets["built"] = new Map();
   const failAll = (why: string) => {
      for (const s of args.sources) {
         if (!omitted.has(s.sourceID)) omitted.set(s.sourceID, why);
      }
      built.clear();
      return { built, omitted };
   };
   const blanked = await args.files.blanked(args.modelDef);
   if (!blanked) return failAll("its files' #@ lines could not be blanked");
   const authorText =
      blanked.get(overlayKey(args.href)) ??
      (await args.files.readIfAny(args.href));
   if (authorText === undefined) return failAll("its file could not be read");
   const declaredNames = new Set(Object.keys(args.modelDef.contents ?? {}));
   const first = await compileLeavingOut({
      files: args.files,
      href: args.href,
      blanked,
      authorText,
      declaredNames,
      sources: args.sources,
      omitted,
   });
   if ("failed" in first)
      return failAll(`the persist companion did not compile (${first.failed})`);
   const outcomes = collectTargets(
      first.targets,
      first.appended,
      args.href,
      args.sources,
   );
   if (!outcomes) {
      return failAll(
         "the persist companion planned a source it did not append",
      );
   }
   for (const s of args.sources) {
      if (omitted.has(s.sourceID)) continue;
      const o = outcomes.get(s.sourceID);
      if (!o) {
         omitted.set(
            s.sourceID,
            "its build source came back as neither a target nor unbuildable",
         );
      } else if ("unkeyable" in o) {
         built.set(s.sourceID, o);
      } else if (!sameRoute(o.source, s.author)) {
         omitted.set(
            s.sourceID,
            "its build source's #@ route is not its source's",
         );
      } else {
         built.set(s.sourceID, { target: o.target });
      }
   }
   await chainedTargets(args, authorText, declaredNames, built, omitted);
   return { built, omitted };
}

/**
 * The targets of the sources that read a persisted upstream, from a second
 * compile that keeps those upstreams' own `#@` notes, so the build SQL reads
 * their tables. A target whose SQL differs from the first compile's is left
 * out: its address would move.
 */
async function chainedTargets(
   args: Parameters<typeof companionTargets>[0],
   authorText: string,
   declaredNames: ReadonlySet<string>,
   built: CompanionTargets["built"],
   omitted: Map<string, string>,
): Promise<void> {
   const chained = args.sources.filter(
      (s) =>
         s.persistUpstreams.length > 0 &&
         built.has(s.sourceID) &&
         "target" in (built.get(s.sourceID) ?? {}),
   );
   if (chained.length === 0) return;
   const keep = new Set<string>();
   for (const s of chained) {
      for (const id of s.persistUpstreams) {
         const def = args.upstreamDefs.get(id);
         for (const note of persistChain(def ?? {})) {
            if (note.at)
               keep.add(noteSpanKey(note.at.url, note.at.range as never));
         }
      }
   }
   const kept = await args.files.blanked(args.modelDef, keep);
   const fail = (why: string) => {
      for (const s of chained) {
         built.delete(s.sourceID);
         omitted.set(s.sourceID, why);
      }
   };
   if (!kept) return fail("its upstreams' #@ lines could not be kept");
   const text = kept.get(overlayKey(args.href)) ?? authorText;
   const localOmitted = new Map(omitted);
   const second = await compileLeavingOut({
      files: args.files,
      href: args.href,
      blanked: kept,
      authorText: text,
      declaredNames,
      sources: chained,
      omitted: localOmitted,
   });
   if ("failed" in second) {
      return fail(
         `the persist companion over its stored upstreams did not compile (${second.failed})`,
      );
   }
   // The target whose sources include a build source of this name.
   const targetOf = (buildSourceName: string): BuildTarget | undefined => {
      for (const connection of second.targets.connections) {
         for (const target of connection.targets) {
            const hit = target.sources.some((source) =>
               sameSourceID(source.sourceID, buildSourceName, args.href),
            );
            if (hit) return target;
         }
      }
      return undefined;
   };
   for (const s of chained) {
      const first = built.get(s.sourceID);
      const appended = second.appended.find(
         (a) => a.sourceName === s.sourceName,
      );
      const target = appended ? targetOf(appended.buildSourceName) : undefined;
      if (
         !first ||
         !("target" in first) ||
         !target ||
         target.sql !== first.target.sql
      ) {
         built.delete(s.sourceID);
         omitted.set(
            s.sourceID,
            "its build over its stored upstreams' tables would not keep its address",
         );
         continue;
      }
      built.set(s.sourceID, { target });
   }
}
