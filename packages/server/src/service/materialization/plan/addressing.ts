// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where a persist source's table lives and what it is keyed by: the build
 * order Malloy's `getBuildTargets` reports, the build target each source maps
 * onto, the content address (`sourceEntityId`) every plan, build and serve
 * path agrees on, and the compiler's own key. The address is the table's text
 * address (`publisher-stored/1`, plan/text_addresses.ts), which the plan
 * computes once; a table with none is never addressed under a guessed one.
 */

import {
   declaredBuild,
   targetBuildSQL,
   targetKeySQL,
} from "../../governance/build_statement";
import type {
   BuildManifest,
   BuildTarget,
   ConnectionBuild,
   PersistSource,
   UnbuildableSource,
} from "@malloydata/malloy";
import { digest } from "../../address/digest";
import { errorCodeOf } from "../../../error_code";
import { tableNamesFoldCase } from "../domain/storage_table_path";
import { tableNamesMeet } from "../domain/table_name";
import { deriveAnnotationFields } from "./persist_source_fields";
import type { PlannedReads, SourceBuild } from "../domain/compiled_build_plan";
import { targetUpstreams } from "./table_reads";
import { sourceReads } from "../../model/ir/source_reads";
import {
   type UpstreamSchemaReadings,
   type UpstreamTable,
   type UpstreamTableSchema,
   upstreamSchemasOf,
   upstreamTableKey,
} from "../domain/upstream_schemas";
import { assertTestSeam } from "../../../test_seam";

/** Project Malloy's targets for one connection into a {@link SourceBuild}. */
function sourceBuildOf(
   build: ConnectionBuild,
   unbuildable: UnbuildableSource[],
): SourceBuild {
   const order: string[] = [];
   const dependsOn: Record<string, string[]> = {};
   for (const target of build.targets) {
      for (const source of target.sources) {
         order.push(source.sourceID);
         dependsOn[source.sourceID] = targetUpstreams(source, target);
      }
   }
   // Malloy reports an unbuildable source without the tables it reads.
   for (const { source } of unbuildable) {
      if (source.connectionName !== build.connectionName) continue;
      order.push(source.sourceID);
      dependsOn[source.sourceID] = [];
   }
   return { connectionName: build.connectionName, order, dependsOn };
}

/**
 * {@link sourceBuildOf} for every connection `getBuildTargets` answered,
 * including one whose only persist sources were unbuildable.
 */
export function sourceBuildsOf(targets: {
   connections: ConnectionBuild[];
   unbuildable: UnbuildableSource[];
}): SourceBuild[] {
   const builds = targets.connections.map((c) =>
      sourceBuildOf(c, targets.unbuildable),
   );
   const planned = new Set(builds.map((b) => b.connectionName));
   for (const { source } of targets.unbuildable) {
      if (planned.has(source.connectionName)) continue;
      planned.add(source.connectionName);
      builds.push(
         sourceBuildOf(
            { connectionName: source.connectionName, targets: [] },
            targets.unbuildable,
         ),
      );
   }
   return builds;
}

/** Every persist source `getBuildTargets` named, planned or unbuildable. */
export function plannedSources(targets: {
   connections: ConnectionBuild[];
   unbuildable: UnbuildableSource[];
}): PersistSource[] {
   for (const connection of targets.connections) {
      for (const target of connection.targets) {
         for (const source of target.sources) {
            // Each registration replaces the last, either way.
            const forced = forcedUnkeyable?.(source);
            if (forced !== undefined) {
               unkeyable.set(source, forced);
               buildTargets.delete(source);
            } else {
               buildTargets.set(source, target);
               unkeyable.delete(source);
            }
         }
      }
   }
   for (const { source, problem } of targets.unbuildable) {
      unkeyable.set(source, problem.message);
      buildTargets.delete(source);
   }
   return [
      ...targets.connections.flatMap((c) =>
         c.targets.flatMap((t) => t.sources),
      ),
      ...targets.unbuildable.map((u) => u.source),
   ];
}

/**
 * The build target each planned source maps onto, as {@link plannedSources}
 * paired them. A plan carries its targets explicitly
 * ({@link CompiledBuildPlan.targets}); this is the fallback lookup for a
 * caller holding only the source, which works for every source that came
 * from `plannedSources` (every production path does). Weak, so a model's
 * sources and targets are collected with it.
 */
const buildTargets = new WeakMap<PersistSource, BuildTarget>();

/** Why `getBuildTargets` could not key a source, as it reported it. */
const unkeyable = new WeakMap<PersistSource, string>();

/**
 * Whether `getBuildTargets` could not key `source` (it came from
 * {@link plannedSources} as unbuildable), so addressing it throws.
 */
export function isUnkeyable(source: PersistSource): boolean {
   return unkeyable.has(source);
}

/**
 * Test doubles' chosen addresses, keyed by their TARGET. A fake target names
 * the address its fixture asserts, where a real one is hashed; a source with a
 * fold in its address still folds it over the chosen one (see
 * {@link storedAddressOf}), so a regression there is not hidden. Set only by
 * `test_helpers/materialization_test_fixtures`, never on a real target.
 */
const testAddresses = new WeakMap<BuildTarget, string>();

/**
 * A test seam: a source this names is registered as one Malloy could not key,
 * with the problem it returns, wherever {@link plannedSources} registers it, so a
 * spec can prove that one unkeyable source of a shape nobody has found yet
 * never fails a whole run. Undefined (the default) forces nothing.
 *
 * It forces the run's compile only, not the plan's. So a forced source whose
 * SQL is identical to a sibling's makes the plan and the run address that
 * sibling differently (the {@link foldDistinctTableNames} fold drops), which
 * yields an orphan table and a NOT_BUILT sibling that production cannot produce.
 * Give a forced source SQL of its own.
 */
let forcedUnkeyable:
   | ((source: PersistSource) => string | undefined)
   | undefined;

/** See {@link forcedUnkeyable}. For tests only; pass undefined to clear it. */
export function forceUnkeyableForTests(
   force: ((source: PersistSource) => string | undefined) | undefined,
): void {
   assertTestSeam("forceUnkeyableForTests");
   forcedUnkeyable = force;
}

/** See {@link testAddresses}. For test fixtures only. */
export function setTestAddressForTarget(
   target: BuildTarget,
   address: string,
): void {
   assertTestSeam("setTestAddressForTarget");
   testAddresses.set(target, address);
}

/**
 * The build target `source` maps onto: `target` when the caller holds it (a
 * plan's {@link CompiledBuildPlan.targets}), else the one
 * {@link plannedSources} paired with this source. Throws for a source with
 * none, naming why: one `getBuildTargets` could not key (an unbound parameter,
 * a given with no value), which the deprecated `getSQL()` also threw for and
 * every caller treats as unaddressable; or one that never came through
 * `plannedSources`, which is a bug in the caller.
 */
export function buildTargetOf(
   source: PersistSource,
   target?: BuildTarget,
): BuildTarget {
   const found = target ?? buildTargets.get(source);
   if (found !== undefined) return found;
   const problem = unkeyable.get(source);
   if (problem !== undefined) {
      throw new Error(
         `Persisted source '${source.name}' cannot be keyed: ${problem}`,
      );
   }
   throw new Error(
      `Persisted source '${source.name}' was never planned: it did not come ` +
         "from plannedSources(), so no build target is known for it.",
   );
}

/**
 * The SQL `source`'s table is keyed by: the target's fully inlined `sql`, with
 * no compiler manifest substitution, so it describes what the source computes whatever
 * else has been built.
 */
export function addressSQL(
   source: PersistSource,
   target?: BuildTarget,
): string {
   return targetKeySQL(declaredBuild(buildTargetOf(source, target)));
}

/**
 * The SQL to execute for `source`'s table: the target's `buildSQL`, which reads
 * the dependencies `manifest` holds from their tables and is generated under
 * the same givens and `virtualMap` as {@link addressSQL}.
 */
export function buildSQLOf(
   source: PersistSource,
   manifest: BuildManifest,
   target?: BuildTarget,
): string {
   return targetBuildSQL(
      declaredBuild(buildTargetOf(source, target)),
      manifest,
   );
}

/**
 * `source` presented under another identity: its `name` and `sourceID` are
 * `identity`'s, and everything else (its SQL, annotations, connection and
 * build target) is its own. A generated `#(materialize)` build source
 * (`<src>__mat` in the companion file) is presented as the author's source it
 * builds, so no outward surface (the wire plan, warnings, manifest entries, a
 * name-scoped run) shows the generated name. Its address is computed from its
 * build target's SQL, so it does not move.
 */
export function presentAs(
   source: PersistSource,
   identity: { name: string; sourceID: string },
): PersistSource {
   const presented = Object.create(source, {
      name: { get: () => identity.name },
      sourceID: { get: () => identity.sourceID },
   }) as PersistSource;
   const target = buildTargets.get(source);
   if (target !== undefined) buildTargets.set(presented, target);
   const problem = unkeyable.get(source);
   if (problem !== undefined) unkeyable.set(presented, problem);
   presentedSourceIDs.set(presented, source.sourceID);
   return presented;
}

/** Each presented source's own sourceID ({@link presentAs}). */
const presentedSourceIDs = new WeakMap<PersistSource, string>();

/**
 * The sourceID `source` was compiled under, when {@link presentAs} presents
 * it under another (a `#(materialize)` build source's `<src>__mat@…`, which
 * a downstream compiled over its table names), else undefined.
 */
export function compiledSourceIDOf(source: PersistSource): string | undefined {
   return presentedSourceIDs.get(source);
}

/** `build` with each sourceID `rename` maps replaced, everywhere it appears. */
export function renameBuildSourceIDs(
   build: SourceBuild,
   rename: ReadonlyMap<string, string>,
): SourceBuild {
   const to = (id: string) => rename.get(id) ?? id;
   return {
      connectionName: build.connectionName,
      order: build.order.map(to),
      dependsOn: Object.fromEntries(
         Object.entries(build.dependsOn).map(([id, reads]) => [
            to(id),
            reads.map(to),
         ]),
      ),
   };
}

/** `build` without the sourceIDs `drop` names, wherever they appear. */
export function withoutSourceIDs(
   build: SourceBuild,
   drop: (sourceID: string) => boolean,
): SourceBuild {
   return {
      connectionName: build.connectionName,
      order: build.order.filter((id) => !drop(id)),
      dependsOn: Object.fromEntries(
         Object.entries(build.dependsOn)
            .filter(([id]) => !drop(id))
            .map(([id, reads]) => [id, reads.filter((r) => !drop(r))]),
      ),
   };
}

/** `source`'s build target, when it has one (an unkeyable source has none). */
export function plannedTargetOf(
   source: PersistSource,
): BuildTarget | undefined {
   return buildTargets.get(source);
}

/** Why a table has no text address (plan/text_addresses.ts `Untextable`). */
export interface Untextable {
   untextable: string;
}

/** Each planned table's text address, or why it has none, by sourceID. */
export type TextAddresses = Readonly<Record<string, string | Untextable>>;

/**
 * The address of `source`'s table, planned at `sourceID`: its text address
 * (`publisher-stored/1`), as its plan computed it. Throws, so the source is
 * never built or served, for a source Malloy could not key, one whose
 * connection did not resolve, and one with no text address, naming why
 * (`untextable`): never a guessed address.
 */
function storedAddressOf(
   source: PersistSource,
   sourceID: string,
   plan: {
      connectionDigests: Record<string, string>;
      textAddresses?: TextAddresses;
      /** The plan's {@link TableFolds}; absent, nothing is folded. */
      tableFolds?: TableFolds;
   },
   target?: BuildTarget,
): string {
   const resolved = buildTargetOf(source, target);
   const chosen = testAddresses.get(resolved);
   if (chosen !== undefined) {
      const fold = plan.tableFolds?.[sourceID];
      return fold ? digest(["test-address", chosen, fold]) : chosen;
   }
   // A connection that did not resolve has no identity: its sources have
   // no address, are not built, and are answered live.
   if (plan.connectionDigests[source.connectionName] === undefined) {
      throw new ConnectionUnresolvedError(source);
   }
   const text = plan.textAddresses?.[sourceID];
   if (typeof text === "string") return text;
   throw new UntextableError(
      source,
      text?.untextable ?? "no text address was computed for it",
   );
}

/** `err`'s code, when it names more than its class (`errorCodeOf`). */
function codeOf(err: unknown): { code?: string } {
   const code = errorCodeOf(err);
   return code === "Error" ? {} : { code };
}

/** {@link AddressSharedAcrossConnectionsError}'s code. */
const ADDRESS_SHARED_ACROSS_CONNECTIONS = "address_shared_across_connections";

/** The code of a source withheld for what it reads ({@link planAddresses}). */
const UPSTREAM_ADDRESS_SHARED_ACROSS_CONNECTIONS =
   "upstream_address_shared_across_connections";

/** A planned source's recorded {@link UnaddressableSource}, thrown again. */
class UnaddressableError extends Error {
   readonly code?: string;
   constructor(recorded: { unaddressable: string; code?: string }) {
      super(recorded.unaddressable);
      if (recorded.code !== undefined) this.code = recorded.code;
   }
}

/**
 * A source whose connection has no digest (it did not resolve), so it has no
 * content address: it is not built and is answered live.
 */
export class ConnectionUnresolvedError extends Error {
   readonly code = "connection_unresolved";
   constructor(source: { name: string; connectionName: string }) {
      super(
         `'${source.name}' has no content address: its connection ` +
            `'${source.connectionName}' did not resolve, so it is not built ` +
            `and is answered live (refused, when its freshness.fallback is refuse)`,
      );
   }
}

/** The code of a source with no text address ({@link UntextableError}). */
export const UNTEXTABLE = "untextable";

/**
 * A source with no text address (the text its table is defined by, or what
 * its build reads, could not be read): it is refused, never built or served
 * under a guessed address.
 */
class UntextableError extends Error {
   readonly code = UNTEXTABLE;
   constructor(source: PersistSource, why: string) {
      super(
         `'${source.name}' has no content address: ${why}, so it is not ` +
            `built and is answered live (refused, when its freshness.fallback is refuse)`,
      );
   }
}

/**
 * A source whose content address, or the key the compiler files its table
 * under, a source on another connection shares: one host fingerprint for
 * several connections makes identical SQL on each one address. A table at
 * that address holds one connection's rows, and Malloy substitutes a table
 * by its key alone, never by connection, so neither source is given an
 * address: neither is built or served, and both are answered live.
 */
class AddressSharedAcrossConnectionsError extends Error {
   readonly code = ADDRESS_SHARED_ACROSS_CONNECTIONS;
   constructor(source: { name: string }, connections: readonly string[]) {
      super(
         `'${source.name}' has no content address: a source on another ` +
            `connection (${connections.map((c) => `'${c}'`).join(", ")}) ` +
            `compiles to the same address, so no stored table is told apart ` +
            `by connection; it is not built and is answered live (refused, when its freshness.fallback is refuse)`,
      );
   }
}

/** Each source's `reads`, walked once: a compiled source never changes. */
const readsBySource = new WeakMap<
   PersistSource,
   { reads: ReturnType<typeof sourceReads> }
>();

/** {@link sourceReads} of `source`, memoized. */
export function upstreamTablesOf(
   source: PersistSource,
): ReturnType<typeof sourceReads> {
   let known = readsBySource.get(source);
   if (!known) {
      known = { reads: sourceReads(source) };
      readsBySource.set(source, known);
   }
   return known.reads;
}

/**
 * The tables whose columns the plan of `source` asks for: those its build is
 * known to read, and those its address holds (`reads`). The second are left
 * out for a version published before 0.31.0 (`keepsUntyped`), whose address
 * must not move.
 */
export function askedTablesOf(
   source: PersistSource,
   reads: PlannedReads | undefined,
   keepsUntyped: boolean | undefined,
): UpstreamTable[] {
   const known = upstreamTablesOf(source) ?? [];
   if (keepsUntyped) return known;
   const held = (reads?.reads ?? []).flatMap((read) =>
      read.kind === "table"
         ? [{ connectionName: read.connectionName, table: read.handle }]
         : [],
   );
   const all = [...known, ...held];
   return [...new Map(all.map((t) => [upstreamTableKey(t), t])).values()];
}

/**
 * The tables `source`'s build reads with their readings, as its manifest
 * entry records them; undefined when its address folded none.
 */
export function upstreamSchemasOfSource(
   source: PersistSource,
   readings: UpstreamSchemaReadings | undefined,
): UpstreamTableSchema[] | undefined {
   if (!readings) return undefined;
   return upstreamSchemasOf(upstreamTablesOf(source), readings);
}

/**
 * The key the compiler itself files a source's table under: its target's
 * `buildId`, which the compiler computed and looks tables up by. Never the
 * table's address, which hashes its text, so a manifest handed to the
 * compiler carries each entry under both (see `fileForCompiler`).
 * Sources of one SQL on one connection but two texts (or folded apart by
 * `name=`) share one compiler key: their tables hold the same rows, so a
 * build that reaches both reads one of them, the first reached by
 * sourceID, in both places, and records that one in `builtFrom`.
 *
 * The target's key was computed under the runtime's own digests, for the
 * same connections Publisher resolves (`build_targets_address_equality` pins
 * the two forms equal).
 */
export function compilerBuildId(
   source: PersistSource,
   target?: BuildTarget,
): string {
   const resolved = buildTargetOf(source, target);
   return testAddresses.get(resolved) ?? resolved.buildId;
}

/**
 * What {@link foldDistinctTableNames} folds into each moved source's address,
 * by sourceID: its name's identity, and its stored columns where projections
 * differ. A source not listed keeps its plain address. Carried on the plan
 * (`CompiledBuildPlan.tableFolds`), and folded into each moved source's
 * text address.
 */
export type TableFolds = Readonly<Record<string, string>>;

/**
 * Each planned source's content address, its table fold applied, by
 * sourceID, or why it cannot be addressed (it is refused on its own path).
 * Computed once, over the whole plan, once its folds are decided
 * (`CompiledBuildPlan.addresses`).
 */
export type PlanAddresses = Readonly<
   Record<string, string | UnaddressableSource>
>;

/** Why a planned source has no address ({@link PlanAddresses}). */
export interface UnaddressableSource {
   unaddressable: string;
   /** Why, as a code a log may carry (`errorCodeOf`). */
   code?: string;
   /**
    * The keys it would have had (its address and its compiler key), when it
    * lost them to a source on another connection sharing one
    * ({@link AddressSharedAcrossConnectionsError}). No manifest handed to
    * the compiler holds an entry under one ({@link withheldKeysOf}).
    */
   withheld?: readonly string[];
}

/** {@link PlanAddresses} for `plan`. */
export function planAddresses(plan: {
   tables: Readonly<
      Record<string, { source: PersistSource; target?: BuildTarget }>
   >;
   connectionDigests: Record<string, string>;
   /** Each table's text address, or why it has none ({@link TextAddresses}). */
   textAddresses?: TextAddresses;
   tableFolds?: TableFolds;
   /** The plan's build edges, so a downstream of a withheld source is too. */
   builds?: readonly {
      dependsOn: Readonly<Record<string, readonly string[]>>;
   }[];
}): PlanAddresses {
   const addresses: Record<string, string | UnaddressableSource> = {};
   const keysOf: Record<string, string[]> = {};
   for (const [sourceID, { source, target }] of Object.entries(plan.tables)) {
      try {
         const address = storedAddressOf(source, sourceID, plan, target);
         addresses[sourceID] = address;
         const keys = [address];
         try {
            const key = compilerBuildId(source, target);
            if (key !== address) keys.push(key);
         } catch {
            // No compiler key: Malloy files no table for it.
         }
         keysOf[sourceID] = keys;
      } catch (err) {
         addresses[sourceID] = {
            unaddressable: err instanceof Error ? err.message : String(err),
            ...codeOf(err),
         };
      }
   }
   withholdShared(
      { ...plan, sourceOf: (id) => plan.tables[id].source },
      addresses,
      keysOf,
   );
   return addresses;
}

/** What {@link withholdShared} reads of a plan. */
interface SharedKeysPlan {
   sourceOf(sourceID: string): { name: string; connectionName: string };
   builds?: readonly {
      dependsOn: Readonly<Record<string, readonly string[]>>;
   }[];
}

/**
 * Take the address, in `addresses`, from every source keyed by a key that
 * sources on two connections share, for it names neither one's table, and from
 * every source that reads such a source. `keysOf`: each addressed source's keys.
 */
export function withholdShared(
   plan: SharedKeysPlan,
   addresses: Record<string, string | UnaddressableSource>,
   keysOf: Readonly<Record<string, string[]>>,
): void {
   // Each key with the connections whose sources it keys.
   const keyed = new Map<string, Set<string>>();
   for (const [sourceID, keys] of Object.entries(keysOf)) {
      for (const key of keys) {
         const connections = keyed.get(key) ?? new Set<string>();
         connections.add(plan.sourceOf(sourceID).connectionName);
         keyed.set(key, connections);
      }
   }
   for (const [sourceID, keys] of Object.entries(keysOf)) {
      const shared = keys.filter((k) => keyed.get(k)!.size > 1);
      if (shared.length === 0) continue;
      const source = plan.sourceOf(sourceID);
      const others = new Set<string>();
      for (const k of shared) {
         for (const c of keyed.get(k)!) {
            if (c !== source.connectionName) others.add(c);
         }
      }
      addresses[sourceID] = {
         unaddressable: new AddressSharedAcrossConnectionsError(
            source,
            [...others].sort(),
         ).message,
         code: ADDRESS_SHARED_ACROSS_CONNECTIONS,
         withheld: keys,
      };
   }
   withholdDownstreams(plan, addresses, keysOf);
}

/**
 * Withhold, in `addresses`, every source that reads a withheld source,
 * transitively along the plan's build edges, and every source keyed by a key
 * a withheld source holds. A downstream's own address is its alone, but its
 * build reads an upstream no table of its own backs, and a table at its
 * address may have been built from another connection's rows before this
 * rule: so it is never built or served, and answers live.
 */
function withholdDownstreams(
   plan: SharedKeysPlan,
   addresses: Record<string, string | UnaddressableSource>,
   keysOf: Readonly<Record<string, string[]>>,
): void {
   const upstreamsOf = new Map<string, Set<string>>();
   for (const build of plan.builds ?? []) {
      for (const [id, ups] of Object.entries(build.dependsOn)) {
         const set = upstreamsOf.get(id) ?? new Set<string>();
         for (const u of ups) set.add(u);
         upstreamsOf.set(id, set);
      }
   }
   const isWithheld = (id: string) => {
      const a = addresses[id];
      return typeof a === "object" && a.withheld !== undefined;
   };
   const withheldKeys = new Set<string>();
   for (const id of Object.keys(addresses)) {
      if (isWithheld(id)) for (const k of keysOf[id] ?? []) withheldKeys.add(k);
   }
   let changed = withheldKeys.size > 0;
   while (changed) {
      changed = false;
      for (const [sourceID, keys] of Object.entries(keysOf)) {
         if (isWithheld(sourceID)) continue;
         const readsWithheld = [...(upstreamsOf.get(sourceID) ?? [])].some(
            isWithheld,
         );
         if (!readsWithheld && !keys.some((k) => withheldKeys.has(k))) {
            continue;
         }
         const source = plan.sourceOf(sourceID);
         addresses[sourceID] = {
            unaddressable:
               `'${source.name}' has no content address: it reads, or ` +
               `shares a table with, a source whose address a source on ` +
               `another connection shares; it is not built and is answered live`,
            code: UPSTREAM_ADDRESS_SHARED_ACROSS_CONNECTIONS,
            withheld: keys,
         };
         for (const k of keys) withheldKeys.add(k);
         changed = true;
      }
   }
}

const withheldByPlan = new WeakMap<object, ReadonlySet<string>>();

/**
 * Every key a plan withheld from a source because a source on another
 * connection shares it ({@link UnaddressableSource.withheld}): no manifest
 * handed to the compiler, a build's or a serve's, may hold an entry under
 * one, since Malloy would substitute it for every source it keys.
 */
export function withheldKeysOf(
   addresses: PlanAddresses | undefined,
): ReadonlySet<string> {
   if (!addresses) return new Set();
   let known = withheldByPlan.get(addresses);
   if (!known) {
      const keys = new Set<string>();
      for (const address of Object.values(addresses)) {
         if (typeof address !== "string") {
            for (const k of address.withheld ?? []) keys.add(k);
         }
      }
      known = keys;
      withheldByPlan.set(addresses, known);
   }
   return known;
}

/** `entries` less every key in `withheld`; unchanged when it holds none. */
export function withoutWithheldKeys<T>(
   entries: Readonly<Record<string, T>>,
   withheld: ReadonlySet<string>,
): Readonly<Record<string, T>> {
   if (withheld.size === 0) return entries;
   if (!Object.keys(entries).some((k) => withheld.has(k))) return entries;
   return Object.fromEntries(
      Object.entries(entries).filter(([k]) => !withheld.has(k)),
   );
}

/**
 * The content address of `source`, planned at `sourceID`, as its plan
 * recorded it ({@link PlanAddresses}): the address a build, a key check or
 * a manifest lookup keys the table by. A text address names the table its
 * text defines, whatever compile `source` and `target` came from, so it is
 * read by sourceID. A plan that recorded none (one a spec assembles) is
 * addressed here from its text addresses; a source with no address throws
 * why, so it is never keyed under a guessed one.
 */
export function plannedAddressOf(
   plan: {
      connectionDigests: Record<string, string>;
      tableFolds?: TableFolds;
      textAddresses?: TextAddresses;
      addresses?: PlanAddresses;
   },
   sourceID: string,
   source: PersistSource,
   target?: BuildTarget,
): string {
   const planned = plan.addresses?.[sourceID];
   if (typeof planned === "string") return planned;
   if (planned) throw new UnaddressableError(planned);
   const address = storedAddressOf(source, sourceID, plan, target);
   if (withheldKeysOf(plan.addresses).has(address)) {
      throw new AddressSharedAcrossConnectionsError(source, []);
   }
   return address;
}

/**
 * The content address of the plan's source `sourceID`, read from its
 * {@link PlanAddresses}. A source that cannot be addressed throws why.
 */
export function planAddressOf(
   plan: { addresses: PlanAddresses },
   sourceID: string,
): string {
   const address = plan.addresses[sourceID];
   if (typeof address === "string") return address;
   if (address) throw new UnaddressableError(address);
   throw new Error(`'${sourceID}' has no planned address`);
}

/**
 * Give each author `name=` its own table: two sources that compile to one
 * build (one address, say gated differently at read) but name different
 * tables are each addressed with their name folded in, so every plan, build,
 * manifest and bind path keys two tables. A source with no `name=` of its
 * own (a defaulted readable name, a rollup) names no table: it never moves,
 * keeping the plain address and its own readable table, and beside a source
 * that does name one it is still told apart, so the named source moves to an
 * address of its own (a defaulted name is Publisher's table, a `name=` the
 * author's; see hasAuthorTableName). Only an address whose sources all name
 * one table, or all name none, keeps every source on the plain address: the
 * same source reached from two models, or identical SQL with no `name=`.
 *
 * So only an address that held sources naming different tables moves, and
 * the result does not depend on build order. A source moves when a
 * same-build source naming another table is added or removed, so its table
 * is rebuilt once then.
 *
 * Names are compared as persistTableTarget compares them: case folded where
 * the destination folds it, and two names that may be one table
 * ({@link tableNamesMeet}: `main.t` and `t`) are one, so they are never
 * split onto two addresses writing it; `s1.t` and `s2.t` are two.
 *
 * Decided over the package's whole plan, before any source is refused, and
 * carried on the plan, so a plan less its refused sources keeps the
 * addresses. Grouped by each table's text address before any fold
 * (`unfolded`, {@link TextAddresses}); a table with none is refused on its
 * own path and named in no group.
 */
export function foldDistinctTableNames(plan: {
   tables: Readonly<
      Record<
         string,
         {
            source: PersistSource;
            target?: BuildTarget;
            rollup?: { namespace?: string; prefix?: string };
            materialize?: { nameDefaulted?: true };
         }
      >
   >;
   connectionDigests: Record<string, string>;
   /** Each table's text address before any fold is applied. */
   unfolded?: TextAddresses;
}): TableFolds {
   const groups = new Map<
      string,
      {
         sourceID: string;
         name: string;
         defaulted: boolean;
      }[]
   >();
   for (const [sourceID, table] of Object.entries(plan.tables)) {
      const { source } = table;
      let address: string;
      try {
         address = storedAddressOf(
            source,
            sourceID,
            {
               connectionDigests: plan.connectionDigests,
               textAddresses: plan.unfolded,
            },
            table.target,
         );
      } catch {
         continue; // Unaddressable: refused on its own path.
      }
      // A rollup's table is told apart by its container (its `name=`'s, or
      // its base's) and its `name=` leaf, the prefix of its readable name:
      // one grain placed in two containers, or named by two leaves, is two
      // tables, never one written twice. Joined without dots, so the
      // author-name rule of containers that meet never merges two of them.
      const placed = table.rollup;
      const declared = placed
         ? placed.namespace !== undefined || placed.prefix !== undefined
            ? `rollup:${[placed.namespace ?? "", placed.prefix ?? ""].join("\u0000").replace(/\./g, "\u0001")}`
            : undefined
         : deriveAnnotationFields(source).name?.trim();
      const materialize = table.materialize;
      const defaulted = materialize ? !!materialize.nameDefaulted : !declared;
      const group = groups.get(address) ?? [];
      group.push({
         sourceID,
         // As persistTableTarget compares names: case folded where the
         // destination folds it, so `T` and `t` are one table there.
         name: tableNamesFoldCase(source.dialectName)
            ? (declared ?? "").toLowerCase()
            : (declared ?? ""),
         defaulted,
      });
      groups.set(address, group);
   }
   const folds: Record<string, string> = {};
   for (const group of groups.values()) {
      const tables = tableClusters(
         group.filter((m) => !m.defaulted).map((m) => m.name),
      );
      const nameOf = (m: (typeof group)[number]) =>
         m.defaulted ? "" : tables.get(m.name)!;
      if (new Set(group.map(nameOf)).size < 2) continue;
      for (const member of group) {
         const key = nameOf(member);
         if (key) folds[member.sourceID] = key;
      }
   }
   return folds;
}

/**
 * Each written name's table, as the smallest name of the names that are one
 * table with it: names merge only where every pair of them meets
 * ({@link tableNamesMeet}). `main.t` and `t` are one table, and `s1.t` and
 * `s2.t` two. A name that meets two names which do not meet each other (a
 * bare `t` beside `s1.t` and `s2.t`) merges with none: it is left on an
 * address of its own, for the collision check to refuse, so it never stands
 * for either of them and leaves the other unwritten.
 */
function tableClusters(names: string[]): Map<string, string> {
   const distinct = [...new Set(names)].sort();
   // A name whose every meeting name meets every other: only it may merge.
   const settled = new Set(
      distinct.filter((n) => {
         const near = distinct.filter((m) => m !== n && tableNamesMeet(n, m));
         return near.every((a, i) =>
            near.slice(i + 1).every((b) => tableNamesMeet(a, b)),
         );
      }),
   );
   const root = new Map(distinct.map((n) => [n, n]));
   const find = (n: string): string => {
      const r = root.get(n)!;
      return r === n ? n : find(r);
   };
   for (let i = 0; i < distinct.length; i++) {
      for (let j = i + 1; j < distinct.length; j++) {
         const [x, y] = [distinct[i], distinct[j]];
         // Both settled: every component is then a set of names that all
         // meet one another.
         if (!settled.has(x) || !settled.has(y) || !tableNamesMeet(x, y)) {
            continue;
         }
         const [a, b] = [find(x), find(y)];
         if (a !== b) root.set(a < b ? b : a, a < b ? a : b);
      }
   }
   return new Map(distinct.map((n) => [n, find(n)]));
}

/**
 * Digest each connection the builds run on. A connection that does not
 * resolve is reported through `onSkipped` and left out, so its sources'
 * entity ids are computed without a digest.
 */
export async function resolveConnectionDigests(
   connections: Map<string, { getDigest(): string | Promise<string> }>,
   builds: { connectionName: string }[],
   onSkipped: (connectionName: string) => void,
): Promise<Record<string, string>> {
   const connectionDigests: Record<string, string> = {};
   for (const build of builds) {
      const conn = connections.get(build.connectionName);
      if (!conn) {
         onSkipped(build.connectionName);
         continue;
      }
      if (!connectionDigests[build.connectionName]) {
         // Fingerprint-aware (applyConnectionFingerprint), so credential
         // rotation does not re-address sources.
         connectionDigests[build.connectionName] = await conn.getDigest();
      }
   }
   return connectionDigests;
}
