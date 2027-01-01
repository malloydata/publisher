// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The checker of the whole server, over its environments' connections and the
 * contracts of the versions it holds: what a query, a build and a request ask
 * for how their inputs stand.
 */

import type { Connection } from "@malloydata/malloy";
import { logger } from "../../logger";
import { redactSecrets } from "../../redaction";
import { errMessage } from "../../utils";
import { connectionIdentity } from "../address/connection_identity";
import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import {
   dialectOfConnectionType,
   extractScopeOf,
   managedSchemasOf,
   publisherSchemasOf,
} from "../connections/connection_type";
import type { AuthorSqlFact } from "../model/author_sql_facts";
import { inputKey } from "../model/ir/column_reads";
import {
   type CheckerParts,
   InputChecker,
   type InputState,
   type VersionInput,
} from "./checker";
import { checksForBuild, readsOfBuild } from "./build_checks";
import { type CheckClock, systemClock } from "./connection_checks";
import {
   type CheckedConnections,
   ConnectionFit,
   type HeldNames,
   type Written,
} from "./connection_fit";
import type { FindingDraft } from "./binding_check";
import type { InputContract, VersionContract } from "./contract";
import type { ConnectionScopes } from "./forbidden_schemas";
import { HeldInputs, keyOf, type VersionKey } from "./held_inputs";
import {
   findingsOf,
   type InputStanding,
   saysNothing,
   standingOf,
} from "./input_state";
import { InputObservations } from "./observations";
import { isFileToCheck, OwnFiles } from "./own_files";
import { askPermit, type PermitAnswer, type PermitRequest } from "./permit";
import {
   type HeldContract,
   type LiveReads,
   liveReads,
   type QueryWithGivens,
   ReachedSqlLists,
   versionInput,
} from "./query_reads";
import type { InputName } from "./read_inputs";
import type { InputVerdict } from "./verdict";
import type { AskedNames, AskedTable, CompiledFor } from "./asked_names";
import { shortNamesOf } from "./contract_at_settings";
import type { Finding } from "./judge";

/** A finding, and since when; undefined where the settings alone show it. */
interface FoundAt {
   finding: FindingDraft;
   at: Date | undefined;
}

interface LiveChecksParts
   extends Pick<CheckerParts, "observations" | "describe"> {
   /** Undefined once the environment is removed. */
   connections(environmentId: string): CheckedConnections | undefined;
   /** `inputs.checkIntervalSeconds`, in milliseconds. */
   intervalMs(): number;
   clock?: CheckClock;
   checkedByAge?: readonly string[];
}

/**
 * The connection types whose checks were measured and cost little enough to
 * start by age. On any other, a check starts after a load or an edit, for a
 * build and on request.
 */
const CHECKED_BY_AGE: readonly string[] = ["duckdb", "postgres"];

/** The connection types where reading a schema keeps compute running. */
const NEEDS_COMPUTE: ReadonlySet<string> = new Set([
   "databricks",
   "motherduck",
]);

/** A `virtual()` handle is the table of its name. */
const BY_NAME = { tableOf: (_: string, handle: string) => handle };

/** What a query and a build both say of themselves. */
export interface ToPermit extends Pick<PermitRequest, "asRead"> {
   version: VersionKey;
   /**
    * What the copy that asks was compiled for. It may be an older one than what is held
    * of the version, and reads its own tables. Absent: as what is held.
    */
   compiledFor?: CompiledFor;
   /** When the version was loaded. */
   loadedAt: Date;
   /** The author SQL of the model file. */
   facts: readonly AuthorSqlFact[];
   /** The package's own view of a connection, which its extracts may narrow. */
   connectionOf(connectionName: string): Promise<Connection>;
   /** Whether a relation is a table that Publisher built, which is no input. */
   isStored(connectionName: string, handle: string): boolean;
   /** Whether a broken input is reported only, but for one that `refusesAlways`. */
   reportsBreaks?: boolean;
}

/** A query that asks for its permit. */
interface QueryToPermit extends ToPermit {
   compiled: QueryWithGivens;
   /** Whether it will run; a compile that only shows its SQL does not. */
   runs: boolean;
   /** Whether its model file itself has a source of that name. Absent: not known. */
   declares?(name: string): boolean;
}

/** A step of a build that asks for its permit ({@link readsOfBuild}). */
interface BuildToPermit extends ToPermit {
   /** Where an extract writes: a connection that the step reads nothing of, maybe. */
   writesTo?: Written;
   forms: Parameters<typeof readsOfBuild>[0];
}

export class LiveChecks {
   private readonly held = new HeldInputs();
   private readonly checker: InputChecker;
   /** By environment and version, from the first read of such a file on. */
   private readonly ownFiles = new Map<string, OwnFiles>();
   /** By version, the inputs that were found broken since it is held, by `inputKey`. */
   private readonly wereBroken = new Map<string, Set<string>>();
   /** By version, what it was compiled for, and how its names stand since the last edit. */
   private readonly compiledFor = new Map<string, HeldNames>();
   /** The same by what was handed in, for the copies that still answer from an older one. */
   private readonly ofCopies = new WeakMap<CompiledFor, HeldNames>();
   private readonly clock: CheckClock;
   private readonly sqlLists = new ReachedSqlLists();
   private readonly fit: ConnectionFit;

   constructor(private readonly parts: LiveChecksParts) {
      const { observations, describe, intervalMs, clock = systemClock } = parts;
      this.clock = clock;
      this.fit = new ConnectionFit((id) => parts.connections(id), clock);
      this.checker = new InputChecker({
         observations,
         intervalMs,
         clock,
         facts: (environmentId, name) => this.factsOf(environmentId, name),
         open: (environmentId, name) => this.open(environmentId, name),
         describe,
         broken: (environmentId, name) => this.broken(environmentId, name),
         columns: (environmentId, input) =>
            this.held.columns(environmentId, input),
      });
   }

   /** The checks that go on from what `store` keeps of earlier ones. */
   static async open(
      store: Parameters<typeof InputObservations.open>[0],
      parts: Omit<LiveChecksParts, "observations">,
   ): Promise<LiveChecks> {
      const observations = await InputObservations.open(store);
      return new LiveChecks({ ...parts, observations });
   }

   /**
    * Holds the whole `contract` of a version, in place of an earlier one.
    * Starts no check. An input of `refusedBefore`, the verdicts that an earlier
    * release left, by `inputKey`, stays refused until a check has read it.
    * `compiledFor`: what its names led to, from the version's file. `stored`: its
    * contract in the store, where `contract` is another (`contract_at_settings.ts`).
    * `notCompiledAt`: the edit ({@link editsOf}) that it cannot be compiled for.
    */
   hold(
      version: VersionKey,
      contract: VersionContract,
      {
         refusedBefore,
         compiledFor,
         stored = contract,
         notCompiledAt,
      }: {
         refusedBefore?: ReadonlyMap<string, InputVerdict>;
         compiledFor?: CompiledFor;
         stored?: VersionContract;
         notCompiledAt?: number;
      } = {},
   ): void {
      this.forget(version);
      if (compiledFor) {
         const { readAt, dialects } = compiledFor;
         const names: HeldNames = {
            compiled: { readAt, dialects },
            shortNames: shortNamesOf(stored),
            notCompiledAt,
         };
         this.compiledFor.set(versionKeyOf(version), names);
         this.ofCopies.set(compiledFor, names);
      }
      const keysOf = ({ inputs }: VersionContract) =>
         inputs.map((input) => inputKey(input.connectionName, input.handle));
      const published = new Set(keysOf(stored));
      this.held.hold(
         version,
         contract,
         refusedBefore,
         // A table that the version was not published over may be quite another.
         keysOf(contract).filter((key) => !published.has(key)),
      );
   }

   release(version: VersionKey): void {
      this.forget(version);
      this.held.release(version);
   }

   private forget(version: VersionKey): void {
      const key = versionKeyOf(version);
      this.ownFiles.delete(key);
      this.wereBroken.delete(key);
      this.compiledFor.delete(key);
   }

   /** What `copy`, or what is held of the version, was compiled for. */
   private namesFor(
      version: VersionKey,
      copy: CompiledFor | undefined,
   ): HeldNames | undefined {
      const now = this.compiledFor.get(versionKeyOf(version));
      if (!copy || !now) return now;
      let names = this.ofCopies.get(copy);
      if (!names) {
         const { readAt, dialects } = copy;
         const { shortNames } = now;
         names = { compiled: { readAt, dialects }, shortNames };
         this.ofCopies.set(copy, names);
      }
      return names;
   }

   /**
    * Whether `copy`, or what is held of the version, is to be compiled again, since a
    * name in it is read at another table now.
    */
   isOutdated(version: VersionKey, copy?: CompiledFor): boolean {
      const names = this.fit.namesOf(
         version.environmentId,
         this.namesFor(version, copy),
      );
      return (names?.outdated.size ?? 0) > 0;
   }

   /** How a table stands that the version's extracts ask for ({@link AskedNames.asked}). */
   askedFor(
      version: VersionKey,
      compiledFor: CompiledFor | undefined,
      table?: AskedTable,
   ): ReturnType<AskedNames["asked"]> {
      return this.fit
         .namesOf(version.environmentId, this.namesFor(version, compiledFor))
         ?.asked(table);
   }

   /** See {@link ConnectionFit.namesToTell}. */
   namesToTell(version: VersionKey): ReturnType<ConnectionFit["namesToTell"]> {
      return this.fit.namesToTell(
         version.environmentId,
         this.namesFor(version, undefined),
      );
   }

   /** Which edit of the environment's connections is the last. */
   editsOf(environmentId: string): number | undefined {
      return this.parts.connections(environmentId)?.edits();
   }

   /** It could not be compiled again: until the next edit, what reads those tables is refused. */
   noteNotCompiled(version: VersionKey): void {
      const held = this.namesFor(version, undefined);
      if (!held) return;
      held.notCompiledAt = held.at;
      held.names = undefined;
   }

   /** What of `reads` the connections no longer fit ({@link ConnectionFit.misfit}), as an input of the version. */
   private misfit(
      { environmentId }: VersionKey,
      compiledFor: HeldNames | undefined,
      contract: HeldContract,
      { reached, inputs }: Pick<LiveReads, "reached" | "inputs">,
      isStored: ToPermit["isStored"],
      writesTo?: BuildToPermit["writesTo"],
   ): { input: VersionInput; finding: Finding } | "waiting" | undefined {
      const found = this.fit.misfit(environmentId, compiledFor, {
         reached,
         tables: inputs.flatMap(({ contract: { kind, ...table } }) =>
            kind === "table" ? [table] : [],
         ),
         isStored,
         writesTo,
      });
      if (typeof found !== "object") return found;
      const { connectionName, handle, finding } = found;
      const input =
         inputs.find(
            ({ contract: { connectionName: on, handle: held } }) =>
               on === connectionName && held === handle,
         ) ??
         // One that the contract does not hold any more was compiled all the same.
         versionInput(
            contract,
            {
               connectionName,
               handle,
               kind: "table",
               origin: "inferred",
               columns: [],
            },
            BY_NAME,
         );
      return { input, finding };
   }

   private noteBroken(version: VersionKey, input: InputContract): void {
      const key = versionKeyOf(version);
      const broken = this.wereBroken.get(key) ?? new Set();
      broken.add(inputKey(input.connectionName, input.handle));
      this.wereBroken.set(key, broken);
   }

   /**
    * The permit for a query, or why there is none. A version whose contract is
    * not held yet waits, since nothing can judge what it reads.
    */
   permit(query: QueryToPermit): Promise<PermitAnswer> {
      const { compiled, runs, declares = () => false } = query;
      return this.ask(this.checker, query, runs, (contract, settings) => ({
         reads: liveReads(compiled, contract, settings),
         sql: this.sqlLists.of(compiled, declares),
      }));
   }

   /** The database rejected `query`: its inputs are checked beside it ({@link InputChecker.noteRejected}). */
   noteRejected({
      version,
      isStored,
      compiled,
   }: Pick<QueryToPermit, "version" | "isStored" | "compiled">): void {
      const contract = this.held.of(version);
      if (!contract) return;
      const { inputs } = liveReads(compiled, contract, {
         tableOf: (_, handle) => handle,
         isStored,
      });
      this.checker.noteRejected(
         version.environmentId,
         inputs.filter(
            ({ contract: input }) =>
               !isStored(input.connectionName, input.handle),
         ),
      );
   }

   /** {@link permit}, for a step of a build that begins now: whatever its inputs' age, they are checked again. */
   permitToBuild(step: BuildToPermit): Promise<PermitAnswer> {
      const checks = checksForBuild(this.checker, this.clock.now());
      return this.ask(checks, step, true, (contract, settings) =>
         readsOfBuild(step.forms, contract, settings),
      );
   }

   /**
    * Checks every input of a held version now; undefined when it is not held.
    * An own file is read as for a query: once, unless that failed.
    */
   async check(
      version: VersionKey,
      connectionOf: ToPermit["connectionOf"],
   ): Promise<InputStanding[] | undefined> {
      const inputs = this.inputsOf(version);
      if (!inputs) return undefined;
      const { environmentId } = version;
      const notBefore = this.clock.now();
      // What is broken now is healed where the check finds it well.
      this.states(version);
      await Promise.all([
         this.checker.check(environmentId, inputs, notBefore),
         this.ownFilesOf(version).beforeQuery(
            environmentId,
            inputs.filter(isFileToCheck),
            connectionOf,
         ),
      ]);
      return this.standing(version);
   }

   /** How each input of a held version stands by the last check; starts none. */
   standing(version: VersionKey): InputStanding[] | undefined {
      const states = this.states(version);
      const wereBroken = this.wereBroken.get(versionKeyOf(version));
      return states?.map(([input, state]) => ({
         ...standingOf(input, state),
         ...(state.verdict.state === "bound" &&
            wereBroken?.has(inputKey(input.connectionName, input.handle)) && {
               healed: true as const,
            }),
      }));
   }

   /** What an operator is told of the inputs of a held version, by the last check; starts none. */
   findings(
      version: VersionKey,
      /** The sources that read an input. */
      readersOf: (input: InputContract) => readonly string[],
      /** Those of them that read it with no declared type. */
      plainReadersOf = readersOf,
   ): FoundAt[] {
      // Most inputs say nothing, and `/status` asks at every poll: their readers are not looked up.
      const telling = (this.states(version) ?? []).filter(
         ([, state]) => !saysNothing(state),
      );
      return telling.flatMap(([input, state, by]) =>
         findingsOf(
            input,
            readersOf(input),
            state,
            by,
            plainReadersOf(input),
         ).map((finding) => ({
            finding,
            at: state.changedAt ?? state.checkedAt ?? state.lastAttempt,
         })),
      );
   }

   private states(
      version: VersionKey,
   ):
      | (readonly [InputContract, InputState, VersionInput["capturedBy"]])[]
      | undefined {
      const inputs = this.inputsOf(version);
      if (!inputs) return undefined;
      const { environmentId } = version;
      const states = merged(
         inputs,
         this.checker.states(environmentId, inputs),
         this.ownFilesOf(version).states(
            environmentId,
            inputs.filter(isFileToCheck),
         ),
      );
      const names = this.fit.namesOf(
         environmentId,
         this.compiledFor.get(versionKeyOf(version)),
      );
      return inputs.map(({ contract, capturedBy }, i) => {
         const changed = names?.otherDialect.get(contract.connectionName);
         const finding = changed
            ? { kind: "dialect_changed" as const, ...changed }
            : names?.refused.get(
                 inputKey(contract.connectionName, contract.handle),
              );
         // In place of what a check found: that is of the table it led to.
         const state: InputState = finding
            ? { verdict: { state: "broken", finding } }
            : states[i];
         if (state.verdict.state === "broken") {
            this.noteBroken(version, contract);
         }
         return [contract, state, capturedBy] as const;
      });
   }

   /**
    * Records what a capture read as the checks that they are
    * ({@link InputChecker.recordReadings}). Call it before anything asks how
    * the version's inputs stand, so that a new version waits for no check.
    */
   recordReadings(
      ...args: Parameters<InputChecker["recordReadings"]>
   ): Promise<void> {
      return this.checker.recordReadings(...args);
   }

   private inputsOf(version: VersionKey): VersionInput[] | undefined {
      return this.held.inputsOf(version);
   }

   private async ask(
      checker: Pick<InputChecker, "beforeQuery">,
      {
         version,
         loadedAt,
         facts,
         isStored,
         connectionOf,
         reportsBreaks,
         asRead,
         writesTo,
         compiledFor: copy,
      }: ToPermit & Pick<BuildToPermit, "writesTo">,
      runs: boolean,
      readsBy: (
         contract: Parameters<typeof liveReads>[1],
         settings: Parameters<typeof liveReads>[2],
      ) => ReturnType<typeof readsOfBuild>,
   ): Promise<PermitAnswer> {
      const contract = this.held.of(version);
      if (!contract) return { waiting: true };
      // Kept over each wait: a copy that is released meanwhile is judged all the same.
      const compiledFor = this.namesFor(version, copy);
      const { reads, sql } = readsBy(contract, {
         // A `virtual()` handle is the table of its name.
         tableOf: (_, handle) => handle,
         isStored,
      });
      // One the contract holds too: an extract's copy, which a source names.
      const inputs = reads.inputs.filter(
         ({ contract: input }) => !isStored(input.connectionName, input.handle),
      );
      const named = new Set(
         [...sql, ...facts].map(({ connection }) => connection),
      );
      const withOwnFiles: Parameters<typeof askPermit>[0] = {
         states: (...asked) => this.checker.states(...asked),
         // Side by side: a query waits once for both.
         beforeQuery: async (environmentId, inputs, ...rest) => {
            const files = inputs.filter(isFileToCheck);
            if (files.length === 0) {
               return checker.beforeQuery(environmentId, inputs, ...rest);
            }
            return merged(
               inputs,
               ...(await Promise.all([
                  checker.beforeQuery(environmentId, inputs, ...rest),
                  this.ownFilesOf(version).beforeQuery(
                     environmentId,
                     files,
                     connectionOf,
                  ),
               ])),
            );
         },
      };
      const answer = await askPermit(withOwnFiles, {
         environmentId: version.environmentId,
         loadedAt,
         reads: { ...reads, inputs },
         sql,
         facts,
         scopes: () =>
            connectionScopes(named, connectionOf, (name) =>
               this.isConfigured(version.environmentId, name),
            ),
         learnDialects: () =>
            this.fit.learnDialects(version.environmentId, compiledFor, {
               reached: reads.reached,
               writesTo,
            }),
         misfit: () => {
            const found = this.misfit(
               version,
               compiledFor,
               contract,
               reads,
               isStored,
               writesTo,
            );
            return typeof found === "object"
               ? { kind: "input", ...found }
               : found;
         },
         runs,
         reportsBreaks,
         asRead,
      });
      if ("refused" in answer && answer.refused.kind === "input") {
         this.noteBroken(version, answer.refused.input.contract);
      }
      return answer;
   }

   private ownFilesOf(version: VersionKey): OwnFiles {
      const key = versionKeyOf(version);
      let files = this.ownFiles.get(key);
      if (!files) {
         const { describe } = this.parts;
         files = new OwnFiles({ describe, clock: this.clock }, version);
         this.ownFiles.set(key, files);
      }
      return files;
   }

   private isConfigured(environmentId: string, name: string): boolean {
      return (
         name === PACKAGE_SANDBOX_CONNECTION ||
         this.parts.connections(environmentId)?.settings(name) !== undefined
      );
   }

   private factsOf(
      environmentId: string,
      connectionName: string,
   ): ReturnType<CheckerParts["facts"]> {
      const connections = this.parts.connections(environmentId);
      const settings = connections?.settings(connectionName);
      if (!connections || !settings) return undefined;
      const { config, destinations, editedAt } = settings;
      const type = String(config.type);
      const identity = connectionIdentity(config, destinations);
      const dialect =
         dialectOfConnectionType(type) ??
         connections.openedDialect(connectionName);
      return {
         identity,
         dialect,
         editedAt,
         measured: (this.parts.checkedByAge ?? CHECKED_BY_AGE).includes(type),
         needsCompute: NEEDS_COMPUTE.has(type),
      };
   }

   private async open(
      environmentId: string,
      connectionName: string,
   ): Promise<Connection> {
      const connections = this.parts.connections(environmentId);
      if (!connections) throw new Error("The environment was removed.");
      return connections.open(connectionName);
   }

   private broken(environmentId: string, connectionName: string): InputName[] {
      const inputs = this.held.on(environmentId, connectionName);
      const states = this.checker.states(environmentId, inputs);
      return inputs.flatMap(({ name }, index) =>
         states[index].verdict.state === "broken" ? [name] : [],
      );
   }
}

const versionKeyOf = (version: VersionKey): string =>
   JSON.stringify([version.environmentId, keyOf(version)]);

/** `states` of `inputs`, with `ofFiles` for those that are {@link isFileToCheck}, in their order. */
function merged(
   inputs: readonly VersionInput[],
   states: readonly InputState[],
   ofFiles: readonly InputState[],
): InputState[] {
   const files = ofFiles.values();
   return inputs.map((input, i) =>
      isFileToCheck(input) ? (files.next().value ?? states[i]) : states[i],
   );
}

/**
 * What each connection of `names` may read. One that does not open is `away`, or left
 * out, and so refused, when the environment has none of that name.
 */
async function connectionScopes(
   names: ReadonlySet<string>,
   connectionOf: ToPermit["connectionOf"],
   isConfigured: (name: string) => boolean,
): Promise<ConnectionScopes> {
   const scopes = await Promise.all(
      [...names].map(async (name) => {
         try {
            return [[name, scopeOf(await connectionOf(name))] as const];
         } catch (error) {
            if (!isConfigured(name)) return [];
            logger.warn(
               "A connection that a query reads did not open; the query is answered once it does",
               {
                  connection: name,
                  error: redactSecrets(errMessage(error), "operator"),
               },
            );
            return [[name, "away"] as const];
         }
      }),
   );
   return new Map(scopes.flat());
}

function scopeOf(
   connection: Connection,
): ConnectionScopes extends ReadonlyMap<string, infer Scope> ? Scope : never {
   const schemas = managedSchemasOf(connection);
   if (!schemas) return "not_held";
   const bound = extractScopeOf(connection);
   return {
      schemas,
      publisherSchemas: publisherSchemasOf(connection),
      ...(bound
         ? {
              extracts: {
                 catalog: bound.catalog,
                 schema: bound.extractSchema,
                 targets: bound.targets ?? new Set(),
              },
           }
         : {}),
   };
}
