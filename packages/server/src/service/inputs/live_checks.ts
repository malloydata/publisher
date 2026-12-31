// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The checker of the whole server, over its environments' connections and the
 * contracts of the versions it holds: what a query, a build and a request ask
 * for how their inputs stand.
 */

import type { Connection } from "@malloydata/malloy";
import type { components } from "../../api";
import { logger } from "../../logger";
import { redactSecrets } from "../../redaction";
import { errMessage } from "../../utils";
import { connectionIdentity } from "../address/connection_identity";
import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import {
   bigQueryDefaultProject,
   dialectOfConnectionType,
   extractScopeOf,
   managedSchemasOf,
   publisherSchemasOf,
} from "../connections/connection_type";
import type { AuthorSqlFact } from "../model/author_sql_facts";
import { inputKey, inputOfKey } from "../model/ir/column_reads";
import {
   type CheckerParts,
   InputChecker,
   type InputState,
   type VersionInput,
} from "./checker";
import { checksForBuild, readsOfBuild } from "./build_checks";
import {
   type CheckClock,
   endedInTime,
   outsideCallers,
   WAIT_MS,
} from "./connection_checks";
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
import { AskedNames, type CompiledFor } from "./asked_names";
import type { Finding } from "./judge";
import type { DestinationMove } from "../materialization/domain/destination_table_path";

type ApiConnection = components["schemas"]["Connection"];

/** A finding, and since when; undefined where the settings alone show it. */
interface FoundAt {
   finding: FindingDraft;
   at: Date | undefined;
}

/** What an environment says of one of its connections now. */
export interface ConnectionSettings {
   config: ApiConnection;
   /** The storage destinations it reads through. */
   destinations?: readonly ApiConnection[];
   /** When its settings were last edited, or read at the start. */
   editedAt: Date;
   /** How it moves the tables of a package that is bound for extracts there, if it can. */
   movesTo?(): DestinationMove | undefined;
}

/** An environment's connections, as a check reads them. */
export interface CheckedConnections {
   /** Another number after each edit of a connection or a storage destination, and in each environment. */
   edits(): number;
   /** Undefined once the connection is removed. */
   settings(connectionName: string): ConnectionSettings | undefined;
   /**
    * The dialect that the connection had when it was opened, by the settings of now:
    * another Publisher's connection has its remote's. Undefined until it is opened, and
    * again after an edit.
    */
   openedDialect(connectionName: string): string | undefined;
   open(connectionName: string): Promise<Connection>;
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

/** How long after a connection was opened in vain it is opened again, as a check is. */
const OPEN_AGAIN_MS = 60_000;

/** What a version was compiled for, and how that stood at the edit `at`. */
interface HeldNames {
   compiled: CompiledFor;
   at?: number;
   names?: AskedNames;
}

/** An opening of a connection whose dialect only that tells. */
interface Opening {
   /** `CheckedConnections.edits`, as it began. */
   at: number;
   startedAt: number;
   /** It never rejects. */
   ended: Promise<void>;
   failed: boolean;
}

/** A `virtual()` handle is the table of its name. */
const BY_NAME = { tableOf: (_: string, handle: string) => handle };

const systemClock: CheckClock = {
   now: () => new Date(),
   after: (ms, then) => {
      const timer = setTimeout(then, ms);
      return () => clearTimeout(timer);
   },
};

/** What a query and a build both say of themselves. */
export interface ToPermit extends Pick<PermitRequest, "asRead"> {
   version: VersionKey;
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
   writesTo?: { connectionName: string; table: string };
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
   private readonly clock: CheckClock;
   private readonly sqlLists = new ReachedSqlLists();
   /** By environment and connection, those that are open for {@link learnDialects}, or failed. */
   private readonly openings = new Map<string, Opening>();

   constructor(private readonly parts: LiveChecksParts) {
      const { observations, describe, intervalMs, clock = systemClock } = parts;
      this.clock = clock;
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
    * `compiledFor`: what its names led to, from the version's file.
    */
   hold(
      version: VersionKey,
      contract: VersionContract,
      {
         refusedBefore,
         compiledFor,
      }: {
         refusedBefore?: ReadonlyMap<string, InputVerdict>;
         compiledFor?: CompiledFor;
      } = {},
   ): void {
      this.forget(version);
      if (compiledFor) {
         const { readAt, dialects } = compiledFor;
         this.compiledFor.set(versionKeyOf(version), {
            compiled: { readAt, dialects },
         });
      }
      this.held.hold(version, contract, refusedBefore);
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

   /** How the names of a held version stand by the settings of now; undefined where nothing says what it was compiled for. */
   private namesOf(
      { environmentId }: Pick<VersionKey, "environmentId">,
      held: HeldNames | undefined,
   ): AskedNames | undefined {
      const connections = this.parts.connections(environmentId);
      if (!held || !connections) return undefined;
      const at = connections.edits();
      const isLearnt = [...(held.names?.dialectUnknown ?? [])].some(
         (name) => connections.openedDialect(name) !== undefined,
      );
      if (!held.names || held.at !== at || isLearnt) {
         held.at = at;
         held.names = new AskedNames(held.compiled, (name) => {
            const settings = connections.settings(name);
            if (!settings) return undefined;
            const { config } = settings;
            const connectionType = String(config.type);
            return {
               name,
               connectionType,
               bigQueryProject: bigQueryDefaultProject(config),
               movesTo: settings.movesTo?.(),
               dialect:
                  dialectOfConnectionType(connectionType) ??
                  connections.openedDialect(name),
            };
         });
      }
      return held.names;
   }

   /**
    * Opens each connection of `on` whose dialect only that tells, and waits as long as a
    * read waits for a check. The queries that come together share one opening, and one
    * that failed is not tried again for a while. It never rejects.
    */
   private async learnDialects(
      version: VersionKey,
      held: HeldNames | undefined,
      on: ReadonlySet<string>,
   ): Promise<void> {
      const names = this.namesOf(version, held);
      const connections = this.parts.connections(version.environmentId);
      if (!connections || !names || names.dialectUnknown.size === 0) return;
      await Promise.all(
         [...names.dialectUnknown]
            .filter((name) => on.has(name))
            .map(async (name) => {
               const { ended, failed, startedAt } = this.openingOf(
                  version.environmentId,
                  name,
                  connections,
               );
               const left = WAIT_MS - (this.clock.now().getTime() - startedAt);
               if (!failed && left > 0) {
                  await endedInTime(ended, this.clock, left);
               }
            }),
      );
   }

   private openingOf(
      environmentId: string,
      connectionName: string,
      connections: CheckedConnections,
   ): Opening {
      const key = JSON.stringify([environmentId, connectionName]);
      const at = connections.edits();
      const now = this.clock.now().getTime();
      const last = this.openings.get(key);
      if (last?.at === at && now - last.startedAt < OPEN_AGAIN_MS) return last;
      const opening: Opening = {
         at,
         startedAt: now,
         failed: false,
         ended: outsideCallers(() => connections.open(connectionName)).then(
            () => {
               if (this.openings.get(key) === opening)
                  this.openings.delete(key);
            },
            (error) => {
               opening.failed = true;
               logger.warn(
                  "A connection did not open, so its kind of database is not known; what reads it is answered once it does",
                  {
                     connection: connectionName,
                     error: redactSecrets(errMessage(error), "operator"),
                  },
               );
            },
         ),
      };
      this.openings.set(key, opening);
      return opening;
   }

   /**
    * Why the connections no longer fit what `reads` reach: one is of another dialect than
    * the version was compiled in, or a name of the version leads to another table.
    * `waiting`: the dialect of one is not known.
    */
   private misfit(
      version: VersionKey,
      held: HeldNames | undefined,
      contract: HeldContract,
      { reached, inputs }: Pick<LiveReads, "reached" | "inputs">,
      isStored: ToPermit["isStored"],
      writesTo: BuildToPermit["writesTo"],
   ): { input: VersionInput; finding: Finding } | "waiting" | undefined {
      const names = this.namesOf(version, held);
      if (!names) return undefined;
      // One that the contract does not hold any more was compiled all the same.
      const tableOf = (connectionName: string, handle: string): VersionInput =>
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
      if (names.otherDialect.size > 0) {
         for (const { connectionName, handle } of [
            ...[...reached].map(inputOfKey),
            ...(writesTo ? [{ ...writesTo, handle: writesTo.table }] : []),
         ]) {
            const changed = names.otherDialect.get(connectionName);
            if (!changed) continue;
            const input =
               inputs.find(
                  ({ contract: { connectionName: on, handle: held } }) =>
                     on === connectionName && held === handle,
               ) ?? tableOf(connectionName, handle);
            return { input, finding: { kind: "dialect_changed", ...changed } };
         }
      }
      const judged = new Set<string>();
      for (const input of inputs) {
         const { connectionName, handle, kind } = input.contract;
         judged.add(inputKey(connectionName, handle));
         if (kind !== "table") continue;
         const led = names.table(connectionName, handle, () =>
            isStored(connectionName, handle),
         );
         if (typeof led !== "string") return { input, finding: led };
      }
      // One that the contract does not hold any more was compiled all the same.
      for (const key of reached) {
         const led = judged.has(key) ? undefined : names.refused.get(key);
         if (!led) continue;
         const { connectionName, handle } = inputOfKey(key);
         return { input: tableOf(connectionName, handle), finding: led };
      }
      if (names.dialectUnknown.size === 0) return undefined;
      return connectionsOf(reached, writesTo).some((name) =>
         names.dialectUnknown.has(name),
      )
         ? "waiting"
         : undefined;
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
      const names = this.namesOf(
         version,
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
      const compiledFor = this.compiledFor.get(versionKeyOf(version));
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
            this.learnDialects(
               version,
               compiledFor,
               new Set(connectionsOf(reads.reached, writesTo)),
            ),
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

const connectionsOf = (
   reached: ReadonlySet<string>,
   writesTo: BuildToPermit["writesTo"],
): string[] =>
   [...[...reached].map(inputOfKey), ...(writesTo ? [writesTo] : [])].map(
      ({ connectionName }) => connectionName,
   );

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
