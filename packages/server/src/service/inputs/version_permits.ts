// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The permits of one version's queries and builds: asks the checker, and says
 * why there is none, as a query's caller or a run's report hears it.
 */

import { isSourceDef, type ModelDef } from "@malloydata/malloy";
import type { components } from "../../api";
import { InputCheckPendingError, SourceRefusedError } from "../../errors";
import { logger } from "../../logger";
import { settings } from "../../settings";
import { inputKey } from "../model/ir/column_reads";
import { fieldsByName, isRealJoin } from "../model/ir/fields";
import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import {
   ACCESS_FILTER_ROUTE,
   AUTHORIZE_ROUTE,
} from "../governance/authorize_routes";
import type { EventLoopYielder } from "../core/event_loop_yield";
import { gateExprsForRoute } from "../governance/gate_registry_walk";
import type { AuthorSqlFact } from "../model/author_sql_facts";
import {
   type FindingDraft,
   finishFinding,
   inputCheckMode,
} from "./binding_check";
import { type AsRead, asReadIn, readsOf } from "./columns_read";
import {
   callerFinding,
   changedSinceLoad,
   notesOfGone,
   readerNamed,
} from "./explanation";
import type { InputContract } from "./contract";
import type { VersionKey } from "./held_inputs";
import type { InputStanding } from "./input_state";
import type { LiveChecks, ToPermit } from "./live_checks";
import type { PermitAnswer } from "./permit";
import {
   breakRefuses,
   contractRequired,
   type ContractStanding,
} from "./policy";
import type { QueryWithGivens } from "./query_reads";
import { changedDialect, type CompiledQuery } from "./refusal";
import { sourcesReached } from "../model/ir/reached_sources";

type LoadFinding = components["schemas"]["LoadFinding"];
type Refused = Extract<PermitAnswer, { refused: unknown }>["refused"];

export interface JudgedBy {
   contract: ContractStanding;
   hostOwned: boolean;
}

/**
 * Why `compiled`, of a package that has no permits, may not run: it reads a connection of
 * another dialect now than the one it was compiled in. Undefined when it may. It asks
 * nothing of a database, and passes over a connection whose dialect is not known.
 */
export function refusedSinceLoad(
   compiled: CompiledQuery,
   {
      sourceName,
      dialectNow,
      ...where
   }: {
      environment: string;
      package: string;
      /** Undefined where the caller may not see the source. */
      sourceName: string | undefined;
      dialectNow(connectionName: string): string | undefined;
   },
): LoadFinding | undefined {
   const changed = changedDialect(compiled, dialectNow);
   if (!changed) return undefined;
   logger.warn("Refused to run SQL of another dialect than its connection's", {
      ...where,
      sourceName,
      ...changed,
   });
   return finishFinding(
      changedSinceLoad({ kind: "dialect_changed", ...changed }, sourceName),
      where,
      new Date(),
      "query",
   );
}

export interface VersionPermitsParts
   extends Pick<ToPermit, "connectionOf" | "isStored"> {
   checks: Pick<
      LiveChecks,
      | "permit"
      | "permitToBuild"
      | "noteRejected"
      | "check"
      | "standing"
      | "findings"
   >;
   version: VersionKey;
   environmentName: string;
   /** Whose contract the version is judged by, and whether a host owns it, as of now. */
   judgedBy(): JudgedBy;
   /** When the version was loaded, by a load or a capture. */
   loadedAt(): Date;
   /** The author SQL of one of its model files; of all of them with no path. */
   facts(modelPath?: string): readonly AuthorSqlFact[];
   /** Whether a caller may query the source of this name in a model file. */
   isPublished(name: string, modelPath: string | undefined): boolean;
}

/** A field that may be a join. */
interface Joinable {
   name?: unknown;
   type?: unknown;
   join?: unknown;
}

interface Asker {
   /** The source that is named in the answer. */
   sourceName: string;
   /**
    * Whether a relation is a table that the query or the run has itself, beside
    * those that the version serves now.
    */
   isStored?(connectionName: string, handle: string): boolean;
   modelPath?: string;
   /** Whether that model file itself has a source of that name. */
   declares?(name: string): boolean;
   /** Every column of a table that it reads counts, whichever it uses. */
   readsWhole?: boolean;
   /** Where an extract writes. */
   writesTo?: Parameters<LiveChecks["permitToBuild"]>[0]["writesTo"];
}

export class VersionPermits {
   constructor(private readonly parts: VersionPermitsParts) {}

   /** The permit for a query, or the finding its caller gets. */
   async forQuery(
      compiled: QueryWithGivens,
      {
         sourceName,
         queried,
         modelPath,
         runs,
         isStored,
         declares,
      }: Omit<Asker, "sourceName"> & {
         /** Undefined where the caller may not see the source. */
         sourceName: string | undefined;
         /** The source that the query is on, for the log. */
         queried?: string;
         runs: boolean;
      },
   ): Promise<
      | Extract<PermitAnswer, { permit: unknown } | { waiting: true }>
      | { refused: LoadFinding }
      | { contractRequired: true }
   > {
      const policy = settings.get("inputs.policy");
      if (runs && contractRequired({ policy, ...this.parts.judgedBy() })) {
         return { contractRequired: true };
      }
      const answer = await this.parts.checks.permit({
         ...this.asked(modelPath, compiled, isStored),
         asRead: this.asReadBy(compiled, modelPath),
         compiled,
         runs,
         declares,
      });
      return "refused" in answer
         ? {
              refused: this.finding(
                 answer.refused,
                 compiled,
                 sourceName,
                 queried,
              ),
           }
         : answer;
   }

   /** Checks every input of the version now. */
   async checkAll(): Promise<void> {
      const { checks, version, connectionOf } = this.parts;
      await checks.check(version, connectionOf);
   }

   /** What an operator is told of the version's inputs, by the last check; starts none. */
   findings(
      readersOf: (input: InputContract) => readonly string[],
      plainReadersOf = readersOf,
   ): LoadFinding[] {
      const { checks, version, loadedAt } = this.parts;
      const loaded = loadedAt();
      return checks
         .findings(version, readersOf, plainReadersOf)
         .map(({ finding, at = loaded }) =>
            finishFinding(
               finding,
               this.where(),
               at,
               // No timer checks an input: a query does, or a load.
               at > loaded ? "query" : "load",
            ),
         );
   }

   /** Whether a check found an input broken, by the last one; starts none. */
   hasBroken(): boolean {
      const { checks, version } = this.parts;
      return (
         checks.standing(version)?.some(({ state }) => state === "broken") ??
         false
      );
   }

   get loadedAt(): Date {
      return this.parts.loadedAt();
   }

   /** The connections that the version reads. */
   connectionNames(): string[] {
      const { checks, version } = this.parts;
      const names = checks.standing(version)?.map((one) => one.connectionName);
      return [...new Set(names)];
   }

   /** `rows`, the inputs of the version, each with how it stands by the last check. */
   withStanding<R extends { connectionName: string; handle: string }>(
      rows: readonly R[],
   ): (R &
      Partial<Omit<InputStanding, "healed" | "refusesAlways">> & {
         verdict?: "bound" | "refused";
         reason?: "healed";
      })[] {
      const { checks, version } = this.parts;
      const by = new Map(
         checks
            .standing(version)
            ?.map((one) => [inputKey(one.connectionName, one.handle), one]),
      );
      // As for a source with no access rule: one with a rule is always refused.
      const refuses = this.refuses(false);
      return rows.map((row) => {
         const { healed, refusesAlways, ...stands }: Partial<InputStanding> =
            by.get(inputKey(row.connectionName, row.handle)) ?? {};
         const verdict = !(refuses || refusesAlways)
            ? undefined
            : (
                 {
                    bound: "bound",
                    broken: "refused",
                    waiting: undefined,
                 } as const
              )[stands.state ?? "waiting"];
         return {
            ...row,
            ...stands,
            ...(verdict ? { verdict } : {}),
            ...(verdict && healed ? { reason: "healed" as const } : {}),
         };
      });
   }

   /** The database rejected `compiled` for a relation, a column or a type. */
   noteRejected(compiled: QueryWithGivens): void {
      const { checks, version, isStored } = this.parts;
      checks.noteRejected({ version, isStored, compiled });
   }

   /**
    * Why a step of a build that begins now may not run; undefined when it may.
    */
   async refusalToBuild(
      forms: Parameters<LiveChecks["permitToBuild"]>[0]["forms"],
      { sourceName, modelPath, isStored, readsWhole, writesTo }: Asker,
   ): Promise<SourceRefusedError | InputCheckPendingError | undefined> {
      const answer = await this.parts.checks.permitToBuild({
         ...this.asked(modelPath, forms.written, isStored),
         asRead: readsWhole
            ? undefined
            : this.asReadBy(forms.written, modelPath),
         forms,
         writesTo,
      });
      if ("permit" in answer) return undefined;
      if ("waiting" in answer) {
         return new InputCheckPendingError(sourceName, answer.unread);
      }
      const { refused } = answer;
      return new SourceRefusedError(
         sourceName,
         this.finding(refused, forms.written, sourceName),
         undefined,
         false,
         "input" in refused ? refused.input.contract : undefined,
      );
   }

   private asked(
      modelPath: string | undefined,
      compiled: QueryWithGivens,
      isOwn?: Asker["isStored"],
   ): ToPermit {
      const { version, loadedAt, facts, connectionOf, isStored } = this.parts;
      return {
         version,
         loadedAt: loadedAt(),
         facts: facts(modelPath),
         connectionOf,
         isStored: (connectionName, handle) =>
            isOwn?.(connectionName, handle) === true ||
            isStored(connectionName, handle),
         // What an access rule decides by is never only reported.
         reportsBreaks: !this.refuses(hasAccessRule(compiled)),
      };
   }

   private asReadBy(
      compiled: QueryWithGivens,
      modelPath: string | undefined,
   ): () => Promise<AsRead> {
      let asRead: Promise<AsRead> | undefined;
      return () =>
         (asRead ??= columnReadsOf(compiled, (name) =>
            this.parts.isPublished(name, modelPath),
         ).then((reads) => (reads ? asReadIn(reads) : (input) => input)));
   }

   /** Whether a broken input refuses a source that reads it. */
   refuses(hasRule: boolean): boolean {
      return breakRefuses({
         policy: settings.get("inputs.policy"),
         refuseOnDrift: inputCheckMode() !== "observe",
         contract: this.parts.judgedBy().contract,
         hasAccessRule: hasRule,
      });
   }

   private where() {
      const { environmentName, version } = this.parts;
      return {
         environment: environmentName,
         package: version.packageName,
         versionId: version.versionId,
      };
   }

   /** `said`, with how a repair is seen, or that only a new version is one. */
   private withRemedy(
      said: FindingDraft,
      {
         input: { contract, capturedBy },
         finding,
      }: Extract<Refused, { kind: "input" }>,
   ): FindingDraft {
      if (contract.connectionName === PACKAGE_SANDBOX_CONNECTION) {
         if (said.code === "load-sql-refused") return said;
         return {
            ...said,
            fixedBy: "author",
            why: [
               "Publish a new version of the package: this server's DuckDB reads a file of the package otherwise than the one the version was published with.",
               // Only where the caller hears that a column is gone.
               ...(said.code === "load-type-field-missing"
                  ? notesOfGone(contract, finding, capturedBy)
                  : []),
            ].join(" "),
         };
      }
      if (said.cause !== "origin") return said;
      const { environmentName, version } = this.parts;
      const route = `POST /environments/${environmentName}/packages/${version.packageName}/versions/${version.versionId}/checks`;
      return {
         ...said,
         why: `${said.why} Queries find a repair within the hour; ${route} with {"mode": "refused"} finds it now.`,
      };
   }

   private finding(
      refused: Refused,
      compiled: QueryWithGivens,
      sourceName: string | undefined,
      logged = sourceName,
   ): LoadFinding {
      const { version, environmentName } = this.parts;
      if (refused.kind !== "input") {
         // The caller is told of neither: both name what only the operator may know.
         logger.warn("Refused to run SQL that a version may not run", {
            environmentName,
            packageName: version.packageName,
            versionId: version.versionId,
            sourceName: logged,
            ...refused,
         });
      }
      return finishFinding(
         refused.kind === "input"
            ? this.withRemedy(
                 callerFinding(
                    [
                       {
                          input: refused.input.contract,
                          finding: refused.finding,
                       },
                    ],
                    {
                       name: sourceName,
                       def: queried(compiled)[0],
                       hasAccessRule: hasAccessRule(compiled, { joins: true }),
                    },
                 ),
                 refused,
              )
            : notRunnable(
                 refused.kind,
                 sourceName,
                 this.parts.judgedBy().contract !== "none",
              ),
         this.where(),
         new Date(),
         "query",
      );
   }
}

function notRunnable(
   kind: Exclude<Refused["kind"], "input">,
   sourceName: string | undefined,
   hasContract: boolean,
): FindingDraft {
   const reader = readerNamed(sourceName);
   const said = {
      scope: "source",
      severity: "error",
      code: "load-table-unreadable",
      ...(sourceName !== undefined && { location: { sourceName } }),
   } as const;
   const subject = `${reader[0].toUpperCase()}${reader.slice(1)}`;
   if (kind !== "sql" && !hasContract) {
      return {
         ...said,
         cause: "contract",
         fixedBy: "operator",
         message: `${subject} reads something that is not in its version's input contract yet.`,
         why: "The server adds it once it can read it. Make sure that its database answers and that the connection's login may read it, then try again in a few minutes. The server's log names what it reads.",
      };
   }
   return kind === "sql"
      ? {
           ...said,
           cause: "connection",
           fixedBy: "operator",
           message: `SQL that ${reader} reads may not run on its connection as it is set up now.`,
           why: "Let the connection read what the SQL names again, or publish a new version of the package that does not read it. The server's log names it.",
        }
      : {
           ...said,
           cause: "contract",
           fixedBy: "author",
           message: `${subject} reads something that its version was not published with.`,
           why: "Publish a new version of the package. The server's log names what it reads.",
        };
}

/** The sources that a query, or each of several, is on. */
function queried({ query, contents }: QueryWithGivens): unknown[] {
   return (Array.isArray(query) ? query : [query]).map((one) => {
      const ref = (one as { structRef?: unknown } | undefined)?.structRef;
      return typeof ref === "string" ? contents?.[ref] : (ref ?? one);
   });
}

/** Whether anything that `compiled` is over has an access rule: a source, what it joins or what it is built on. */
const reachesAccessRule = (compiled: QueryWithGivens): boolean =>
   hasAccessRule(compiled, { joins: true }) ||
   sourcesReached(compiled.query, compiled.contents).some((def) =>
      isRuled(def, compiled),
   );

/** The names of the sources and queries of a model that have an access rule in reach. */
export async function namesWithRules(
   { contents, givens }: Pick<ModelDef, "contents" | "givens">,
   yielder: EventLoopYielder,
): Promise<string[]> {
   const names: string[] = [];
   for (const [name, entry] of Object.entries(contents)) {
      await yielder.maybeYield();
      const isQuery = entry.type === "query";
      if (!isQuery && !isSourceDef(entry)) continue;
      const query = isQuery ? entry : { structRef: name, pipeline: [] };
      if (reachesAccessRule({ query, contents, givens })) names.push(name);
   }
   return names;
}

/** Undefined with an access rule in reach: every column counts, for a rule may read any. */
const columnReadsOf = async (
   compiled: QueryWithGivens,
   isPublished: (name: string) => boolean,
) => (reachesAccessRule(compiled) ? undefined : readsOf(compiled, isPublished));

/**
 * By each source and query of a model that a caller may query, and the key of
 * each table, the columns that it reads. Where every column counts, the table
 * is left out.
 */
export async function columnsBySource(
   { contents }: Pick<ModelDef, "contents">,
   /** The {@link namesWithRules}: every column counts, for a rule may read any. */
   ruled: ReadonlySet<string>,
   isPublished: (name: string) => boolean,
   yielder: EventLoopYielder,
): Promise<Record<string, Record<string, readonly string[]>>> {
   const found: [string, Record<string, readonly string[]>][] = [];
   for (const [name, entry] of Object.entries(contents)) {
      const isQuery = entry.type === "query";
      if (ruled.has(name) || !isPublished(name)) continue;
      if (!isQuery && !isSourceDef(entry)) continue;
      const query = isQuery ? entry : { structRef: name, pipeline: [] };
      const { inputs } = await readsOf(
         { query, contents },
         isPublished,
         yielder,
      );
      const tables = [...inputs.values()].flatMap(
         ({ connectionName, handle, kind, columns }) =>
            kind === "table" && columns !== "all"
               ? [[inputKey(connectionName, handle), [...columns]] as const]
               : [],
      );
      if (tables.length > 0) found.push([name, Object.fromEntries(tables)]);
   }
   return Object.fromEntries(found);
}

/**
 * Whether a source has an access rule, or, with `joins`, one that it joins.
 * One whose rules cannot be read counts as having one.
 */
function hasAccessRule(
   compiled: QueryWithGivens,
   { joins = false } = {},
): boolean {
   const defs = new Set(queried(compiled));
   if (joins) {
      // The set grows as it is walked, by each source once.
      for (const def of defs) {
         for (const field of fieldsByName<Joinable>(def).values()) {
            if (isRealJoin(field)) defs.add(field);
         }
      }
   }
   return [...defs].some((def) => isRuled(def, compiled));
}

/** Whether `def` has a rule of its own, or is nothing that can be read for one. */
function isRuled(def: unknown, { contents }: QueryWithGivens): boolean {
   const model = { contents } as unknown as ModelDef;
   try {
      return (
         !isSourceDef(def as Parameters<typeof isSourceDef>[0]) ||
         [AUTHORIZE_ROUTE, ACCESS_FILTER_ROUTE].some(
            (route) =>
               gateExprsForRoute(
                  def as Parameters<typeof gateExprsForRoute>[0],
                  model,
                  route,
               ).length > 0,
         )
      );
   } catch {
      return true;
   }
}
