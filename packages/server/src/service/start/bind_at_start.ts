// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Binds the stored tables of one version that a start has made: those that its
 * manifest names, else the row of its last bind, else this server's own runs. No
 * model is loaded. A warehouse is asked only for the columns of the tables named.
 */

import type { MalloyConfig } from "@malloydata/malloy";
import { isDeepStrictEqual } from "util";
import { sessionBrokerRefusal } from "../../errors";
import {
   isTransientDatabaseError,
   refuseTransientlyUnread,
} from "../../transient_database_errors";
import { logger } from "../../logger";
import type { Version } from "../../storage/DatabaseInterface";
import {
   recordManifestBind,
   recordReadRetry,
} from "../../materialization_metrics";
import { UnknownConnectionKeys } from "../address/stored_identity";
import type { ObservedColumns } from "../materialization/domain/types";
import type { VersionFile } from "../compile/saves/version_file";
import type { VersionRecord } from "../compile/saves/version_record";
import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import {
   connectionConfigNamed,
   connectionTypeOf,
   isConfiguredManaged,
} from "../connections/connection_type";
import { UNVERSIONED } from "../core/identity";
import type { StartingEnvironment } from "../environment/environment";
import {
   askStringsLogged,
   type AskedStrings,
   bindVersion,
   boundVersion,
   columnsForBind,
   type BindVersion,
   type ConnectionNow,
   type CopiesAsIfBuilt,
   keepingLastStrings,
   type FreshnessManifest,
   noteEntriesWithoutGeneration,
   logBindOutcome,
   reportAdoptedPlan,
   type PreviewTables,
   type Snapshot,
   type StoredTables,
   type StringAnswer,
   type WrittenModel,
   stringQuestions,
   stringsAreRead,
   writtenModelsOf,
} from "../materialization";
import { Package } from "../package/package";
import {
   configuredStoredIdentity,
   connectionStoredIdentity,
} from "../package/stored_address_port";
import { unlessAborted } from "../core/unless_aborted";
import { copyReportsOf, savedKeysOf } from "../compile/saves/copy_reports";
import { AskedNames, type CompiledFor } from "../inputs/asked_names";
import { inputKey, inputOfKey } from "../model/ir/column_reads";
import { Away } from "./away";
import { withProject } from "./kept_contracts";
import type { BindAtStart } from "./load_versions";

/** How long a connection may take to open: as long as each read of a bind. */
const OPEN_TIMEOUT_MS = 15_000;

/**
 * For how long the tries after a bind that lacks something go on from what it read,
 * so that a slow warehouse is read in parts. After it they read all again: a view
 * or a collation may have been altered.
 */
const READ_STANDS_MS = 10 * 60_000;

export async function bindAtStart(
   {
      environment,
      row,
      manifest,
      away,
      lacked,
      before,
      unless,
      land,
      write,
      isDryRun = false,
   }: Parameters<BindAtStart>[0],
   record: VersionRecord,
): ReturnType<BindAtStart> {
   const landed = land ?? record.beginBind();
   const { packageName, versionId, manifestPath } = row;
   const isUnversioned = versionId === UNVERSIONED;
   const { environmentName } = environment;
   const { compiled, binding } = record.current;
   const answersNow = before ?? record;
   const { tables: serving, reads: readBefore } = answersNow.current.binding;
   // What is bound stays while the location that it is from does not answer.
   if (
      lacked &&
      manifest === "away" &&
      binding.bound?.status.boundManifestUri === manifestPath
   ) {
      return {
         saves: savesOf(binding.written),
         tables: lacked.tables,
         lacks: { ...lacked, manifest: true },
      };
   }
   const { storedTables } = compiled!.version;
   const planned =
      storedTables && !("failed" in storedTables)
         ? withoutMoved(storedTables, environment, compiled!.version)
         : undefined;
   const named = manifest === "away" ? null : manifest;
   const tables =
      named !== undefined
         ? named
         : await environment
              .runTables(row, {
                 versionScoped: planned?.plan.versionScoped === true,
              })
              .catch((error: unknown) => {
                 // What is bound stays, and the bind is tried again.
                 if (binding.bound) throw error;
                 logger.warn(
                    "Could not read which tables a version's runs built; none is bound until they are read",
                    { environmentName, packageName, versionId, error },
                 );
                 return null;
              });
   if (unless && isDeepStrictEqual(unless, tables)) return undefined;
   const predicted = tables?.from === "runs" ? tables.predicted : undefined;
   if (tables?.from !== "runs") {
      recordManifestBind(tables ? "bound" : "failed");
   }
   // Tables that only come in another order are read once more than they need be.
   const known =
      lacked &&
      isDeepStrictEqual(lacked.tables, tables) &&
      Date.now() - lacked.since < READ_STANDS_MS
         ? lacked
         : undefined;
   const since = known?.since ?? Date.now();
   const connections = await connectionsNow(
      environment,
      planned?.connections ?? [],
      {
         away,
         last: lacked?.connections ?? readBefore?.connections,
      },
   );
   // What was read as one login says nothing of what another one reads.
   const readerOf = (name: string) => {
      const now = connections.get(name);
      return now && JSON.stringify([now.identity, now.login]);
   };
   const { columns, observed, stoodIn, readColumns } = columnsNow(
      environment,
      row,
      {
         record,
         readerOf,
         away,
         known: known?.columns,
         isRetry: lacked !== undefined,
         serving: {
            tables: serving,
            columns: readBefore?.columns,
         },
      },
   );
   const bound = await bindVersion({
      environmentName,
      packageName,
      versionId: isUnversioned ? undefined : versionId,
      connection: (name) => connections.get(name),
      storedTables: planned ?? storedTables,
      tables,
      digestShared: await environment.digestShared(),
      readColumns: predicted
         ? async (entries) =>
              new Map(
                 Object.keys(entries).map((address) => [
                    address,
                    predicted.get(address) ?? { unread: "not_found" },
                 ]),
              )
         : readColumns,
      mode: isUnversioned ? (predicted ? "simulated" : "local") : "published",
   });
   // It would answer live from the database that has no room now.
   if (tables && tables.from !== "runs") {
      refuseTransientlyUnread(observed, new Set(Object.keys(serving)));
   }
   const { snapshot, status, outcome } = bound;
   const strings = await stringsNow(environment, row, {
      record,
      questions: stringQuestions(
         planned?.strings ?? [],
         bound.boundSources,
         readerOf,
      ),
      away,
      known: known?.strings,
   });
   const saved = compiled!.version.files.filter(isSaved);
   const written = planned ? writtenModelsOf(saved, planned, bound) : [];
   const { isWhole: hasModels, reports } = await write(written);
   const unresolved = (planned?.connections ?? []).filter(
      (name) => !connections.has(name),
   );
   const lacksTable = outcome.unread.length > 0 || unresolved.length > 0;
   const lacksManifest = tables === null || tables.from === "row";
   const isWhole =
      !lacksManifest && !lacksTable && hasModels && stringsAreRead(strings);
   // Nothing was left out, and it read each table itself: no try before it did.
   const isSettled =
      isWhole &&
      tables.from === "manifest" &&
      !lacked &&
      stoodIn.size === 0 &&
      bound.planFailed === undefined &&
      outcome.declined.length === 0 &&
      outcome.leftOut.size === 0 &&
      outcome.incompatible.length === 0 &&
      outcome.contractMissing.length === 0;
   const lands = await landed(async () => {
      const last = record.current.binding.bound;
      // Told of only when the row holds it: a host drops older tables by the digest.
      const kept = await environment.keepBound(row, {
         named: bound.row,
         models: {
            keys: savesOf(written),
            isWhole: tables !== null && !lacksTable,
         },
      });
      record.bind({
         tables: { ...snapshot.entries },
         ...(kept &&
            status.boundManifestDigest !== null && {
               manifestDigest: status.boundManifestDigest,
            }),
         strings: keepingLastStrings(record.current.binding.strings, strings),
         written,
         reports,
         bound,
         reads: { connections, columns },
         ...(isSettled && { isSettled }),
      });
      if (tables) {
         environment.isBoundTo(row, tables);
         noteEntriesWithoutGeneration(tables.tables, {
            packageName,
            folder: environment.folderPath(row),
         });
      }
      if (!last && !isDryRun) reportAdoptedPlan(bound.plan, unresolved);
      // One whose columns the last try read, and this one did not, was told of then.
      const told = new Set(
         known && last
            ? [
                 ...last.outcome.contractMissing,
                 ...last.outcome.incompatible.map((t) => t.sourceEntityId),
              ]
            : [],
      );
      logBindOutcome(outcome, {
         at: {
            environmentName,
            packageName,
            versionId: isUnversioned ? undefined : versionId,
         },
         isRead: (address) => !told.has(address),
         observed,
      });
      if (outcome.unread.length > 0) recordReadRetry("database", "scheduled");
      else if (lacked && last && last.outcome.unread.length > 0) {
         recordReadRetry("database", "recovered");
      }
   });
   if (!lands) return undefined;
   return {
      saves: savesOf(written),
      tables,
      ...(!isWhole && {
         lacks: {
            manifest: lacksManifest,
            connections,
            tables,
            since,
            columns,
            strings,
            models: hasModels,
            read:
               columns.size +
               strings.questions.filter(isReadIn(strings)).length,
         },
      }),
   };
}

type ToAnswer = Pick<
   Parameters<BindAtStart>[0],
   "environment" | "row" | "write"
>;

/**
 * What the version would answer from, were `tables` built, which do not exist. It asks
 * a database nothing of a table, and binds none.
 */
export async function asIfBuilt(
   at: ToAnswer,
   record: VersionRecord,
   tables: PreviewTables,
): Promise<CopiesAsIfBuilt> {
   const over = await answersOver(at, record, {
      tables,
      readColumns: async () => tables.predicted ?? new Map(),
      mode: "simulated",
   });
   if (!over) return { copies: [], bindings: [] };
   return {
      copies: copyReportsOf(over.written, over.reports),
      bindings: over.snapshot.bindings,
   };
}

/**
 * What the version answers from over `tables`, which a run has built and which it does
 * not serve yet. It binds none. Undefined: it stores nothing.
 */
export async function overBuilt(
   at: ToAnswer,
   record: VersionRecord,
   tables: FreshnessManifest,
): Promise<{ snapshot: Snapshot; written: WrittenModel[] } | undefined> {
   const { environment, row } = at;
   const { readColumns } = columnsNow(environment, row, {
      record,
      readerOf: () => undefined,
      away: new Away(),
      known: undefined,
   });
   return answersOver(at, record, {
      tables: {
         from: "runs",
         tables,
         extracts: record.current.binding.bound?.extracts ?? {},
      },
      readColumns,
      mode: row.versionId === UNVERSIONED ? "local" : "published",
   });
}

async function answersOver(
   { environment, row: { packageName, versionId }, write }: ToAnswer,
   record: VersionRecord,
   over: Pick<BindVersion, "tables" | "readColumns" | "mode">,
) {
   const { storedTables, files } = record.current.compiled!.version;
   if (!storedTables || "failed" in storedTables) return undefined;
   const connections = await connectionsNow(
      environment,
      storedTables.connections,
      { away: new Away() },
   );
   const bound = await boundVersion({
      environmentName: environment.environmentName,
      packageName,
      versionId: versionId === UNVERSIONED ? undefined : versionId,
      connection: (name) => connections.get(name),
      storedTables,
      digestShared: await environment.digestShared(),
      ...over,
   });
   const written = writtenModelsOf(files.filter(isSaved), storedTables, bound);
   const { reports } = await write(written);
   return { snapshot: bound.snapshot, written, reports };
}

/**
 * `stored`, with no address for a table that reads a name which leads elsewhere now. Its
 * address holds the project of its connection, so a run that followed the name may have
 * built a table there, of other rows than the version would read.
 */
function withoutMoved(
   stored: StoredTables,
   environment: StartingEnvironment,
   compiledFor: CompiledFor,
): StoredTables {
   const on = withProject(environment);
   if (on.size === 0) return stored;
   const { refused } = new AskedNames(compiledFor, (name) => on.get(name));
   if (refused.size === 0) return stored;
   const moved = new Set(
      [...refused].flatMap(([key, { asked }]) => [
         key,
         inputKey(inputOfKey(key).connectionName, asked),
      ]),
   );
   const readsMoved = ({ address, builtOver = [] }: StoredTable): boolean =>
      ("upstream" in address &&
         address.upstream.some(({ read }) =>
            moved.has(inputKey(read.connectionName, read.handle)),
         )) ||
      builtOver.some((id) => readsMoved(stored.tables[id]!));
   return {
      ...stored,
      tables: Object.fromEntries(
         Object.entries(stored.tables).map(([id, table]) => [
            id,
            readsMoved(table)
               ? {
                    ...table,
                    address: {
                       untextable: "a name that it reads leads elsewhere now",
                    },
                 }
               : table,
         ]),
      ),
   };
}

type StoredTable = StoredTables["tables"][string];

const savesOf = (written: readonly WrittenModel[] = []): string[] =>
   written.flatMap(savedKeysOf);

const isSaved = (
   file: VersionFile["files"][number],
): file is Extract<typeof file, { state: "saved" }> => file.state === "saved";

const awayName = (environment: StartingEnvironment, connectionName: string) =>
   JSON.stringify([environment.environmentName, connectionName]);

/**
 * `readColumns` for {@link BindVersion.readColumns}: it reads no table that `known`
 * has, and none on a connection that is away. While a database has no room or does not
 * answer, a table that is bound by the same entry in `serving` is as that bind read it.
 * `columns`: what is known then, by where it is. `observed`: the same by address, with
 * why a table was not read.
 */
function columnsNow(
   environment: StartingEnvironment,
   row: Version,
   {
      record,
      readerOf,
      away,
      known,
      isRetry = false,
      serving,
   }: {
      record: VersionRecord;
      readerOf(connectionName: string): string | undefined;
      away: Away;
      known: ReadonlyMap<string, ObservedColumns> | undefined;
      /** It reads what the last bind lacked. */
      isRetry?: boolean;
      serving?: {
         tables: VersionRecord["current"]["binding"]["tables"];
         columns: ReadonlyMap<string, ObservedColumns> | undefined;
      };
   },
): Pick<BindVersion, "readColumns"> & {
   columns: ReadonlyMap<string, ObservedColumns>;
   observed: ReadonlyMap<string, ObservedColumns>;
   /** The tables that are as the last bind read them, by address. */
   stoodIn: ReadonlySet<string>;
} {
   const stoodIn = new Set<string>();
   const columns = new Map(known);
   const all = new Map<string, ObservedColumns>();
   const readColumns: BindVersion["readColumns"] = async (entries, sources) => {
      const connectionOf = new Map(
         Object.values(sources).map((source) => [
            source.sourceEntityId,
            source.connectionName,
         ]),
      );
      const placeOf = (address: string) => {
         const { connectionName, tableName } = entries[address]!;
         const name = connectionName ?? connectionOf.get(address) ?? "";
         const place = JSON.stringify([name, readerOf(name), tableName]);
         return { name, place };
      };
      const observed = new Map<string, ObservedColumns>();
      const toRead = new Map<string, typeof entries>();
      for (const [address, entry] of Object.entries(entries)) {
         const { name, place } = placeOf(address);
         const found = columns.get(place);
         if (found) observed.set(address, found);
         else if (away.has(awayName(environment, name))) {
            observed.set(address, {
               unread: "not_read",
               ...(away.isForNow(awayName(environment, name)) && {
                  transient: true as const,
               }),
            });
         } else toRead.set(name, { ...toRead.get(name), [address]: entry });
      }
      await Promise.all(
         [...toRead].map(async ([name, some]) => {
            const read = await readOn(
               environment,
               row,
               name,
               record,
               [some, sources],
               isRetry ? "retry" : "bind",
            );
            for (const [address, found] of read) {
               observed.set(address, found);
               if (!("unread" in found)) {
                  columns.set(placeOf(address).place, found);
               }
            }
            const noAnswer = [...read.values()].every(
               (found) =>
                  "unread" in found &&
                  // Then it was this server that did not ask.
                  found.brokerRefused !== true &&
                  ["timed_out", "connection_failed"].includes(found.unread),
            );
            if (noAnswer) {
               away.add(
                  awayName(environment, name),
                  [...read.values()].some(
                     (found) => "unread" in found && found.transient === true,
                  ),
               );
            }
         }),
      );
      for (const [address, found] of observed) {
         const { place } = placeOf(address);
         const last = serving?.columns?.get(place);
         if (
            last &&
            isTurnedAway(found) &&
            isDeepStrictEqual(serving?.tables[address], entries[address])
         ) {
            observed.set(address, last);
            stoodIn.add(address);
            columns.set(place, last);
         }
         all.set(address, observed.get(address)!);
      }
      return observed;
   };
   return { columns, observed: all, stoodIn, readColumns };
}

/** Whether a read says nothing of its table, but that it could not be asked now. */
const isTurnedAway = (found: ObservedColumns): boolean =>
   "unread" in found &&
   (found.transient === true ||
      found.brokerRefused === true ||
      found.unread === "timed_out");

const isReadIn =
   ({ answers }: Pick<AskedStrings, "answers">) =>
   (question: AskedStrings["questions"][number]) =>
      stringsAreRead({ questions: [question], answers });

/** The answers to `questions`: those that `known` has, and else a database's. */
async function stringsNow(
   environment: StartingEnvironment,
   row: Version,
   {
      record,
      questions,
      away,
      known,
   }: {
      record: VersionRecord;
      questions: AskedStrings["questions"];
      away: Away;
      known: AskedStrings | undefined;
   },
): Promise<AskedStrings> {
   const answers = new Map<string, StringAnswer>();
   const toAsk = questions.filter((question) => {
      const answer = known?.answers.get(question.key);
      if (answer) answers.set(question.key, answer);
      return !isReadIn({ answers })(question);
   });
   await Promise.all(
      [...new Set(toAsk.map(({ connection }) => connection))].map(
         async (connectionName) => {
            const own = toAsk.filter(
               ({ connection }) => connection === connectionName,
            );
            let error: unknown;
            const found = await away
               .strings(awayName(environment, connectionName), (signal) =>
                  onConnectionsOf(
                     environment,
                     row,
                     connectionName,
                     record,
                     async (config) =>
                        askStringsLogged(
                           own,
                           await unlessAborted(
                              opened(config, connectionName),
                              signal,
                           ),
                           signal,
                        ),
                  ),
               )
               .catch((failed: unknown) => {
                  error = failed;
                  return undefined;
               });
            for (const one of found ?? []) answers.set(...one);
            if (stringsAreRead({ questions: own, answers })) return;
            logger.warn(
               "Not all could be read of how a connection compares strings; what compares them there is not answered from a stored table until a later try reads it",
               {
                  environmentName: environment.environmentName,
                  packageName: row.packageName,
                  versionId: row.versionId,
                  connectionName,
                  ...(error !== undefined && { error }),
               },
            );
         },
      ),
   );
   return keepingLastStrings(known, { questions, answers });
}

/** The columns of tables that are all on `connectionName`. */
async function readOn(
   environment: StartingEnvironment,
   row: Version,
   connectionName: string,
   record: VersionRecord,
   tables: Parameters<BindVersion["readColumns"]>,
   trigger: "bind" | "retry",
): ReturnType<BindVersion["readColumns"]> {
   return onConnectionsOf(environment, row, connectionName, record, (config) =>
      columnsForBind(
         tables,
         {
            connection: (name) => opened(config, name),
            connectionConfig: (name) => connectionConfigNamed(config, name),
         },
         trigger,
      ),
   );
}

/** `run` with the connections of the version, of which it uses `connectionName`. */
async function onConnectionsOf<R>(
   environment: StartingEnvironment,
   row: Version,
   connectionName: string,
   record: VersionRecord,
   run: (config: MalloyConfig) => Promise<R>,
): Promise<R> {
   if (connectionName === PACKAGE_SANDBOX_CONNECTION) {
      const own = environment.configOf(row, record);
      if (own) return run(own);
   }
   return Package.withConnectionsOf(
      {
         packageName: row.packageName,
         // Only the package's own DuckDB reads its files.
         packagePath:
            connectionName === PACKAGE_SANDBOX_CONNECTION
               ? await environment.folderOf(row)
               : environment.folderPath(row),
      },
      environment.malloyConfig,
      { ...environment.extracts(), placesOnly: true },
      run,
   );
}

const opened = ({ connections }: MalloyConfig, name: string) =>
   unlessAborted(
      connections.lookupConnection(name),
      AbortSignal.timeout(OPEN_TIMEOUT_MS),
   );

/**
 * Those of `names` that the settings name now. One is opened only where nothing else
 * tells its identity. When that fails, it is as `last` has it while its settings are
 * the same.
 */
export async function connectionsNow(
   environment: StartingEnvironment,
   names: readonly string[],
   { away, last }: { away: Away; last?: ReadonlyMap<string, ConnectionNow> },
): Promise<Map<string, ConnectionNow>> {
   const malloyConfig = environment.malloyConfig();
   const settings = new Map(environment.connections().map((c) => [c.name, c]));
   const unknownKeys = new UnknownConnectionKeys(() => {});
   const found = new Map<string, ConnectionNow>();
   for (const name of names) {
      const config = settings.get(name);
      const login = environment.loginOf(name);
      try {
         let type = String(config?.type ?? "duckdb");
         let identity = await configuredStoredIdentity(malloyConfig, name, {
            unknownKeys,
            // The settings alone say where a managed database is.
            extractBound: type === "ducklake",
         });
         if (identity === undefined) {
            const which = awayName(environment, name);
            if (away.has(which)) throw new Error("It did not answer before.");
            const connection = await opened(malloyConfig, name).catch(
               (error: unknown) => {
                  // Out of this server's own sessions says nothing of the database.
                  if (!sessionBrokerRefusal(error)) {
                     away.add(which, isTransientDatabaseError(error));
                  }
                  throw error;
               },
            );
            identity = connectionStoredIdentity(name, connection, unknownKeys);
            type = connectionTypeOf(connection) ?? type;
         }
         const managed = isConfiguredManaged(name, config);
         found.set(name, { identity, type, managed, config, login });
      } catch (error) {
         const known = last?.get(name);
         if (known && known.config === config) {
            found.set(name, { ...known, login });
            continue;
         }
         logger.warn(
            "A connection cannot be used, so no stored table on it is bound",
            { connectionName: name, error },
         );
      }
   }
   return found;
}
