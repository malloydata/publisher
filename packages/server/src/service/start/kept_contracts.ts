// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a start knows of an environment's versions from their rows: which key the
 * file of each has, and how one that lacks its file is made from the version's
 * contract. No table is read. A connection is opened only for a version that lacks
 * its file, and then only a managed database that it extracts into, or a proxied
 * one, whose dialect the settings do not say.
 */

import type { InfoConnection } from "@malloydata/malloy";
import {
   ExtractDeclarationsRefusedError,
   PackageManifestError,
} from "../../errors";
import { logger } from "../../logger";
import { callerVisibleText } from "../../package_relative_text";
import { redactSecrets } from "../../redaction";
import type {
   InputsHashChange,
   Version,
} from "../../storage/DatabaseInterface";
import { errMessage } from "../../utils";
import { compiledVersionKey } from "../address/compiled_model_key";
import { VERSION_OUTPUT } from "../address/compiler_output";
import { type KeptVersion, NotMadeError } from "../compile/saves/kept_versions";
import {
   type RecordedExtracts,
   type VersionFile,
   VersionFiles,
} from "../compile/saves/version_file";
import {
   readsOfContract,
   type UsableConnection,
} from "../compile/saves/version_reads";
import { UNVERSIONED } from "../core/identity";
import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import {
   bigQueryDefaultProject,
   connectionAsConfigured,
} from "../connections/connection_type";
import type { VersionToMake } from "../compile/saves/version_maker";
import { listingJob } from "../compile/saves/version_to_list";
import type {
   StartingEnvironment,
   UnusableContract,
} from "../environment/environment";
import { areOfConnections, waitingWithin } from "../extracts/extract_binding";
import type { MissingInput } from "../inputs/capture";
import { decodeCheckState, verdictMap } from "../inputs/check_state";
import {
   type UpstreamTable,
   upstreamTableKey,
} from "../materialization/domain/upstream_schemas";
import {
   decodeContractForms,
   keepsUntyped,
   type SkippedContractInput,
   type VersionContract,
   CONTRACT_FORMAT_VERSION,
   ContractFormatNewerError,
   ContractInputsUnreadableError,
   ContractUnreadableError,
   skippedInputsForCallers,
   skippedInputsText,
   MENDS_CONTRACT,
   unusableIn,
   dialectsOf,
} from "../inputs/contract";
import {
   ContractLocationNotAllowedError,
   ContractLocationUnreadableError,
} from "../../errors";
import { ExtractConnectionAwayError, Package } from "../package/package";
import type { HeldChecks } from "./live_checks";
import { keptPart, withInputsHash } from "../inputs/capture_requests";
import {
   type ContractNow,
   contractAtSettings,
   withoutLeft,
} from "../inputs/contract_at_settings";
import type { ConnectionNow } from "../inputs/asked_names";
import { versionFolder } from "./version_folder";

/** A version that a start can make. */
export interface VersionAtStart extends KeptVersion {
   environment: StartingEnvironment;
   row: Version;
   /** Its host named the contract that it goes by. */
   isNamed: boolean;
   /** What this release could not read of its contract. */
   skipped: readonly SkippedContractInput[];
   /** The contract that it goes by, whole or not. Throws for one that cannot be read. */
   contract(): VersionContract;
   refusedBefore: Refusals;
   /** Its contract is whole for some of its files alone, and was kept as such. */
   part?: KeptPart;
   /** `contract` is not the one in the store: names are read elsewhere by now. */
   moved?: MovedContract;
   /**
    * Keeps the inputs hash of what was made, so that the next start finds its file.
    * Not while the contract lacks what was asked for: the answer is what it lacks.
    * The version answers all the same, without what is stored over those tables.
    */
   keep(made: {
      inputsHash: string;
      untyped: readonly UpstreamTable[];
   }): Promise<readonly MissingInput[]>;
}

interface MovedContract extends ContractNow {
   stored: VersionContract;
   /** Of `stored`. What it lacks then, no capture can read. */
   isWhole: boolean;
}

/** `missing`: what the others read, as far as it is known. */
interface KeptPart {
   missing: readonly MissingInput[];
}

/** The last verdict of an earlier release on each input of a version, by `inputKey`. */
type Refusals = NonNullable<
   NonNullable<Parameters<HeldChecks["hold"]>[2]>["refusedBefore"]
>;

/** A version with a contract that a start cannot make it from. */
type NoContract =
   /**
    * Only a capture can make it. `laterFormat`: it has one, in a format of a later
    * release, which no capture may replace. `why`: for callers.
    */
   | { state: "no_contract"; laterFormat?: { why: string } }
   /** It has one, so a capture must not replace it. `reason`: for callers. */
   | ContractUnread;

/**
 * Its contract could not be read. `reason`: for callers. `unusable`: what is there is
 * not a contract that this release can use, which no later read changes.
 */
export interface ContractUnread {
   state: "contract_unread";
   reason: string;
   unusable?: UnusableContract;
}

/** `others`: the versions that nothing can be made of. */
export async function versionsAtStart(
   environment: StartingEnvironment,
   /** The folder of the saves. */
   directory: string,
   leaveOut: (row: Version) => boolean = () => false,
): Promise<{
   versions: VersionAtStart[];
   others: ({ row: Version } & NoContract)[];
}> {
   const versions: VersionAtStart[] = [];
   const others: ({ row: Version } & NoContract)[] = [];
   for (const row of await environment.versions()) {
      if (leaveOut(row)) continue;
      const found = await versionAtStart(environment, directory, row);
      if ("state" in found) others.push({ row, ...found });
      else versions.push(found);
   }
   return { versions, others };
}

export async function versionAtStart(
   environment: StartingEnvironment,
   directory: string,
   row: Version,
   /** False: by its contract in the store, wherever its names lead now. */
   { follows = true } = {},
): Promise<VersionAtStart | NoContract> {
   const known = await knownContract(environment, row);
   const part = await partOf(environment, row, known);
   const found = part ?? known;
   return "state" in found
      ? found
      : atStart(
           environment,
           directory,
           row,
           follows ? atSettings(environment, row, found) : found,
        );
}

/**
 * `known` by the settings of now, where the environment follows its table names. What
 * is made of it has no key in the store, whose contract stays as it is.
 */
function atSettings(
   environment: StartingEnvironment,
   { versionId }: Version,
   known: KnownContract,
): KnownContract {
   if (environment.tableMoves() !== "follow" || versionId === UNVERSIONED) {
      return known;
   }
   const on = withProject(environment);
   if (on.size === 0) return known;
   let stored: VersionContract;
   try {
      stored = known.contract();
   } catch {
      // Whoever loads the version says why.
      return known;
   }
   const now = contractAtSettings(stored, (name) => on.get(name));
   if (!now) return known;
   const { inputsHash, keptAs: _, mark: __, ...rest } = known;
   const isWhole = inputsHash !== undefined && !known.part;
   return {
      ...rest,
      contract: () => now.contract,
      moved: { ...now, stored, isWhole },
   };
}

/** What was kept of the last capture of a version whose contract, `known`, is not whole. */
async function partOf(
   { contracts }: StartingEnvironment,
   row: Version,
   known: KnownContract | NoContract,
): Promise<KnownContract | undefined> {
   if ("state" in known) {
      if (known.state !== "no_contract" || known.laterFormat) return undefined;
   } else if (known.inputsHash !== undefined || known.skipped.length > 0) {
      return undefined;
   }
   const { environmentId, packageName, versionId } = row;
   const requests = await contracts?.getCaptureRequests?.(
      environmentId,
      packageName,
      versionId,
   );
   const hostsHash = "state" in known ? undefined : known.hostsHash;
   const part = keptPart(row, requests ?? null, hostsHash);
   if (!part) return undefined;
   const { contract, inputsHash, missing } = part;
   return {
      contract: () => contract,
      inputsHash,
      keptAs: { requests: requests! },
      part: { missing },
      isNamed: hostsHash !== undefined,
      skipped: [],
      refusedBefore: await refusalsBefore(contracts, row),
   };
}

interface KnownContract {
   /** The store's mark of it (`getContractMark`). Absent: the store has none. */
   mark?: string;
   contract(): VersionContract;
   /** Of a whole contract, which 0.31.0 or later wrote, or of one whole in part. */
   inputsHash?: string;
   /** Where the store has `inputsHash`: what it is replaced in. */
   keptAs?: { hash: string } | { requests: string };
   /** The hash of the file at its host's location. */
   hostsHash?: string;
   isNamed: boolean;
   skipped: readonly SkippedContractInput[];
   refusedBefore: Refusals;
   part?: KeptPart;
   moved?: MovedContract;
}

export async function knownContract(
   { contracts, contractOf }: StartingEnvironment,
   row: Version,
): Promise<KnownContract | NoContract> {
   const { environmentId, packageName, versionId } = row;
   try {
      const refusedBefore = await refusalsBefore(contracts, row);
      const mark = await contracts?.getContractMark?.(
         environmentId,
         packageName,
         versionId,
      );
      const whole = await contracts?.getWholeVersionContract?.(
         environmentId,
         packageName,
         versionId,
      );
      if (whole && isInLaterFormat(whole.file)) {
         const why = "this server stored it in the format of a later release";
         return { state: "no_contract", laterFormat: { why } };
      }
      if (whole) {
         return {
            contract: () => wholeContract(whole.file),
            inputsHash: whole.inputsHash,
            keptAs: { hash: whole.hash },
            isNamed: whole.named,
            skipped: [],
            refusedBefore,
         };
      }
      const found = await contractOf(row);
      switch (found.state) {
         case "none":
            return { state: "no_contract" };
         case "unread":
            return found.isLaterFormat
               ? { state: "no_contract", laterFormat: { why: found.reason } }
               : contractUnread(found.reason, found.unusable);
         case "held": {
            const { contract, skipped, hostsHash } = found;
            return {
               mark,
               contract: () => contract,
               hostsHash,
               isNamed: hostsHash !== undefined,
               skipped,
               refusedBefore,
            };
         }
      }
   } catch (error) {
      logger.error("Could not read a version's contract", {
         packageName,
         versionId,
         error,
      });
      return contractUnread("the server's store could not be read");
   }
}

/**
 * What a release before 0.31.0 last found of the version's inputs, for this content.
 * It is not asked whether it was for this contract: a capture completes a contract,
 * and may not read again an input that was refused.
 */
export async function refusalsBefore(
   contracts: StartingEnvironment["contracts"],
   { environmentId, packageName, versionId, contentHash }: Version,
): Promise<Refusals> {
   const kept = await contracts?.getVersionInputChecks?.(
      environmentId,
      packageName,
      versionId,
   );
   if (kept?.contentHash !== contentHash) return new Map();
   return verdictMap(decodeCheckState(kept.checkState)?.verdicts ?? []);
}

/**
 * The contract that the version goes by, whole or not. Undefined: it has none.
 * Throws for one that cannot be read: it is no version without one.
 */
export async function heldContractOf(
   environment: StartingEnvironment,
   row: Version,
): Promise<VersionContract | undefined> {
   const known = await knownContract(environment, row);
   if (!("state" in known)) return known.contract();
   if (known.state === "no_contract") return undefined;
   throw unreadError(known);
}

/** A quick look at the text, before it is decoded: a start has many of them. */
function isInLaterFormat(file: string): boolean {
   const format = /"formatVersion":\s*(\d+)/.exec(file)?.[1];
   if (!format || Number(format) <= CONTRACT_FORMAT_VERSION) return false;
   try {
      wholeContract(file);
      return false;
   } catch (error) {
      return error instanceof ContractFormatNewerError;
   }
}

function wholeContract(file: string): VersionContract {
   const { contract, skipped } = decodeContractForms(JSON.parse(file));
   if (skipped.length > 0) {
      throw new ContractInputsUnreadableError(skipped);
   }
   return contract;
}

/** `why` as a clause, without a path or a credential. */
const contractUnread = (
   why: string,
   unusable?: UnusableContract,
): ContractUnread => ({
   state: "contract_unread",
   reason: `Its input contract could not be read: ${why}.${unusable ? ` ${MENDS_CONTRACT}` : ""}`,
   ...(unusable && { unusable }),
});

/**
 * Logs `skipped`, what this release cannot read of the contract of `version`. Only the
 * log names each, for a table's own name is not for a caller.
 */
export function logInputsUnread(
   version: { environmentName: string; packageName: string; versionId: string },
   skipped: readonly SkippedContractInput[],
): void {
   const { environmentName, packageName, versionId } = version;
   logger.warn("Inputs of a version's contract could not be read", {
      environmentName,
      packageName,
      versionId,
      inputs: redactSecrets(skippedInputsText(skipped), "operator"),
   });
}

/** `version` needs `skipped` of its contract, and this release cannot read them. */
export function inputsUnread(
   version: Parameters<typeof logInputsUnread>[0],
   skipped: readonly SkippedContractInput[],
): ContractUnread {
   logInputsUnread(version, skipped);
   return contractUnread(
      skippedInputsForCallers(skipped),
      "format_unsupported",
   );
}

/** The contract of `version`, or why this release cannot use the one that the store keeps. */
export function decodedContractOf(
   version: Pick<
      VersionAtStart,
      "contract" | "environmentName" | "packageName" | "versionId"
   >,
): VersionContract | ContractUnread {
   try {
      return version.contract();
   } catch (error) {
      return error instanceof ContractInputsUnreadableError
         ? inputsUnread(version, error.skipped)
         : contractUnread(whyUnusable(error), "format_unsupported");
   }
}

/** Why the contract that `error` was thrown for cannot be used, as a clause for callers. */
function whyUnusable(error: unknown): string {
   if (error instanceof ContractInputsUnreadableError) {
      return skippedInputsForCallers(error.skipped);
   }
   return (
      unusableIn(error) ??
      (error instanceof ContractUnreadableError
         ? error.message.replace(/^The contract is unreadable: /, "")
         : "this release does not know its format")
   );
}

/** What a caller hears of a version with such a contract: 424 where it is to be mended. */
export function unreadError({
   reason,
   unusable,
}: Omit<ContractUnread, "state">) {
   if (!unusable) return new Error(reason);
   return unusable === "not_allowed"
      ? new ContractLocationNotAllowedError(reason)
      : new ContractLocationUnreadableError(reason, unusable);
}

/** `row`, whose saves are made over the contract that is `KnownContract.contract`. */
export function atStart(
   environment: StartingEnvironment,
   directory: string,
   row: Version,
   {
      mark,
      contract,
      inputsHash,
      keptAs,
      isNamed,
      skipped,
      refusedBefore,
      part,
      moved,
   }: KnownContract,
): VersionAtStart {
   const { packageName, versionId, contentHash } = row;
   const { environmentName } = environment;
   return {
      environment,
      environmentName,
      packageName,
      versionId,
      row,
      isNamed,
      skipped,
      contract,
      refusedBefore,
      part,
      moved,
      ...(inputsHash !== undefined && {
         key: compiledVersionKey({
            contentHash,
            inputsHash,
            compilerOutput: VERSION_OUTPUT,
         }),
      }),
      toMake: async (file) => {
         const folder = await environment.folderOf(row).catch(filesGone);
         const { declaresExtract, jobWith } = await jobIn(environment, row, {
            folder,
            directory,
         });
         const held = contractToMakeWith(contract);
         const usable = usableConnections(environment);
         const scan = () =>
            waitingWithin(environment.waits.forPackage(), () =>
               Package.extractsToMakeWith(
                  { packageName, packagePath: folder },
                  environment.malloyConfig,
                  environment.extracts(),
                  held,
               ),
            ).catch(asNotMade(folder));
         const readsWith = (bound: Iterable<[string, InfoConnection]>) => {
            const all = new Map(usable);
            for (const [name, connection] of bound) {
               all.set(name, { ...all.get(name), bound: connection });
            }
            return readsOfContract(
               held,
               all,
               (name) => dialectOf(environment, name),
               {
                  isPart: part !== undefined,
                  // Counts only where the contract says so too: of a name that
                  // is followed, it says the table of now alone.
                  readAt: file?.version.readAt,
               },
            );
         };
         // A file has a listing, or it is of no version that a start makes.
         const recorded =
            declaresExtract && file?.version.hasExtracts && file.version.listing
               ? await new VersionFiles(directory).extractsOf(file.key)
               : undefined;
         const scanned =
            declaresExtract && !recorded ? await scan() : undefined;
         const reads = readsWith(scanned?.connections ?? []);
         const { inputs, connections } = reads;
         const { job: extracts, readerStored = [] } = recorded ?? {
            job: scanned?.extracts,
            readerStored: scanned?.readerStored,
         };
         return {
            environmentName,
            packageName,
            contentHash,
            // A table that only it has would count as read.
            contract: withoutLeft(held, moved?.left ?? new Set()),
            job: {
               ...jobWith({
                  readerStored,
                  // An address of an earlier release stays as it was.
                  keepsUntyped: keepsUntyped(versionId, { contract: held }),
               }),
               inputs: [
                  ...inputs,
                  ...refusedIn(file?.version, inputs),
                  ...(recorded?.targets ?? []),
               ],
               connections,
               ...(extracts && { extracts }),
               ...(recorded &&
                  file!.version.liveCheck && {
                     verdicts: file!.version.liveCheck,
                  }),
            },
            read: recorded
               ? readBeside(
                    recorded,
                    reads.read,
                    async () => readsWith((await scan()).connections).read,
                 )
               : reads.read,
            list: async (saves, at) => {
               // Its keys are the file's, or it is made again without the file.
               if (recorded) return file!.version.listing!;
               const { listing } = await Package.listOnWorker(
                  listingJob({
                     environmentName,
                     packageName,
                     folder,
                     directory,
                     saves,
                     targets: scanned?.queryTargets(),
                  }),
                  at,
               );
               return listing;
            },
         };
      },
      keep: async (made) => {
         const ofRow = { known: inputsHash, keptAs, made: made.inputsHash };
         if (part) {
            if (!moved) await keepInputsHash(environment, row, ofRow);
            return part.missing;
         }
         // What a catalog said of a table is kept, "it is not there" too.
         const { upstreamSchemas = {} } = contract();
         const missing = made.untyped
            .filter((table) => !(upstreamTableKey(table) in upstreamSchemas))
            .map(({ connectionName, table }) => ({
               connectionName,
               kind: "table" as const,
               asked: table,
               lacks: "types" as const,
               reason: "not_finished" as const,
            }));
         if (missing.length === 0 && skipped.length === 0 && !moved) {
            await keepInputsHash(environment, row, { ...ofRow, over: mark });
         }
         return missing;
      },
   };
}

/**
 * `read`, for a job that takes the package's extracts from its version's file. What a
 * file reads beside them on a managed connection, the contract holds under the name
 * that the bound connection gives it. That one is made by `scanned`, only if asked.
 */
function readBeside(
   { job }: RecordedExtracts,
   read: ReadOfJob,
   scanned: () => Promise<ReadOfJob>,
): ReadOfJob {
   const managed = new Set(job.queries.map(({ connection }) => connection));
   let bound: Promise<ReadOfJob> | undefined;
   return async (missing) => {
      const needsBound = missing.some(
         ({ kind, connection }) =>
            kind !== "connection" && managed.has(connection),
      );
      return needsBound
         ? (await (bound ??= scanned()))(missing)
         : read(missing);
   };
}

type ReadOfJob = NonNullable<VersionToMake["read"]>;
type JobInputs = VersionToMake["job"]["inputs"];

/** The SQL texts that `file` says were refused, but for those that the contract holds. */
function refusedIn(file: VersionFile | undefined, held: JobInputs): JobInputs {
   return (file?.refusedSql ?? [])
      .filter(
         ({ connection, sql }) =>
            !held.some(
               (input) =>
                  input.kind === "sql" &&
                  input.connection === connection &&
                  input.sql === sql,
            ),
      )
      .map((text) => ({
         kind: "sql",
         ...text,
         schema: null,
         refused: "it could not be read when the version was made",
      }));
}

/** A version whose file was made just now, over `contract` with `inputsHash`. */
export function madeVersion(
   environment: StartingEnvironment,
   row: Version,
   {
      contract,
      ...made
   }: Pick<VersionAtStart, "refusedBefore" | "isNamed" | "written"> & {
      contract: VersionContract;
      /** Of the row. Another capture may have kept its own first. */
      inputsHash: string;
   },
): VersionAtStart {
   const version = atStart(environment, "", row, {
      ...made,
      contract: () => contract,
      skipped: [],
   });
   return { ...version, written: made.written };
}

/** What a version's folder and row say of the job that makes its saves. */
export async function jobIn(
   { fileHashesOf }: StartingEnvironment,
   row: Version,
   where: { folder: string; directory: string },
) {
   const { declaresExtract, materialization, scope, ...of } =
      await versionFolder(where.folder);
   const files = fileHashesOf(row);
   const isVersion = row.versionId !== UNVERSIONED;
   return {
      declaresExtract,
      jobWith: ({
         readerStored,
         keepsUntyped,
      }: {
         readerStored: StoredTablesJob["extractReaderStored"];
         keepsUntyped: boolean;
      }) => ({
         ...where,
         ...of,
         storedTables: {
            materialization,
            versionScoped: scope === "version" && isVersion,
            extractReaderStored: readerStored,
            ...(isVersion && {
               version: { id: row.versionId, ...(files && { files }) },
            }),
            ...(keepsUntyped && { keepsUntyped: true as const }),
         } satisfies StoredTablesJob,
      }),
   };
}

type StoredTablesJob = NonNullable<VersionToMake["job"]["storedTables"]>;

const FILES_GONE =
   "Its files are not on this server and could not be fetched again. The server's log says why.";

export const filesGone = (cause: unknown): never => {
   throw new NotMadeError(FILES_GONE, { cause, triesAgain: true });
};

const cannotOpen = (what: string) =>
   `${what} cannot be opened now. It is tried again when the package is queried or reloaded.`;

/** Throws what a version's extracts, or its publisher.json, were refused for, as why it is not loaded. */
export const asNotMade =
   (folder: string) =>
   (error: unknown): never => {
      if (error instanceof PackageManifestError && error.about === "text") {
         const reason = callerVisibleText(error.message, folder);
         throw new NotMadeError(reason, { cause: error, isRefused: true });
      }
      if (!(error instanceof ExtractDeclarationsRefusedError)) {
         throw connectionAway(error);
      }
      const codes = [...new Set(error.findings.map(({ code }) => code))];
      const isOfConnections = areOfConnections(error.findings);
      throw new NotMadeError(callerVisibleText(error.message, folder), {
         cause: error,
         ...(isOfConnections ? { triesAgain: true } : { isRefused: true }),
         extracts: {
            findings: error.findings.map((each) => ({
               ...each,
               message: callerVisibleText(each.message, folder),
               ...(each.detail !== undefined && {
                  detail: callerVisibleText(each.detail, folder),
               }),
            })),
            forQueries: `An extract that the package declares is refused (${codes.sort().join(", ")}). ${
               isOfConnections
                  ? "The operator can cure it: GET /status gives the details."
                  : "Ask the package's author to publish a new version. The operator finds the details in GET /status."
            }`,
         },
      });
   };

function connectionAway(error: unknown): unknown {
   if (!(error instanceof ExtractConnectionAwayError)) return error;
   return new NotMadeError(
      cannotOpen(
         `Connection "${error.connectionName}", into which it extracts,`,
      ),
      { cause: error, triesAgain: true },
   );
}

/**
 * `version`, for a run. It takes the extracts from the version's file, which opens
 * nothing. A run writes into their databases, so one that does not open fails it.
 */
export const toRun = (version: VersionAtStart): VersionAtStart => ({
   ...version,
   toMake: async (file) => {
      const made = await version.toMake(file);
      const { connections } = version.environment.malloyConfig();
      const { queries = [] } = made.job.extracts ?? {};
      for (const name of new Set(queries.map(({ connection }) => connection))) {
         await connections.lookupConnection(name).catch((cause) => {
            throw connectionAway(
               new ExtractConnectionAwayError(name, { cause }),
            );
         });
      }
      return made;
   },
});

function contractToMakeWith(contract: () => VersionContract): VersionContract {
   try {
      return contract();
   } catch (cause) {
      const { reason } = contractUnread(
         whyUnusable(cause),
         "format_unsupported",
      );
      throw new NotMadeError(reason, { cause });
   }
}

function usableConnections({
   connections,
}: StartingEnvironment): Map<string, UsableConnection> {
   const usable = new Map<string, UsableConnection>();
   for (const connection of connections()) {
      const { name, type } = connection;
      const bigQueryProject = bigQueryDefaultProject(connection);
      if (name) {
         usable.set(name, {
            ...(type && { type }),
            ...(bigQueryProject !== undefined && { bigQueryProject }),
         });
      }
   }
   // The package's own shadows one of the environment by that name.
   return usable.set(PACKAGE_SANDBOX_CONNECTION, { type: "duckdb" });
}

/** The connections whose settings name the project of a table that is asked for without one. */
export function withProject(
   environment: StartingEnvironment,
): ReadonlyMap<string, ConnectionNow> {
   return new Map(
      [...usableConnections(environment)].flatMap(
         ([name, { type: connectionType, bigQueryProject }]) =>
            bigQueryProject === undefined
               ? []
               : [[name, { name, connectionType, bigQueryProject }] as const],
      ),
   );
}

/** Each connection that a version may use, those of its earlier contract `file` too. */
export function connectionsWith(
   environment: StartingEnvironment,
   file: VersionContract | undefined,
): VersionToMake["job"]["connections"] {
   const dialects = new Map([
      [PACKAGE_SANDBOX_CONNECTION, "duckdb"],
      ...dialectsOf(file),
   ]);
   const names = new Set([
      ...usableConnections(environment).keys(),
      ...dialects.keys(),
   ]);
   return [...names].sort().map((name) => {
      const dialect = dialects.get(name);
      // The job asks for one that it needs.
      return { name, ...(dialect !== undefined && { dialect }) };
   });
}

async function dialectOf(
   { connections, malloyConfig, waits }: StartingEnvironment,
   name: string,
): Promise<string | undefined> {
   if (name === PACKAGE_SANDBOX_CONNECTION) return "duckdb";
   // The contract names one that the environment no longer has.
   if (!connections().some((connection) => connection.name === name)) {
      return undefined;
   }
   try {
      const config = malloyConfig();
      const connection =
         (await connectionAsConfigured(config, name)) ??
         (await waits.ask(name, () =>
            config.connections.lookupConnection(name),
         ));
      return connection.dialectName;
   } catch (cause) {
      throw new NotMadeError(cannotOpen(`Connection "${name}"`), {
         cause,
         triesAgain: true,
      });
   }
}

/**
 * A contract that a release before 0.31.0 captured, and that held all the version's
 * compiles read, is whole: its text stays as it is and gets the hash. One at a
 * host's location is the host's: its version is worked out again at the next start,
 * which finds the saves. `over`: its mark when it was read. False: it is another now.
 *
 * One that has a hash, `known`, takes that of what was `made` in its place.
 */
export async function keepInputsHash(
   { environmentName, contracts }: StartingEnvironment,
   { environmentId, packageName, versionId, contentHash }: Version,
   {
      known,
      keptAs,
      made,
      over,
   }: Pick<KnownContract, "keptAs"> & {
      known: string | undefined;
      made: string;
      over?: string;
   },
): Promise<boolean> {
   const which = { environmentName, packageName, versionId };
   const key = [environmentId, packageName, versionId] as const;
   try {
      if (known !== undefined) {
         if (known === made) return true;
         logger.warn(
            "A version's models were compiled with other inputs than at its publish",
            which,
         );
         if (keptAs) {
            const change: InputsHashChange =
               "hash" in keptAs
                  ? { from: { ...keptAs, inputsHash: known }, to: made }
                  : {
                       from: keptAs,
                       to: withInputsHash(keptAs.requests, made),
                    };
            // Where it is another by now, the next start goes by that one.
            await contracts?.replaceInputsHash?.(...key, contentHash, change);
         }
         return true;
      }
      if (over !== (await contracts?.getContractMark?.(...key))) return false;
      const stored = await contracts?.getVersionContract(...key);
      if (!stored?.contract || stored.contractLocation !== null) return true;
      if (stored.contentHash !== contentHash) return false;
      const whole = {
         text: stored.contract,
         inputsHash: made,
         capturedAt: null,
      };
      const kept = await contracts?.keepWholeVersionContract?.(
         ...key,
         contentHash,
         whole,
         over,
      );
      return kept !== null;
   } catch (error) {
      // The next start works it out again, from the saves that are there.
      logger.warn("Could not keep what a version's models were compiled with", {
         ...which,
         error: errMessage(error),
      });
      return true;
   }
}
