// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one compile of a version that may read its databases: the load worker
 * compiles its files into saves, and the capture answers each schema it asks for.
 *
 * It writes no row. A version whose capture is whole gets its contract's text,
 * for the row's one write. Any other gets none, and says what is in the way. A
 * new publish that is not whole is refused.
 *
 * Reading may take half of the time a job has, all rounds together, and what was
 * not read by then is refused. So a database that does not answer costs the files
 * that read it, and not the job.
 */

import { redactSecrets } from "../../../redaction";
import { settings } from "../../../settings";
import {
   savesAnswerOf,
   type SavesJob,
   type WantedInput,
   type WholeSaves,
} from "./whole_saves";
import type { GivenInput } from "./given_schemas";
import { causeOfFile, causeOfInput, refusesEach } from "./publish_causes";
import { within } from "../../core/deadline";
import {
   type UpstreamSchemaReadings,
   upstreamTableKey,
} from "../../materialization/domain/upstream_schemas";
import { readKey } from "../../model/ir/column_reads";
import { requestsText } from "../../inputs/capture_requests";
import type { ReRootedView } from "../../extracts/extract_scan";
import type { FindingDraft } from "../../inputs/binding_check";
import {
   type Capture,
   contractFrom,
   contractText,
   type MissingInput,
   type NativeTypeReader,
   type RefusedInput,
   type TextReader,
} from "../../inputs/capture";
import {
   type InputContract,
   isPseudoColumn,
   type VersionContract,
} from "../../inputs/contract";
import type { ModelReads } from "../../inputs/model_reads";
import {
   type InputName,
   malloyColumns,
   type Reading,
   textReading,
   withListed,
} from "../../inputs/read_inputs";
import {
   inputRefused,
   throwIfBusy,
   NOT_FINISHED,
} from "../../inputs/missing_inputs";
import { isFailedRead } from "../../materialization/domain/types";
import { currentRelease } from "../../inputs/release";

/** What the capture needs of the package's extracts (`ExtractBinder`). */
interface BoundExtractTexts {
   boundFiles(): Promise<{ modelPath: string; sha256: string }[]>;
   viewsReRooted(): Promise<ReRootedView[]>;
   rerootedTexts(): Promise<ReadonlyMap<string, string>>;
}

interface SavesPool {
   makeSaves(request: {
      packagePath: string;
      job: unknown;
      read(missing: unknown): Promise<unknown>;
      background?: boolean;
   }): Promise<unknown>;
}

interface CaptureOf {
   /** Made with the package's connections, its extracts' targets bound. */
   capture: Capture;
   pool: SavesPool;
   /** `connections`: every one the version may use, with its dialect where the settings tell it. */
   job: Omit<SavesJob, "inputs" | "extracts">;
   /** Absent for a package that declares none. Its binder has `capture` in its environment. */
   extracts?: BoundExtractTexts;
   /** Nobody waits for it. */
   background?: boolean;
}

/** A publish is refused before its files compile: a text holds a credential. */
class HoldsCredentialError extends Error {
   constructor(readonly inputs: readonly RefusedInput[]) {
      super("A table path or an SQL text has a credential written into it.");
   }
}

/**
 * The saves of the files, over what `capture` holds and what it reads. Given a
 * capture over a version's contract and a job with a `trial`, it compiles edited
 * texts, which may read what the contract lacks. `ran` is the job that made them.
 */
export async function savesOver(
   { capture, pool, job, extracts, background }: CaptureOf,
   refuseCredentials = false,
): Promise<{ saves: WholeSaves; ran: SavesJob }> {
   let left = settings.get("packageLoad.jobTimeoutMs") / 2;
   const inTime = async <T>(read: (ms: number) => Promise<T>): Promise<T> => {
      const began = performance.now();
      const done = await read(left).finally(
         () => (left -= performance.now() - began),
      );
      const held = refuseCredentials ? capture.askedWithCredential : [];
      if (held.length > 0) throw new HoldsCredentialError(held);
      return done;
   };
   // Without them, a file that declares an extract has no save.
   const bound =
      extracts &&
      (await inTime((ms) =>
         within(
            Promise.all([
               extracts.boundFiles(),
               extracts.rerootedTexts(),
               extracts.viewsReRooted(),
            ]),
            ms,
            () => undefined,
         ),
      ));
   const read = (wanted: readonly WantedInput[]) =>
      inTime((ms) => capture.read(wanted, ms));
   const known = await read(capture.sqlKnown);
   const ran: SavesJob = {
      ...job,
      inputs: known.inputs,
      ...(bound && {
         extracts: {
            bound: bound[0],
            rewrites: [...bound[1]].map(([modelPath, source]) => ({
               modelPath,
               source,
            })),
            views: bound[2],
         },
      }),
   };
   let refusal: unknown;
   try {
      const saves = savesAnswerOf(
         await pool.makeSaves({
            packagePath: job.folder,
            job: ran,
            read: (missing) =>
               read(missing as WantedInput[]).catch((error) => {
                  refusal = error;
                  throw error;
               }),
            background,
         }),
      );
      return { saves, ran };
   } catch (error) {
      // The worker hands it back as plain text.
      throw refusal ?? error;
   }
}

/**
 * `inputs` with the types that `readings` holds for their tables. A start gives
 * the job the same ones, from the contract: they are in the version's key.
 */
const withTypes = (
   inputs: readonly GivenInput[],
   readings: UpstreamSchemaReadings,
): GivenInput[] =>
   inputs.map((input) => {
      if (input.kind !== "table") return input;
      const { types: _, ...untyped } = input;
      const types =
         readings[
            upstreamTableKey({
               connectionName: input.connection,
               table: input.schema?.tablePath ?? input.name,
            })
         ];
      return types ? { ...untyped, types } : untyped;
   });

/**
 * `saves`, its stored tables planned again over the types of their tables. The
 * first job names the tables that a plan asks for, so none has types in it. Every
 * file has its save by now, and nothing compiles. Where that plan asked for no
 * table's types, it stands: it looked none up, and none are in the version's key.
 */
async function plannedOver(
   { pool, background }: CaptureOf,
   { saves, ran }: { saves: WholeSaves; ran: SavesJob },
   readings: UpstreamSchemaReadings,
): Promise<WholeSaves> {
   if (!ran.storedTables) return saves;
   const typed = withTypes(saves.inputs, readings);
   if (saves.askedTables.length === 0) return { ...saves, inputs: typed };
   const { inputs, storedTables, askedTables, diagnostics, planMs } =
      savesAnswerOf(
         await pool.makeSaves({
            packagePath: ran.folder,
            job: {
               ...ran,
               inputs: typed,
               connections: saves.connections,
               plansOnly: true,
            } satisfies SavesJob,
            read: async () => ({ inputs: [], connections: [] }),
            background,
         }),
      );
   return {
      ...saves,
      inputs,
      storedTables,
      askedTables,
      diagnostics,
      planMs,
   };
}

/** One input as the capture read it, for the checks: it counts as one of them. */
interface CapturedReading {
   input: InputName;
   reading: Reading;
   /** Before the first read: what changed since then is not in it. */
   startedAt: Date;
}

export interface VersionCapture {
   /** What came of each file, and the inputs that `writeVersionFile` makes the keys of. */
   saves: WholeSaves;
   /**
    * The text of its contract, for the one write of it. Absent when it is not
    * whole: `missing` says why, or a file of `saves.made` that has no save.
    */
   contract?: string;
   /** All that it knows of its inputs, whole or not, and its text. */
   known: VersionContract;
   knownText: string;
   /** The contract file it was captured over held everything: that file, word for word, is the contract. */
   fileHeldAll: boolean;
   missing: readonly MissingInput[];
   /** What `capture_requests` keeps, as JSON. */
   requests: string;
   readings: readonly CapturedReading[];
   /** The job that makes the saves again, over all that was read: it asks for nothing. */
   again: SavesJob;
}

/**
 * Captures a version and makes its saves. A new publish is refused with the
 * findings, and then nothing of it is to be written: a credential in a text
 * refuses it before any file that reads the text compiles. A compile that did not
 * finish refuses it too. One whose database is busy is not judged: that throws, to
 * be tried again. A file whose text does not compile does not: it is in
 * `saves.made`, and leaves the version without a contract.
 *
 * A published version answers with no contract too, but for the files that have
 * no save. Where each of `missing` lacks its `types` alone, that is every file.
 */
export async function captureVersion(
   request: CaptureOf & {
      /** For a version published `before`, `typesBefore031`. */
      types: NativeTypeReader;
      /**
       * `now`: a new publish. `since`: on 0.31.0 or later, and captured only
       * now. `before`: on an earlier release, so no address of its stored
       * tables may move, and what cannot be read refuses nothing it answered.
       */
      published: "now" | "since" | "before";
      /** The hash of the file that `capture` is over, where the version's host named it. */
      namedFile?: string;
   },
): Promise<VersionCapture | RefusedCapture> {
   const { capture, types, published } = request;
   const isNewPublish = published === "now";
   const needsTypes = published !== "before";
   const job = plannedAs(request.job, needsTypes);
   const startedAt = new Date();
   let first: { saves: WholeSaves; ran: SavesJob };
   try {
      first = await savesOver({ ...request, job }, isNewPublish);
   } catch (error) {
      if (!(error instanceof HoldsCredentialError)) throw error;
      return { refused: error.inputs.map(inputRefused) };
   }
   const { saves } = first;
   const virtual = new Map<string, FindingDraft>();
   const readers = new Map<string, TextReader>();
   const columns: ModelReads["columns"] = [];
   for (const { path, reads } of saves.made) {
      if (!reads) continue;
      columns.push(...reads.columns);
      for (const source of reads.virtual) {
         const finding = virtualSourceRefused(path, source);
         virtual.set(finding.message, finding);
      }
      for (const [key, reader] of reads.texts) {
         const nearest = readers.get(key)?.distance ?? Infinity;
         if (reader.distance < nearest) readers.set(key, reader);
      }
   }
   const found = await capture.finish(
      columns,
      types,
      saves.askedTables.filter(({ ofExtract }) => !ofExtract),
      needsTypes,
   );
   const { inputs, nativeTypes, fileHeldAll, readNow } = found;
   const missing = found.missing.map((input) => {
      const { connectionName, kind, asked, unnamed } = input;
      const reader =
         unnamed && readers.get(readKey(connectionName, kind, asked));
      return reader ? { ...input, reader } : input;
   });
   // What Publisher itself refuses, it refuses of every publish (`captureNew`).
   if (isNewPublish && !isRefusedOutright({ saves, missing })) {
      throwIfBusy(missing);
      const others = [
         ...found.withCredential.map(inputRefused),
         ...connectionsRefused(saves),
         ...saves.made.flatMap(({ path, state }) =>
            state === "unsaved" ? [notCompiled(path)] : [],
         ),
         ...virtual.values(),
      ];
      const refused = [...missing.map(inputRefused), ...others];
      const files = filesByTable(saves);
      const withFiles = [
         ...missing.map((input) =>
            inputRefused({
               ...input,
               files: files.get(
                  readKey(input.connectionName, input.kind, input.asked),
               ),
            }),
         ),
         ...others,
      ];
      if (refused.length > 0) {
         return { refused, ...(files.size > 0 && { withFiles }) };
      }
   }
   const isWhole =
      missing.length === 0 && saves.made.every((f) => f.state === "saved");
   const contractOf = [
      { inputs, nativeTypes },
      currentRelease(),
      { needsTypes, over: capture.file },
   ] as const;
   const knownText = contractText(...contractOf);
   const planned = await plannedOver(request, first, nativeTypes);
   return {
      saves: planned,
      again: {
         ...first.ran,
         inputs: planned.inputs,
         connections: planned.connections,
      },
      ...(isWhole && !fileHeldAll ? { contract: knownText } : {}),
      known: contractFrom(...contractOf),
      knownText,
      fileHeldAll: isWhole && fileHeldAll,
      missing,
      requests: requestsText({
         ...(needsTypes ? { needsTypes: true } : {}),
         reads: capture.requests,
         rewritten: saves.rewritten,
         ...(request.namedFile === undefined
            ? {}
            : { over: request.namedFile }),
      }),
      readings: readNow.map((input) => ({
         ...readingOf(input, found.readings),
         startedAt,
      })),
   };
}

/**
 * Whether Publisher or the compiler refuses what the version reads, whatever a
 * database would answer: a text or a path that is not allowed, or a connection
 * that is not configured.
 */
export const isRefusedOutright = ({
   saves,
   missing,
}: Pick<VersionCapture, "saves" | "missing">): boolean =>
   [...missing.map(causeOfInput), ...saves.made.map(causeOfFile)].some(
      refusesEach,
   );

/** `job`, its stored tables planned as those of a version that `needsTypes` are. */
function plannedAs(
   { storedTables, ...job }: CaptureOf["job"],
   needsTypes: boolean,
): CaptureOf["job"] {
   if (!storedTables) return job;
   const { keepsUntyped: _, ...plan } = storedTables;
   return {
      ...job,
      storedTables: needsTypes ? plan : { ...plan, keepsUntyped: true },
   };
}

/** What the capture read of `input`, as a check would have it. */
function readingOf(
   input: InputContract,
   readings: UpstreamSchemaReadings,
): Pick<CapturedReading, "input" | "reading"> {
   const { connectionName, handle, selectStr } = input;
   const { dialect } = input.schema as { dialect: string };
   const columns = malloyColumns(
      input.schema,
      selectStr === undefined ? "table" : "sql",
   ).filter((c) => !isPseudoColumn(dialect, c.name));
   if (selectStr !== undefined) {
      const described = input.columns.flatMap(
         ({ name, nativeType, nativeText }) => {
            const type = nativeType ?? nativeText;
            return type === undefined ? [] : [{ name, nativeType: type }];
         },
      );
      return {
         input: { connectionName, kind: "sql", asked: selectStr },
         reading: textReading(dialect, columns, described),
      };
   }
   const listed = readings[upstreamTableKey({ connectionName, table: handle })];
   let reading: Reading = { columns };
   if (listed && "columns" in listed) {
      // One that stands in is not of now.
      if (!listed.standIn) {
         reading = { columns: withListed(columns, listed.columns) };
      }
   } else if (listed?.unread === "not_found" && !listed.refused) {
      reading = { columns, notInCatalog: true };
   } else if (
      listed?.detail !== undefined &&
      (listed.refused || !isFailedRead(listed.unread))
   ) {
      reading = { columns, refused: redactSecrets(listed.detail) };
   }
   return { input: { connectionName, kind: "table", asked: handle }, reading };
}

/** Why a new publish is refused. */
export interface RefusedCapture {
   refused: readonly FindingDraft[];
   /** The same, naming the files that read each missing table, where any does. */
   withFiles?: readonly FindingDraft[];
}

/** The files that name each table that could not be read, by its `readKey`. */
function filesByTable({ made }: WholeSaves): Map<string, string[]> {
   const files = new Map<string, string[]>();
   for (const { path, unreadTables = [] } of made) {
      const keys = unreadTables.map(({ connection, name }) =>
         readKey(connection, "table", name),
      );
      for (const key of new Set(keys)) {
         files.set(key, [...(files.get(key) ?? []), path].sort());
      }
   }
   return files;
}

/** Why files are refused for want of a connection's dialect: it did not open. */
function connectionsRefused({ made, connections }: WholeSaves): FindingDraft[] {
   const why = new Map(connections.map((c) => [c.name, c.refused]));
   const found = new Map<string, FindingDraft>();
   for (const file of made) {
      if (file.state !== "refused") continue;
      for (const { kind, connection } of file.inputs) {
         if (kind !== "connection") continue;
         const refused = why.get(connection);
         const finding =
            refused === undefined
               ? notCompiled(file.path)
               : connectionRefused(connection, refused);
         found.set(finding.message, finding);
      }
   }
   return [...found.values()];
}

/** The connections that refused files wait for: the files did not get as far as a table. */
export const connectionsLacked = (
   files: readonly (
      | { state: "refused"; inputs: readonly WantedInput[] }
      | { state: "saved" | "failed" | "unsaved" }
   )[],
): string[] =>
   files.flatMap((file) =>
      file.state === "refused"
         ? file.inputs.flatMap(({ kind, connection }) =>
              kind === "connection" ? connection : [],
           )
         : [],
   );

/** Those that are configured and did not open, with why. No credential is in it. */
export function connectionsNotOpened({
   made,
   connections,
}: WholeSaves): { connectionName: string; detail: string }[] {
   const lacked = connectionsLacked(made);
   return connections.flatMap(({ name, refused }) =>
      refused !== undefined && lacked.includes(name)
         ? { connectionName: name, detail: refused }
         : [],
   );
}

/** Its compile was cut short, and may not be its text's fault. */
const notCompiled = (path: string): FindingDraft =>
   ({
      scope: "model",
      cause: "origin",
      code: NOT_FINISHED.code,
      severity: "error",
      message: `The compile of model file ${path} did not finish.`,
      why: "A publish compiles every model file. Publish again.",
      location: { sourceName: path },
   }) as FindingDraft;

export const connectionRefused = (
   connection: string,
   why: string,
): FindingDraft =>
   ({
      scope: "package",
      cause: "connection",
      code: NOT_FINISHED.code,
      severity: "error",
      message: `Connection ${connection} could not be opened.`,
      why: `${NOT_FINISHED.why} ${why}`,
      detail: { connection },
   }) as FindingDraft;

const virtualSourceRefused = (path: string, source: string): FindingDraft =>
   ({
      scope: "source",
      cause: "model_text",
      code: "load-virtual-source",
      severity: "error",
      message: `Source ${source} in ${path} is a virtual source.`,
      why: "A virtual source names no table, so a publish has no columns to record. Name the table with `connection.table('…')`, and publish again.",
      location: { sourceName: source },
   }) as FindingDraft;
