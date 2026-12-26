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

import type { ModelDef, SQLSourceDef } from "@malloydata/malloy";
import { redactSecrets } from "../../../redaction";
import { settings } from "../../../settings";
import {
   savedModels,
   savesAnswerOf,
   type SavesJob,
   type WantedInput,
   type WholeSaves,
} from "./whole_saves";
import type { GivenInput } from "./given_schemas";
import { within } from "../../core/deadline";
import { namesExtractAddress } from "../../materialization/domain/extract_generation";
import {
   type UpstreamSchemaReadings,
   upstreamTableKey,
} from "../../materialization/domain/upstream_schemas";
import { readKey } from "../../model/ir/column_reads";
import { requestsText } from "../../inputs/capture_requests";
import type { FindingDraft } from "../../inputs/binding_check";
import {
   type Capture,
   contractText,
   malloyColumn,
   type MissingInput,
   type NativeTypeReader,
   type RefusedInput,
} from "../../inputs/capture";
import { type InputContract, isPseudoColumn } from "../../inputs/contract";
import {
   type InputName,
   type Reading,
   withListed,
} from "../../inputs/read_inputs";
import { currentRelease } from "../../inputs/release";

/** What the capture needs of the package's extracts (`ExtractBinder`). */
interface BoundExtractTexts {
   boundFiles(): Promise<{ modelPath: string; sha256: string }[]>;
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
            Promise.all([extracts.boundFiles(), extracts.rerootedTexts()]),
            ms,
            () => undefined,
         ),
      ));
   const read = (wanted: readonly WantedInput[]) =>
      inTime((ms) => capture.read(wanted, ms));
   const known = await read(capture.sqlInFile);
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
 * file has its save by now, and nothing compiles.
 */
async function plannedOver(
   { pool, background }: CaptureOf,
   { saves, ran }: { saves: WholeSaves; ran: SavesJob },
   readings: UpstreamSchemaReadings,
): Promise<WholeSaves> {
   if (!ran.storedTables) return saves;
   const { inputs, storedTables, askedTables, diagnostics } = savesAnswerOf(
      await pool.makeSaves({
         packagePath: ran.folder,
         job: {
            ...ran,
            inputs: withTypes(saves.inputs, readings),
            connections: saves.connections,
         } satisfies SavesJob,
         read: async () => ({ inputs: [], connections: [] }),
         background,
      }),
   );
   return { ...saves, inputs, storedTables, askedTables, diagnostics };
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
   /** The contract file it was captured over held everything: that file, word for word, is the contract. */
   fileHeldAll: boolean;
   missing: readonly MissingInput[];
   /** What `capture_requests` keeps, as JSON. */
   requests: string;
   readings: readonly CapturedReading[];
}

/**
 * Captures a version and makes its saves. A new publish is refused with the
 * findings, and then nothing of it is to be written: a credential in a text
 * refuses it before any file that reads the text compiles. A compile that did not
 * finish refuses it too. A file whose text does not compile does not: it is in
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
): Promise<VersionCapture | { refused: FindingDraft[] }> {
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
   const models = async function* (): AsyncGenerator<ModelDef> {
      for await (const { path, model } of savedModels(
         job.directory,
         saves.made,
      )) {
         if (isNewPublish) {
            for (const source of noteTexts(path, model, readers)) {
               const finding = virtualSourceRefused(path, source);
               virtual.set(finding.message, finding);
            }
         }
         yield model;
      }
   };
   const found = await capture.finish(
      models(),
      types,
      // No build writes an extract's address, so it has no types.
      saves.askedTables.filter(({ table }) => !namesExtractAddress(table)),
      needsTypes,
   );
   const { inputs, nativeTypes, missing, fileHeldAll, readNow } = found;
   if (isNewPublish) {
      const refused = [
         ...missing.map((input) =>
            input.unnamed
               ? unnamedColumns(input, input.unnamed, readers)
               : inputRefused(input),
         ),
         ...found.withCredential.map(inputRefused),
         ...connectionsRefused(saves),
         ...saves.made.flatMap(({ path, state }) =>
            state === "unsaved" ? [notCompiled(path)] : [],
         ),
         ...virtual.values(),
      ];
      if (refused.length > 0) return { refused };
   }
   const isWhole =
      missing.length === 0 && saves.made.every((f) => f.state === "saved");
   return {
      saves: await plannedOver(request, first, nativeTypes),
      ...(isWhole && !fileHeldAll
         ? {
              contract: contractText(
                 { inputs, nativeTypes },
                 currentRelease(),
                 { needsTypes, over: capture.file },
              ),
           }
         : {}),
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
      readings: readNow.flatMap((input) => {
         const reading = readingOf(input, found.readings);
         return reading ? [{ ...reading, startedAt }] : [];
      }),
   };
}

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
): Pick<CapturedReading, "input" | "reading"> | undefined {
   const { connectionName, handle, selectStr } = input;
   if (selectStr !== undefined) {
      const columns = input.columns.flatMap(
         ({ name, nativeType, nativeText }) => {
            const type = nativeType ?? nativeText;
            return type === undefined ? [] : [{ name, nativeType: type }];
         },
      );
      // Its database describes no text, so no check reads it.
      if (columns.length < input.columns.length) return undefined;
      return {
         input: { connectionName, kind: "sql", asked: selectStr },
         reading: { columns },
      };
   }
   const { fields, dialect } = input.schema as {
      fields: Parameters<typeof malloyColumn>[0][];
      dialect: string;
   };
   const columns = fields
      .map(malloyColumn)
      .filter((c) => !isPseudoColumn(dialect, c.name));
   const listed = readings[upstreamTableKey({ connectionName, table: handle })];
   let reading: Reading = { columns };
   if (listed && "columns" in listed) {
      reading = { columns: withListed(columns, listed.columns) };
   } else if (listed?.unread === "not_found" && !listed.refused) {
      reading = { columns, notInCatalog: true };
   } else if (listed?.detail !== undefined) {
      reading = { columns, unread: redactSecrets(listed.detail) };
   }
   return { input: { connectionName, kind: "table", asked: handle }, reading };
}

/** A definition that reads an SQL text. */
interface TextReader {
   path: string;
   kind: "source" | "query";
   name: string;
   /** The lower, the nearer it is to where the text is written. */
   distance: number;
}

/**
 * The sources of `model`, of the file `path`, that read an author's `virtual()`,
 * which names no table. For each SQL text that the model reads, `readers` gets
 * the definition that is nearest to it, by {@link readKey}: one of this file
 * before an imported one, and one over the text itself before one that joins it
 * or is built on another.
 */
function noteTexts(
   path: string,
   model: ModelDef,
   readers: Map<string, TextReader>,
): string[] {
   const virtual = new Set<string>();
   for (const [name, def] of Object.entries(model.contents)) {
      const { location, ...of } = def as {
         location?: { url: string };
         extends?: unknown;
         referenceID?: unknown;
      };
      const url = location?.url;
      const isDerived = (of.extends ?? of.referenceID) !== undefined;
      const isImported = !url?.endsWith(`/${path}`);
      const seen = new Set<unknown>();
      const visit = (value: unknown, isNested: boolean): void => {
         if (typeof value !== "object" || value === null || seen.has(value)) {
            return;
         }
         seen.add(value);
         const { type, connection, selectStr } = value as Partial<SQLSourceDef>;
         if ((type as string) === "virtual") virtual.add(name);
         if (type === "sql_select" && connection && selectStr) {
            const key = readKey(connection, "sql", selectStr);
            const distance =
               (isImported ? 2 : 0) + (isNested || isDerived ? 1 : 0);
            if (distance < (readers.get(key)?.distance ?? Infinity)) {
               const kind = def.type === "query" ? "query" : "source";
               readers.set(key, { path, kind, name, distance });
            }
         }
         for (const child of Object.values(value)) visit(child, true);
      };
      visit(def, false);
   }
   return [...virtual];
}

const REFUSED: Record<
   RefusedInput["reason"],
   { code: string; said: string; why: string }
> = {
   table_unreadable: {
      code: "load-table-missing",
      said: "is gone or could not be read",
      why: "A publish records the columns of every table it reads. Restore the table, or let the connection's login read it, and publish again.",
   },
   sql_refused: {
      code: "load-sql-refused",
      said: "was refused by its database",
      why: "A publish records the columns of every SQL text it reads. Change the text, and publish again.",
   },
   not_finished: {
      code: "load-check-incomplete",
      said: "could not be read in full",
      why: "A publish records the columns of everything it reads, and the database did not give them this time. Publish again.",
   },
};

/** Why an input refuses a new publish: for its author, with credentials masked. */
function inputRefused({
   connectionName,
   kind,
   asked,
   reason,
   detail,
}: RefusedInput): FindingDraft {
   const { code, said, why } = REFUSED[reason];
   const table = redactSecrets(asked, "operator");
   return {
      scope: "package",
      cause: "origin",
      code,
      severity: "error",
      message: `${kind === "table" ? `Table ${JSON.stringify(table)}` : "An SQL text"} on connection ${connectionName} ${said}.`,
      why: detail === undefined ? why : `${why} ${detail}`,
      detail: {
         connection: connectionName,
         ...(kind === "table" ? { table } : {}),
      },
   } as FindingDraft;
}

/** Why an SQL text with output columns that have no name of their own refuses a new publish. */
function unnamedColumns(
   { connectionName: connection, asked }: RefusedInput,
   columns: NonNullable<RefusedInput["unnamed"]>,
   readers: ReadonlyMap<string, TextReader>,
): FindingDraft {
   const reader = readers.get(readKey(connection, "sql", asked));
   const said = columns.map(({ position, readAs }) =>
      readAs === undefined
         ? String(position)
         : `${position} (read as ${JSON.stringify(redactSecrets(readAs))})`,
   );
   const where = reader
      ? ` that ${reader.kind} ${reader.name} in ${reader.path} reads`
      : "";
   const [some, lack] =
      columns.length === 1
         ? ["Output column", "has no name of its own"]
         : ["Output columns", "have no names of their own"];
   return {
      scope: "source",
      cause: "model_text",
      code: REFUSED.sql_refused.code,
      severity: "error",
      message: `${some} ${said.join(", ")} of the SQL text${where} on connection ${connection} ${lack}.`,
      why: "Publisher finds each output column again by its name. Add `AS <name>` to the expression in the SQL text, and publish again.",
      ...(reader ? { location: { sourceName: reader.name } } : {}),
      detail: { connection },
   } as FindingDraft;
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

/** Its compile was cut short, and may not be its text's fault. */
const notCompiled = (path: string): FindingDraft =>
   ({
      scope: "model",
      cause: "origin",
      code: REFUSED.not_finished.code,
      severity: "error",
      message: `The compile of model file ${path} did not finish.`,
      why: "A publish compiles every model file. Publish again.",
      location: { sourceName: path },
   }) as FindingDraft;

const connectionRefused = (connection: string, why: string): FindingDraft =>
   ({
      scope: "package",
      cause: "connection",
      code: REFUSED.not_finished.code,
      severity: "error",
      message: `Connection ${connection} could not be opened.`,
      why: `${REFUSED.not_finished.why} ${why}`,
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
