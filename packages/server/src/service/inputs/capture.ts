// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a version's compiles read, recorded as they read it.
 *
 * Every compile of the version runs over one capture's {@link Capture.source}.
 * The first time one asks for a table or a `.sql()` output, the capture reads
 * its schema from the database and stores it in the form a contract holds. All
 * compiles, the first one too, are answered from the stored form: so what they
 * compiled against is what the contract says, and a table is an input if and
 * only if a compile asked for it.
 *
 * {@link Capture.finish} then reads the database's own type of each column,
 * takes the watched ones from the compiled models (watched_columns.ts), and
 * says what is missing. Nothing missing: the capture is whole, and its inputs
 * may be written as the version's contract. Equal tables give equal inputs, so
 * no time is among them.
 *
 * A version that already has a contract file of a 0.30.x server is captured
 * over it: a compile is answered from the file where it holds the read, and
 * only what it lacks is read. When it lacks nothing, the file is the whole
 * contract as it is.
 *
 * The files compile on the load worker, which asks for schemas through
 * {@link Capture.read}. An extract's own query compiles on this thread, over
 * {@link Capture.answered}. An extract's target is not an input: its columns
 * are those its query gives, whatever was built.
 */

import { AsyncLocalStorage } from "node:async_hooks";
import { trackBackgroundWork } from "../core/background_work";
import type {
   Connection,
   InfoConnection,
   ModelDef,
   SQLSourceDef,
   TableSourceDef,
} from "@malloydata/malloy";
import { databaseBusyMarker } from "../../errors";
import { logger } from "../../logger";
import { packageLoadTimes } from "../../package_load_metrics";
import { redactSecrets } from "../../redaction";
import { isMaybeHidden } from "../../relation_errors";
import { isTransientDatabaseMessage } from "../../transient_database_errors";
import { canonicalJson } from "../address/digest";
import { underBigQueryProject } from "../connections/connection_type";
import { within } from "../core/deadline";
import { savedTargetPath } from "../core/saved_target";
import { ConnectionsEndedError } from "../core/unless_aborted";
import {
   copiedTargetSchema,
   predictedTargetSchema,
   targetSchemaOfJob,
} from "../extracts/extract_binding";
import { extractTargetTableOf } from "../extracts/extract_scan";
import { runBounded } from "../materialization/domain/bounded_pool";
import { columnNamed } from "../materialization/domain/column_diff";
import { isFailedRead } from "../materialization/domain/types";
import {
   type UpstreamSchemaReadings,
   type UpstreamTable,
   upstreamTableKey,
} from "../materialization/domain/upstream_schemas";
import type { OwnQueryCompiled } from "../extracts/own_query";
import { inputKey, readKey } from "../model/ir/column_reads";
import { hasCredential, INSTEAD_OF_CREDENTIAL } from "./embedded_credential";
import {
   asDuckdb1Named,
   CONTRACT_FORMAT_VERSION,
   type ContractColumn,
   contractColumnOf,
   type ContractRelease,
   dialectsOf,
   type InputContract,
   listedDialects,
   type VersionContract,
} from "./contract";
import { heldByContract } from "./contract_config";
import {
   defShape,
   rawTypeRefusal,
   schemaRefusal,
   takeUnnamedTypes,
} from "./schema_shape";
import { withSchemaReads } from "./schema_reader";
import {
   type CapturedRead,
   type HeldSchemas,
   type OnMiss,
   schemaAnswers,
   SchemaSource,
} from "./schema_source";
import {
   columnsOfModel,
   type ModelColumns,
   watchedColumns,
} from "./watched_columns";

/** What a compile in the load worker asks for (`compile/saves/`, which imports this directory). */
type WantedInput = { connection: string } & (
   | {
        kind: "table";
        dialect: string;
        name: string;
        /** Of an extract's target: its query, which the job compiled. */
        compiled?: OwnQueryCompiled;
     }
   | { kind: "sql"; dialect: string; sql: string }
   /** Its dialect. */
   | { kind: "connection" }
);

type Given<Schema> = { schema: Schema } | { schema: null; refused: string };
type GivenInput = { connection: string; dialect: string } & (
   | ({ kind: "table"; name: string } & Given<TableSourceDef>)
   | ({ kind: "sql"; sql: string } & Given<SQLSourceDef>)
);
interface GivenConnection {
   name: string;
   dialect?: string;
   refused?: string;
}
interface ReadInputs {
   inputs: GivenInput[];
   connections: GivenConnection[];
}

/** One column, with its type as the database writes it. */
interface NativeColumn {
   name: string;
   nativeType: string;
}

/**
 * The database's own types of a `.sql()` output: its columns; `unsupported`,
 * where the database has no describe that runs nothing; or why it failed for
 * now.
 */
export type OutputTypes =
   /** `unnamed`: where the columns that have no name stand, from 1. No model reads one. */
   | { columns: NativeColumn[]; unnamed?: readonly number[] }
   | { unsupported: true }
   /** `unopened`: the connection itself did not open, so nothing was asked. */
   | { failed: string; unopened?: true };

/** Reads the types that a schema for Malloy does not carry. */
export interface NativeTypeReader {
   /** Each table's reading, by `upstreamTableKey`: read now, never an earlier one. */
   tables(tables: UpstreamTable[]): Promise<UpstreamSchemaReadings>;
   output(connectionName: string, selectStr: string): Promise<OutputTypes>;
}

/** Whether the database had no room, or was not reached, so that a later read may be answered. */
export const isForNow = (why: string): boolean =>
   databaseBusyMarker(why) !== undefined || isTransientDatabaseMessage(why);

/** Why an input keeps its capture from being whole. */
type MissingReason = "table_unreadable" | "sql_refused" | "not_finished";

/** An input that a new publish is refused for. */
export interface RefusedInput {
   connectionName: string;
   kind: "table" | "sql";
   /**
    * The table's path as asked for, or the SQL text. Neither goes into an
    * answer or a log line as it is.
    */
   asked: string;
   reason: MissingReason;
   /** What the database said, with no credential; it may name what a caller may not see. */
   detail?: string;
   /** With `sql_refused`: the output columns that have no name of their own. */
   unnamed?: readonly UnnamedColumn[];
   /** With `unnamed`: the definition that reads the text, where one is known. */
   reader?: TextReader;
   /**
    * Of a table: the model files that name it. Set only for a new publish, whose
    * answer is for its author.
    */
   files?: readonly string[];
   /** Publisher itself does not allow it, whatever its database would answer. */
   isForbidden?: true;
   /** A credential is written into its path or its text. */
   holdsCredential?: true;
}

/** A definition that reads an SQL text. */
export interface TextReader {
   path: string;
   kind: "source" | "query";
   name: string;
   /** The lower, the nearer it is to where the text is written. */
   distance: number;
}

/** An output column of a `.sql()` text that no check could find by a name. */
interface UnnamedColumn {
   /** From 1. */
   position: number;
   /** What the model reads it as, where it reads it. */
   readAs?: string;
}

/** An input that could not be read in full. */
export interface MissingInput extends RefusedInput {
   /**
    * `schema`: no file that reads it compiles, or its extract has no known
    * target. `types`: its files compile and answer, and only what is stored over
    * it cannot be judged.
    */
   lacks: "schema" | "types";
   /** An extract of the version writes it, and its query gave no columns. */
   isExtractTarget?: true;
}

interface CaptureResult {
   /**
    * The inputs whose schemas were read, in a fixed order. One of `missing` that
    * lacks its `types` is here too, with Malloy's types where the database's are
    * not known.
    */
   inputs: InputContract[];
   /** The readings of tables' types that the contract keeps. */
   nativeTypes: UpstreamSchemaReadings;
   /** These, and every other reading that was made now. */
   readings: UpstreamSchemaReadings;
   /** Empty when the capture is whole. */
   missing: MissingInput[];
   /**
    * Those of `inputs` whose path or text has a credential written into it:
    * a new publish is refused for them. A published version is not.
    */
   withCredential: RefusedInput[];
   /** Those of `inputs` that this capture read: every other is as the file has it. */
   readNow: InputContract[];
   /** Whether the file captured over held all of it: it stays as it is. */
   fileHeldAll: boolean;
}

/** One thing the compiles asked for, with no schema: what `capture_requests` keeps. */
export interface CaptureRequest {
   connectionName: string;
   kind: "table" | "sql";
   asked: string;
   /** The table's path or the SQL's name in the answer, where that is another. */
   answeredAs?: string;
   /** The target of an extract of this version: no input. */
   extractTarget?: true;
}

/**
 * The text of a whole capture's contract, which 0.30.x reads too. Equal
 * inputs, read by one release, give equal bytes: the time is not in it.
 */
export const contractText = (...of: Parameters<typeof contractFrom>): string =>
   canonicalJson(contractFrom(...of));

/** What a capture knows as a contract, whole or not. */
export function contractFrom(
   { inputs, nativeTypes }: Pick<CaptureResult, "inputs" | "nativeTypes">,
   capturedBy: ContractRelease,
   {
      needsTypes,
      over,
      dialects = new Map(),
   }: {
      /** Published on this release or a later one (`VersionContract.needsTypes`). */
      needsTypes?: boolean;
      /**
       * The file it was captured over. What reads the contract judges the
       * inputs by the release that captured it, so it stays that file's: an
       * input read only now is then judged less strictly, never more.
       */
      over?: VersionContract;
      /** Of each connection that the files name. What `over` and the inputs say stands. */
      dialects?: ReadonlyMap<string, string>;
   } = {},
): VersionContract {
   const held = dialectsOf({ connections: over?.connections, inputs });
   return {
      ...(over ?? {
         formatVersion: CONTRACT_FORMAT_VERSION,
         capturedAt: "",
         capturedBy,
      }),
      inputs,
      connections: listedDialects(new Map([...dialects, ...held])),
      upstreamSchemas: nativeTypes,
      ...(needsTypes
         ? { needsTypes: true as const, holdsExtractInputs: true as const }
         : {}),
   };
}

/** One table or SQL text a compile asked for; no answer while it is being read. */
interface Asked {
   connectionName: string;
   kind: "table" | "sql";
   asked: string;
   dialect: string;
   answer?:
      | { schema: TableSourceDef | SQLSourceDef }
      /** `unfinished`: it was not the database that refused it. */
      | { refused: string; unfinished?: true; isForbidden?: true };
}

/** How many schemas are read at once. */
const READS = 8;

/** For each connection, by its name. */
interface ReadLimits {
   readMs(connectionName: string): number;
   /** The database answered a read. */
   answeredRead(connectionName: string): void;
   /**
    * A read was given up after `hadMs`. The capture began to read at `since`, and
    * all its reads together had `ofMs`.
    */
   leftUnanswered(
      connectionName: string,
      givenUp: { since: number; hadMs: number; ofMs: number },
   ): void;
}

const NOT_IN_TIME = "It was not read in time.";

const HOLDS_CREDENTIAL = `It has a password or a signed link written into it. ${INSTEAD_OF_CREDENTIAL}`;

const ANOTHER_KIND =
   "Its connection is another kind of database now than the contract says.";

const BECAME_ANOTHER_KIND =
   "Its connection became another kind of database while the version's inputs were read.";

const LEFT =
   "Its connection names another project now than the one that the contract's tables are in. Set the project back, or publish a new version.";

const AFTER_FINISH =
   "This version's capture is finished, and no compile of it asked for this before.";

/** Under the name as declared: the target has another address in each package. */
const targetForm = (
   { name }: InfoConnection,
   path: string,
   schema: TableSourceDef,
) =>
   storedForm(
      {
         ...schema,
         tablePath: savedTargetPath(extractTargetTableOf(name, path)!),
      },
      "table",
   );

export class Capture {
   /** What every compile of the version reads its schemas from. */
   readonly source: SchemaSource;
   /** What no file held, by `readKey`. */
   readonly #asked = new Map<string, Asked>();
   /** The contract file that it captures over. */
   readonly file: VersionContract | undefined;
   readonly #lookup: (name?: string) => Promise<InfoConnection>;
   readonly #held: (connection: InfoConnection) => HeldSchemas;
   readonly #onMiss: OnMiss = { capture: (read) => this.#store(read) };
   /** The extract targets asked for, by `readKey`; with why one has no columns. */
   readonly #targets = new Map<string, Asked & { error?: string }>();
   /** The models that the extracts' own queries compiled in. */
   readonly #ofExtracts: ModelDef[] = [];
   /** The SQL texts that those queries read. */
   readonly #sqlOfExtracts = new Set<string>();
   /** The connections that it logged as not opened. */
   readonly #notOpened = new Set<string>();
   /** Of the extract target whose query compiles: whether a read of it got no answer. */
   readonly #ofTarget = new AsyncLocalStorage<{ isUnanswered: boolean }>();
   #finished = false;
   /** When its first read began. */
   #since: number | undefined;
   /** What was asked of the databases, failed ones too: a table or an SQL text each. */
   readonly asks = { schemas: 0, types: 0 };
   /** Of the load it is made in: the worker asks from outside that load. */
   readonly #times = packageLoadTimes();

   /**
    * `lookup` finds each connection a compile names, or throws for one it does
    * not know. `file` is the contract that a 0.30.x server captured for the
    * same content, with the inputs that decoded.
    */
   constructor(
      lookup: (name?: string) => Promise<InfoConnection>,
      file?: VersionContract,
      private readonly limits?: ReadLimits,
      /**
       * An extract's target whose origin does not answer has the columns of the copy
       * that is bound. For a run: no contract holds them.
       */
      private readonly takesCopies = false,
      /** Where `file` is known to be read, as for `ContractSchemas`. */
      readAt?: Parameters<typeof heldByContract>[1],
      /** Those on which no table is read that is asked for without its project. */
      left: ReadonlySet<string> = new Set(),
   ) {
      this.file = file;
      const inFile = file && heldByContract(file, readAt);
      const inContract = dialectsOf(file);
      const dialects = new Map(inContract);
      this.#lookup = lookup;
      this.#held = (connection) => {
         const held = inFile?.(connection);
         const { name, dialectName } = connection;
         // One connection has one dialect in a contract, so nothing of another is added.
         const dialect = dialects.get(name) ?? dialectName;
         dialects.set(name, dialect);
         const isAnotherKind = dialect !== dialectName;
         const answer = <S extends TableSourceDef | SQLSourceDef>(
            kind: "table" | "sql",
            asked: string,
            unread?: { refused: string; unfinished?: true },
         ) =>
            this.#answer<S>(
               connection,
               kind,
               asked,
               isAnotherKind
                  ? {
                       refused: inContract.has(name)
                          ? ANOTHER_KIND
                          : BECAME_ANOTHER_KIND,
                       unfinished: true,
                    }
                  : unread,
            );
         return {
            table: (path) => {
               const found = held?.table(path);
               if (found && !("unfinished" in found)) return found;
               const isLeft =
                  left.has(name) &&
                  underBigQueryProject("p", path) !== undefined;
               const unread = isLeft
                  ? { refused: LEFT, unfinished: true as const }
                  : found;
               return answer<TableSourceDef>("table", path, unread);
            },
            sql: async (text) =>
               (await held?.sql(text)) ?? answer<SQLSourceDef>("sql", text),
         };
      };
      this.source = new SchemaSource(lookup, this.#held, this.#onMiss);
   }

   /**
    * The schemas of `wanted`, for the job that compiles the files: read from the
    * database and stored, or as stored already. It ends after `ms`: what was not
    * read by then is refused, and an answer that comes later is not taken.
    */
   read(wanted: readonly WantedInput[], ms: number): Promise<ReadInputs> {
      const read = () => this.#readAll(wanted, ms);
      return this.#times?.fetch(read) ?? read();
   }

   async #readAll(
      wanted: readonly WantedInput[],
      ms: number,
   ): Promise<ReadInputs> {
      const since = (this.#since ??= Date.now());
      const until = Date.now() + ms;
      const inputs: GivenInput[] = [];
      const connections: GivenConnection[] = [];
      const found = await runBounded(
         wanted.map((input) => async () => {
            const left = Math.min(
               until - Date.now(),
               this.limits?.readMs(input.connection) ?? Infinity,
            );
            const read =
               left > 0
                  ? await within(
                       // One that is given up runs on until the database answers.
                       trackBackgroundWork(() => this.#read(input)),
                       left,
                       () =>
                          this.limits?.leftUnanswered(input.connection, {
                             since,
                             hadMs: left,
                             ofMs: ms,
                          }),
                    )
                  : undefined;
            return (
               read ??
               (await this.#copied(input)) ??
               this.#unread(input, NOT_IN_TIME)
            );
         }),
         READS,
      );
      wanted.forEach((input, i) => {
         const read = found[i];
         if (input.kind === "connection") {
            connections.push({
               name: input.connection,
               ...("dialect" in read
                  ? { dialect: read.dialect }
                  : { refused: (read as { refused: string }).refused }),
            });
         } else {
            inputs.push({
               ...input,
               ...("schema" in read ? read : { schema: null, ...read }),
            } as GivenInput);
         }
      });
      return { inputs, connections };
   }

   /** One of {@link read}. It does not throw. */
   async #read(
      input: WantedInput,
   ): Promise<
      | { dialect: string }
      | { schema: TableSourceDef | SQLSourceDef }
      | { refused: string }
   > {
      let connection: InfoConnection;
      try {
         connection = await this.#lookup(input.connection);
      } catch (error) {
         const read = this.#unread(input, messageOf(error));
         // One that a stopped load left says nothing of the connection.
         if (
            !(error instanceof ConnectionsEndedError) &&
            !this.#notOpened.has(input.connection)
         ) {
            this.#notOpened.add(input.connection);
            logger.warn("A connection that a package reads cannot be opened", {
               connectionName: input.connection,
               reason: read.refused,
            });
         }
         return read;
      }
      if (input.kind === "connection") {
         return { dialect: connection.dialectName };
      }
      const { tables, sql } = schemaAnswers(
         connection,
         this.#held(connection),
         this.#onMiss,
      );
      if (input.kind === "sql") {
         const read = await sql(
            { connection: input.connection, selectStr: input.sql },
            {},
         );
         return read.structDef
            ? { schema: read.structDef }
            : { refused: redactSecrets(read.error) };
      }
      const target = await this.#target(
         connection,
         input.name,
         () => targetSchemaOfJob(connection, input.name, input.compiled),
         input.compiled !== undefined && "isUnread" in input.compiled,
      );
      if (target) {
         return "error" in target
            ? { refused: redactSecrets(target.error) }
            : targetForm(connection, input.name, target.schema);
      }
      // A schema is named by its key, and Malloy's own key is this one.
      const key = `${input.connection}:${input.name}`;
      const { schemas, errors } = await tables({ [key]: input.name }, {});
      return schemas[key]
         ? { schema: schemas[key] }
         : { refused: redactSecrets(errors[key]) };
   }

   /** Notes that `input` was not read, and answers so. */
   #unread(input: WantedInput, why: string): { refused: string } {
      const refused = redactSecrets(why);
      if (input.kind !== "connection" && !this.#finished) {
         const asked = input.kind === "table" ? input.name : input.sql;
         const { connection: connectionName, kind, dialect } = input;
         this.#asked.set(readKey(connectionName, kind, asked), {
            connectionName,
            kind,
            asked,
            dialect,
            answer: { refused, unfinished: true },
         });
      }
      return { refused };
   }

   /** For a run: the columns of the copy of the extract that writes `path`. */
   async #copyOf(connection: InfoConnection, path: string) {
      return this.takesCopies
         ? copiedTargetSchema(connection, path)
         : undefined;
   }

   /** {@link #copyOf} of `input`, whose origin did not answer in time. */
   async #copied(input: WantedInput) {
      if (!this.takesCopies || input.kind !== "table") return undefined;
      const connection = await this.#lookup(input.connection).catch(
         () => undefined,
      );
      const copy = connection && (await this.#copyOf(connection, input.name));
      return copy && targetForm(connection, input.name, copy.schema);
   }

   /** Notes that what the target's query reads could not be read. */
   #unanswered(): void {
      const of = this.#ofTarget.getStore();
      if (of) of.isUnanswered = true;
   }

   /** `read`, which a target's read may start for others: what it lacks is not that target's. */
   ofNoTarget<T>(read: () => T): T {
      return this.#ofTarget.exit(read);
   }

   /** What `path` gives when an extract of the version writes it. */
   async #target(
      connection: InfoConnection,
      path: string,
      /** By default its query compiles here, as the texts written for the files need. */
      columns = () => predictedTargetSchema(connection, path),
      isUnanswered = false,
   ) {
      const of = { isUnanswered };
      const target = await this.#ofTarget.run(of, columns);
      if (target && "error" in target && of.isUnanswered) {
         const copied = await this.#copyOf(connection, path);
         if (copied) return copied;
         // Nor has the target of the extract that reads this one.
         this.#unanswered();
      }
      if (target && !this.#finished) {
         const { name: connectionName, dialectName: dialect } = connection;
         this.#targets.set(readKey(connectionName, "table", path), {
            connectionName,
            kind: "table",
            asked: path,
            dialect,
            ...("error" in target ? { error: target.error } : {}),
         });
      }
      return target;
   }

   /**
    * `connection`, its schema reads taken in here: what an extract's own query
    * compiles over (`ExtractEnvironment.capture`), and with it what the extract
    * copies.
    */
   answered(connection: Connection): Connection {
      const answers = schemaAnswers(
         connection,
         this.#held(connection),
         this.#onMiss,
      );
      return withSchemaReads(connection, {
         sql: async (sentence, options) => {
            this.#sqlOfExtracts.add(
               readKey(connection.name, "sql", sentence.selectStr),
            );
            const read = await answers.sql(sentence, options);
            if (!read.structDef) this.#unanswered();
            return read;
         },
         tables: async (tables, options) => {
            const schemas: Record<string, TableSourceDef> = {};
            const errors: Record<string, string> = {};
            const others: Record<string, string> = {};
            for (const [key, path] of Object.entries(tables)) {
               // At its address, since this query's SQL runs.
               const target = await this.#target(connection, path);
               if (!target) others[key] = path;
               else if ("error" in target) errors[key] = target.error;
               else schemas[key] = target.schema;
            }
            const read = await answers.tables(others, options);
            if (Object.keys(read.errors).length > 0) this.#unanswered();
            return {
               schemas: { ...schemas, ...read.schemas },
               errors: { ...errors, ...read.errors },
            };
         },
      });
   }

   /** A model that an extract's own query compiled in. */
   compiled(model: ModelDef): void {
      this.#ofExtracts.push(model);
   }

   /**
    * The SQL texts known before the job, for {@link read}: the file's, and those of
    * the extracts' own queries. Every SQL text of the contract is in every key, so the
    * job has them all from its start, as one that is made from the contract alone does.
    * One that was refused is in no contract.
    */
   get sqlKnown(): WantedInput[] {
      const known = new Map<string, WantedInput>();
      const add = (connection: string, dialect: string, sql: string) =>
         known.set(readKey(connection, "sql", sql), {
            kind: "sql",
            connection,
            dialect,
            sql,
         });
      for (const { kind, connectionName, selectStr, schema } of this.file
         ?.inputs ?? []) {
         const { dialect } = (schema ?? {}) as { dialect?: string };
         if (kind === "sql" && selectStr !== undefined && dialect !== undefined)
            add(connectionName, dialect, selectStr);
      }
      for (const [key, { connectionName, dialect, asked, answer }] of this
         .#asked) {
         if (this.#sqlOfExtracts.has(key) && answer && "schema" in answer)
            add(connectionName, dialect, asked);
      }
      return [...known.values()];
   }

   /** What was asked for so far that has a credential written into it. */
   get askedWithCredential(): RefusedInput[] {
      return [...this.#asked.values()]
         .filter(({ asked }) => hasCredential(asked))
         .map(credentialRefusal);
   }

   /** What the compiles asked for and no file held, in a fixed order. */
   get requests(): CaptureRequest[] {
      const all: CaptureRequest[] = [];
      for (const {
         connectionName,
         kind,
         asked,
         answer,
      } of this.#asked.values()) {
         const schema =
            answer && "schema" in answer ? answer.schema : undefined;
         const as = schema?.type === "table" ? schema.tablePath : schema?.name;
         all.push({
            connectionName,
            kind,
            asked,
            ...(as !== undefined && as !== asked ? { answeredAs: as } : {}),
         });
      }
      for (const { connectionName, kind, asked } of this.#targets.values()) {
         all.push({ connectionName, kind, asked, extractTarget: true });
      }
      const keyOf = (r: CaptureRequest) =>
         readKey(r.connectionName, r.kind, r.asked);
      return all.sort((a, b) => compare(keyOf(a), keyOf(b)));
   }

   /**
    * The stored answer, or undefined for the caller to read it and store it. Given
    * `unread`, that is the answer, and nothing is read.
    */
   #answer<S extends TableSourceDef | SQLSourceDef>(
      { name: connectionName, dialectName: dialect }: InfoConnection,
      kind: "table" | "sql",
      asked: string,
      unread?: Extract<Asked["answer"], { refused: string }>,
   ): { schema: S } | { refused: string } | undefined {
      const key = readKey(connectionName, kind, asked);
      const held = this.#asked.get(key);
      if (!held?.answer) {
         if (this.#finished) return { refused: AFTER_FINISH };
         if (!held) {
            this.#asked.set(key, {
               connectionName,
               kind,
               asked,
               dialect,
               ...(unread && { answer: unread }),
            });
         }
         return unread;
      }
      // A copy: a compile adds to the schema it is given.
      return "refused" in held.answer
         ? held.answer
         : { schema: structuredClone(held.answer.schema) as S };
   }

   /** Keeps the first answer: two compiles that asked at once get the same. */
   #store(read: CapturedRead): void {
      this.asks.schemas++;
      if (this.#times) this.#times.schemaFetches++;
      if (read.schema || isMaybeHidden(read.error ?? "")) {
         this.limits?.answeredRead(read.connectionName);
      }
      const asked = read.kind === "table" ? read.path : read.selectStr;
      const entry = this.#asked.get(
         readKey(read.connectionName, read.kind, asked),
      );
      if (!entry || entry.answer || this.#finished) return;
      const { schema } = read;
      if (!schema) {
         entry.answer = {
            refused: read.error ?? "The database gave no schema.",
            ...(read.isForbidden && { isForbidden: true }),
         };
      } else if (schema.type === "table") {
         // The name that a contract gives it (`answerTable`), or its files would have
         // other keys then. A connection through another Publisher answers its own.
         const name = `${read.connectionName}:${asked}`;
         const same = this.#stored(schema);
         entry.answer = same
            ? { schema: { ...same, name } }
            : storedForm({ ...schema, name }, "table");
      } else entry.answer = storedForm(schema, "sql_select");
   }

   /**
    * What is stored of the table that `schema` is of, asked for by another
    * path: a table has one schema in a contract, by whichever path it is read.
    */
   #stored({
      connection,
      tablePath,
      dialect,
   }: TableSourceDef): TableSourceDef | undefined {
      const same = (s: TableSourceDef | SQLSourceDef): s is TableSourceDef =>
         s.type === "table" &&
         s.connection === connection &&
         s.tablePath === tablePath &&
         s.dialect === dialect;
      const held = this.file?.inputs.find(
         ({ kind, schema }) =>
            kind === "table" && same(schema as TableSourceDef),
      );
      if (held) return held.schema as TableSourceDef;
      for (const { answer } of this.#asked.values()) {
         if (answer && "schema" in answer && same(answer.schema)) {
            return answer.schema;
         }
      }
      return undefined;
   }

   /**
    * What the version's compiles read, once they have all ended. `models` are
    * of all the models they made, those of access rule probes too. `planTables`
    * are the tables whose column types the addresses of the version's stored
    * tables cover: a file can lack those of a table whose schema it holds.
    * After this no compile may ask for anything new.
    */
   async finish(
      models: readonly ModelColumns[],
      types: NativeTypeReader,
      planTables: readonly UpstreamTable[] = [],
      needsTypes = false,
   ): Promise<CaptureResult> {
      this.#finished = true;
      const missing: MissingInput[] = [];
      const read: { from: Asked; schema: TableSourceDef | SQLSourceDef }[] = [];
      for (const from of this.#asked.values()) {
         const { answer } = from;
         if (!answer) missing.push(missingInput(from, "not_finished"));
         else if ("refused" in answer) {
            missing.push(
               answer.unfinished ||
                  (!answer.isForbidden && isForNow(answer.refused))
                  ? missingInput(from, "not_finished", answer.refused)
                  : from.kind === "table"
                    ? missingInput(
                         from,
                         "table_unreadable",
                         answer.isForbidden
                            ? answer.refused
                            : withGrant(answer.refused, from),
                      )
                    : missingInput(from, "sql_refused", answer.refused),
            );
            if (answer.isForbidden) missing.at(-1)!.isForbidden = true;
         } else {
            read.push({ from, schema: answer.schema });
         }
      }
      for (const { error, ...target } of this.#targets.values()) {
         if (error !== undefined) {
            missing.push({
               ...missingInput(target, "table_unreadable", error),
               isExtractTarget: true,
            });
         }
      }
      const paths = new Map<string, string[]>();
      for (const { from, schema } of read) {
         if (schema.type !== "table") continue;
         const key = upstreamTableKey(upstreamTableOf(schema));
         paths.set(key, [...(paths.get(key) ?? []), from.asked]);
      }
      const named = (input: InputContract) =>
         input.kind === "table"
            ? askedAs(
                 input,
                 paths.get(
                    upstreamTableKey({
                       connectionName: input.connectionName,
                       table: input.handle,
                    }),
                 ),
              )
            : input;
      const inFile = new Map(
         this.file?.inputs.map((input) => [
            inputKey(input.connectionName, input.handle),
            input,
         ]),
      );
      const keyOf = ({ connection, tablePath }: TableSourceDef) =>
         inputKey(connection, tablePath);
      // One input for each table, by whichever paths it was asked for, and for
      // the texts that a connection runs as one.
      const seen = new Set<string>();
      const once = read.filter(({ schema }) => {
         const key = inputKey(schema.connection, handleOf(schema));
         return !seen.has(key) && seen.add(key);
      });
      const tablesOf = (some: typeof read) =>
         some.flatMap(({ schema }) =>
            schema.type === "table" ? [schema] : [],
         );
      const ofExtracts: ModelColumns[] = [];
      for (const model of this.#ofExtracts) {
         ofExtracts.push(await columnsOfModel(model));
      }
      const watched = watchedColumns(
         tablesOf(once).map((schema) => ({
            connectionName: schema.connection,
            path: schema.tablePath,
            columns: schema.fields.map((f) => f.name),
         })),
         [...ofExtracts, ...models],
      );
      // A file's input is captured again only for a column that it does not
      // watch, which a source reads by a path that the file lacks.
      const toStore = once.filter(({ schema }) => {
         if (schema.type !== "table") return true;
         const held = inFile.get(keyOf(schema));
         const names = new Set(held?.columns.map((c) => c.name));
         const wants =
            watched.get(keyOf(schema)) ?? schema.fields.map((f) => f.name);
         return !held || [...wants].some((name) => !names.has(name));
      });
      const typesInFile = this.file?.upstreamSchemas ?? {};
      const readFor = new Set(
         tablesOf(toStore).map((s) => upstreamTableKey(upstreamTableOf(s))),
      );
      const isTyped = (table: UpstreamTable) =>
         Object.hasOwn(typesInFile, upstreamTableKey(table));
      const planOnly = planTables.filter(
         (table) => !readFor.has(upstreamTableKey(table)) && !isTyped(table),
      );
      const toType = [
         ...tablesOf(toStore)
            .map(upstreamTableOf)
            .filter((table) => !isTyped(table)),
         ...planOnly,
      ];
      this.asks.types +=
         toType.length +
         toStore.filter(({ schema }) => schema.type !== "table").length;
      const readings = {
         ...(toType.length > 0 ? await types.tables(toType) : {}),
         ...typesInFile,
      };
      // Of a version published before 0.31.0, only what its plan asks for
      // counts: another reading could move an address, and a table that nothing
      // stored reads keeps Malloy's types where its own cannot be read.
      const asked = new Set([
         ...planTables.map(upstreamTableKey),
         ...Object.keys(typesInFile),
      ]);
      const counts = (key: string) => needsTypes || asked.has(key);
      const nativeTypes = Object.fromEntries(
         Object.entries(readings).filter(([key]) => counts(key)),
      );
      for (const table of planOnly) {
         const native = tableTypes(readings, table);
         const reading = readings[upstreamTableKey(table)];
         // A login may be let read the catalog later: a version published
         // before 0.31.0 asked at each load, and answers as it did till then.
         const reason: NativeTypes | undefined =
            "reason" in native
               ? native
               : !needsTypes &&
                   reading &&
                   "unread" in reading &&
                   isFailedRead(reading.unread)
                 ? { reason: "table_unreadable", detail: reading.detail }
                 : undefined;
         if (!reason) continue;
         missing.push({
            connectionName: table.connectionName,
            kind: "table",
            asked: table.table,
            lacks: "types",
            ...reason,
         });
      }
      const inputs: InputContract[] = [];
      const readNow: InputContract[] = [];
      await Promise.all(
         toStore.map(async ({ from, schema }) => {
            let native =
               schema.type === "table"
                  ? tableTypes(readings, upstreamTableOf(schema))
                  : await outputTypes(types, schema, needsTypes);
            if (
               "reason" in native &&
               schema.type === "table" &&
               !counts(upstreamTableKey(upstreamTableOf(schema)))
            ) {
               native = { columns: undefined };
            }
            if ("reason" in native) {
               missing.push({
                  ...missingInput(from, native.reason, native.detail),
                  ...(native.unnamed ? { unnamed: native.unnamed } : {}),
                  lacks: "types",
               });
            }
            const watches =
               schema.type === "table"
                  ? watched.get(inputKey(schema.connection, schema.tablePath))
                  : undefined;
            const input = inputOf(schema, native.columns, watches);
            if ("unnamed" in native && native.unnamed) {
               // A check would take such a column for one that is gone.
               const { columns = [] } = native;
               input.columns = input.columns.filter(({ name }) =>
                  columnNamed(columns, name),
               );
            }
            const key = inputKey(from.connectionName, input.handle);
            const held = inFile.get(key);
            inFile.delete(key);
            inputs.push(held ? withColumnsOf(held, input) : input);
            if (!held) readNow.push(input);
         }),
      );
      const all = [...inFile.values(), ...inputs].map(named).sort(byInput);
      return {
         inputs: all,
         nativeTypes,
         readings,
         missing: missing.sort((a, b) => compare(missingKey(a), missingKey(b))),
         withCredential: all.flatMap(credentialIn),
         readNow: readNow.map(named).sort(byInput),
         fileHeldAll:
            this.file !== undefined &&
            this.#asked.size === 0 &&
            planOnly.length === 0,
      };
   }
}

/** `input`, when a path or the SQL text that it is asked for by has a credential in it. */
function credentialIn(input: InputContract): RefusedInput[] {
   const { connectionName } = input;
   const asked = askedFor(input).find(hasCredential);
   if (asked === undefined) return [];
   const kind = input.kind === "table" ? "table" : "sql";
   return [credentialRefusal({ connectionName, kind, asked })];
}

const credentialRefusal = ({
   connectionName,
   kind,
   asked,
}: Pick<Asked, "connectionName" | "kind" | "asked">): RefusedInput => ({
   connectionName,
   kind,
   asked,
   reason: kind === "table" ? "table_unreadable" : "sql_refused",
   detail: HOLDS_CREDENTIAL,
   holdsCredential: true,
});

/** Every path, or the SQL text, that a compile asks for `input` by. */
export function askedFor(input: InputContract): string[] {
   if (input.kind !== "table") return input.selectStr ? [input.selectStr] : [];
   const named = (input.schema as TableSourceDef | undefined)?.name;
   return [
      input.handle,
      ...(named ? [named.slice(input.connectionName.length + 1)] : []),
      ...(input.alsoAskedAs ?? []),
   ];
}

/** `held` as it is, with the columns that only `input` watches. */
function withColumnsOf(
   held: InputContract,
   input: InputContract,
): InputContract {
   const names = new Set(held.columns.map((c) => c.name));
   return {
      ...held,
      columns: [
         ...held.columns,
         ...input.columns.filter((c) => !names.has(c.name)),
      ],
   };
}

/**
 * `input`, a table, as asked for by `paths` too. Its schema is named for one
 * path that is not its handle, which is as much as 0.30.x reads.
 */
function askedAs(
   input: InputContract,
   paths: readonly string[] | undefined,
): InputContract {
   if (!paths) return input;
   const schema = input.schema as TableSourceDef;
   const prefix = `${input.connectionName}:`;
   const [name, ...others] = [
      ...new Set([
         schema.name.slice(prefix.length),
         ...(input.alsoAskedAs ?? []),
         ...paths,
      ]),
   ]
      .filter((path) => path !== input.handle)
      .sort(compare);
   if (name === undefined) return input;
   return {
      ...input,
      schema: { ...schema, name: prefix + name },
      ...(others.length > 0 ? { alsoAskedAs: others } : {}),
   };
}

/** `schema` as a contract holds it, or why it cannot. */
function storedForm(
   schema: TableSourceDef | SQLSourceDef,
   kind: "table" | "sql_select",
): { schema: TableSourceDef | SQLSourceDef } | { refused: string } {
   const shaped = structuredClone(defShape(schema, kind)) as typeof schema;
   for (const field of shaped.fields) takeUnnamedTypes(field);
   const why = schemaRefusal(shaped, kind);
   return why === undefined
      ? { schema: shaped }
      : { refused: `Publisher cannot store this schema: ${why}.` };
}

const upstreamTableOf = (schema: TableSourceDef): UpstreamTable => ({
   connectionName: schema.connection,
   table: schema.tablePath,
});

/** A read's native columns; undefined where the database has no way to say. */
type NativeTypes =
   | { columns: NativeColumn[] | undefined }
   | {
        reason: MissingReason;
        detail?: string;
        unnamed?: readonly UnnamedColumn[];
        /** Those that are known all the same. */
        columns?: NativeColumn[];
     };

function tableTypes(
   readings: UpstreamSchemaReadings,
   table: UpstreamTable,
): NativeTypes {
   const reading = readings[upstreamTableKey(table)];
   if (reading && "columns" in reading) {
      // An earlier reading stands in for one that failed: not what is there now.
      return reading.standIn ? { reason: "not_finished" } : reading;
   }
   // No catalog lists it, or none that the login may read, and the compile did
   // read it: Malloy's types stand alone.
   if (reading && (reading.refused || !isFailedRead(reading.unread))) {
      return { columns: undefined };
   }
   return {
      reason: "not_finished",
      ...(reading?.detail !== undefined ? { detail: reading.detail } : {}),
   };
}

async function outputTypes(
   types: NativeTypeReader,
   schema: SQLSourceDef,
   /** Whether each output column must have a name: a version published before 0.31.0 stays as it is. */
   needsNames: boolean,
): Promise<NativeTypes> {
   const output = await types.output(schema.connection, schema.selectStr);
   if ("failed" in output) {
      return { reason: "not_finished", detail: output.failed };
   }
   if ("unsupported" in output) return { columns: undefined };
   const unnamed: UnnamedColumn[] = needsNames
      ? (output.unnamed ?? []).map((position) => ({ position }))
      : [];
   // No check could tell such a column from one that is gone.
   schema.fields.forEach(({ name }, i) => {
      if (columnNamed(output.columns, name)) return;
      if (unnamed.some((c) => c.position === i + 1)) return;
      unnamed.push({ position: i + 1, readAs: name });
   });
   unnamed.sort((a, b) => a.position - b.position);
   return unnamed.length > 0
      ? {
           reason: "sql_refused",
           detail: "An output column of this SQL has no name of its own.",
           unnamed,
           columns: output.columns,
        }
      : output;
}

/** `field` as a contract column of native type `type`, which may be no type name. */
function capturedColumn(
   field: Parameters<typeof contractColumnOf>[0],
   type: string | undefined,
): ContractColumn {
   const column = malloyColumn(field);
   if (type === undefined) return column;
   return rawTypeRefusal(type) !== undefined
      ? { ...column, nativeText: type }
      : { ...column, nativeType: type };
}

/**
 * `field` with Malloy's type alone. Malloy keeps a text for a type it cannot
 * name, but in other words than the database's catalog (Postgres's enum is
 * `USER-DEFINED`), so a later check would take it for a change.
 */
export function malloyColumn(
   field: Parameters<typeof contractColumnOf>[0],
): Pick<ContractColumn, "name" | "type" | "numberKind"> {
   const column = contractColumnOf(field);
   if (!column) throw new Error("A column of the schema has no name or type.");
   const { name, type, numberKind } = column;
   return { name, type, ...(numberKind ? { numberKind } : {}) };
}

const handleOf = (schema: TableSourceDef | SQLSourceDef): string =>
   schema.type === "table" ? schema.tablePath : `sql:${schema.name}`;

/**
 * The input that `schema` is. A column that `native` lacks has only Malloy's
 * type: a catalog may hide it from the login, and the compile did read it.
 */
function inputOf(
   schema: TableSourceDef | SQLSourceDef,
   native: NativeColumn[] | undefined,
   /** Undefined: every column. */
   watched: ReadonlySet<string> | undefined,
): InputContract {
   const handle = handleOf(schema);
   const columns: ContractColumn[] = [];
   for (const field of schema.fields) {
      if (watched && !watched.has(field.name)) continue;
      const said =
         native && columnNamed(native, field.name, (c) => c.name)?.nativeType;
      columns.push(capturedColumn(field, asDuckdb1Named(said, handle)));
   }
   return {
      connectionName: schema.connection,
      handle,
      kind: schema.type === "table" ? "table" : "sql",
      origin: "inferred",
      columns,
      schema,
      ...(schema.type === "sql_select"
         ? { wholeRelation: true as const, selectStr: schema.selectStr }
         : {}),
   };
}

/** `refused`, with the right to give where the database may have hidden the table from its login. */
function withGrant(refused: string, { asked, dialect }: Asked): string {
   // DuckDB reads files, on which no such right is given.
   if (dialect === "duckdb" || !isMaybeHidden(refused)) return refused;
   const right =
      dialect === "standardsql"
         ? "bigquery.tables.get (as roles/bigquery.dataViewer has)"
         : "SELECT";
   return `${refused} If the table is there, grant the connection's login ${right} on ${asked}.`;
}

const messageOf = (error: unknown): string =>
   error instanceof Error ? error.message : String(error);
const missingInput = (
   { connectionName, kind, asked }: Asked,
   reason: MissingReason,
   detail?: string,
): MissingInput => ({
   connectionName,
   kind,
   asked,
   lacks: "schema",
   reason,
   ...(detail !== undefined ? { detail: redactSecrets(detail) } : {}),
});
const missingKey = (m: MissingInput) =>
   readKey(m.connectionName, m.kind, m.asked);
const compare = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);
/** By connection and handle, then by the path asked for, which the schema's name holds. */
const byInput = (a: InputContract, b: InputContract) =>
   compare(a.connectionName, b.connectionName) ||
   compare(a.handle, b.handle) ||
   compare(nameOf(a), nameOf(b));
const nameOf = (input: InputContract) =>
   (input.schema as { name: string }).name;
