// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How the sources of one version compare strings, asked of their databases when the
 * version is bound, from what its file says to ask (`plan/string_reads.ts`). It
 * compiles nothing. A database computes no row of a query and runs no volatile
 * function, though Postgres may compute an immutable one while it plans.
 *
 * Only what can matter is asked: of a source from which a query can reach a table
 * that is bound. An answer goes by what was asked of which database, and as which
 * login, so it is not taken for another one's: it counts within one version.
 * What could not be read is no answer, and the comparison is not answered from a stored
 * table.
 */

import type { Connection, ModelDef } from "@malloydata/malloy";
import { digest } from "../../address/digest";
import { identityOf, isExtractBound } from "../../connections/connection_type";
import { probeSaved } from "../../model/compile_facts";
import { capabilitiesOf } from "../domain/dialect";
import { runBounded } from "../domain/bounded_pool";
import type { StringReads } from "../domain/string_reads";
import { type CatalogIO, sharedCatalogIO } from "./collation/catalog_io";
import {
   type CapabilityUnread,
   connectionCapability,
   extractBoundCapability,
   type ConnectionCapability,
   type DryRunFallbackTold,
   DryRuns,
   DRY_RUN_CONCURRENCY,
   type HostCollationReader,
   type ProbedField,
   readOnPostgres,
   type SourceCapability,
   type StringCapabilities,
   type UnplannedTables,
} from "./source_capability";

/** What one database is asked: of a source, or, with no `sourceID`, of itself. */
export interface StringQuestion {
   /** Of what is asked, and of which database. */
   key: string;
   connection: string;
   dialect: string;
   sourceID?: string;
   probes?: StringReads["probes"];
   /** Of the database itself: the tables whose catalog tells it. */
   tables?: string[];
}

/** What a database said to one question. */
export type StringAnswer =
   /** `unread`: not all of it could be read, and nothing earlier stands in for that. */
   | { of: "connection"; said: ConnectionCapability; unread?: true }
   | { of: "source"; said: SourceCapability };

/** What was asked, and the answers by the key of their question. */
export interface AskedStrings {
   questions: readonly StringQuestion[];
   answers: ReadonlyMap<string, StringAnswer>;
}

interface Told {
   /** Ends the asking. The questions that are left then have no answer. */
   signal: AbortSignal;
   host?: HostCollationReader;
   onUnread?(unread: CapabilityUnread): void;
   onDryRunFallback?(fallback: DryRunFallbackTold): void;
   onUnplanned?(unplanned: UnplannedTables): void;
}

/**
 * What to ask while the stored tables of the sourceIDs `bound` answer.
 * `identityOf`: which database a connection is, and who asks it; one that has none
 * now is not asked.
 */
export function stringQuestions(
   strings: readonly StringReads[],
   bound: ReadonlySet<string>,
   identityOf: (connection: string) => string | undefined,
): StringQuestion[] {
   const reaching = strings.filter(({ reached }) =>
      reached.some((id) => bound.has(id)),
   );
   const questions: StringQuestion[] = [];
   const add = (identity: string, asked: Omit<StringQuestion, "key">) => {
      // Not of which source: two that are asked alike are answered alike.
      const { connection, dialect, sourceID, probes, tables } = asked;
      const of = sourceID === undefined ? "connection" : "source";
      const key = digest([
         "stringQuestion/1",
         of,
         connection,
         identity,
         dialect,
         probes ?? null,
         tables ?? null,
      ]);
      questions.push({ key, ...asked });
   };
   for (const connection of new Set(reaching.map((one) => one.connection))) {
      const identity = identityOf(connection);
      if (identity === undefined) continue;
      const own = reaching.filter((one) => one.connection === connection);
      const { dialect } = own[0]!;
      const tables = [...new Set(own.flatMap(({ tables = [] }) => tables))];
      add(identity, { connection, dialect, tables: tables.sort() });
      for (const { sourceID, probes } of own) {
         if (probes) add(identity, { connection, dialect, sourceID, probes });
      }
   }
   return questions;
}

/**
 * The answers to `questions`, all on `connection`, by key. One of a source that is
 * lacking could not be read. Never throws.
 */
export async function askStrings(
   questions: readonly StringQuestion[],
   connection: Connection,
   told: Told,
): Promise<Map<string, StringAnswer>> {
   const answers = new Map<string, StringAnswer>();
   const { signal } = told;
   if (signal.aborted) return answers;
   const io = sharedCatalogIO(connection);
   const ended = Promise.withResolvers<void>();
   const end = () => ended.resolve();
   signal.addEventListener("abort", end, { once: true });
   const dryRuns = new DryRuns(io, connection.name);
   for (const { key, dialect, sourceID } of questions) {
      if (sourceID !== undefined) continue;
      answers.set(key, { of: "connection", said: { dialect }, unread: true });
   }
   const askOne = (question: StringQuestion) => async () => {
      if (signal.aborted) return;
      const answer = await (
         question.sourceID === undefined
            ? askConnection(question, connection, io, told)
            : askSource(question, io, dryRuns, told)
      ).catch(() => undefined);
      // One that comes after the end is not in what this gave.
      if (answer && !signal.aborted) answers.set(question.key, answer);
   };
   const areDryRuns = questions.some(({ dialect }) => isDryRun(dialect));
   const ask = () =>
      runBounded(questions.map(askOne), areDryRuns ? DRY_RUN_CONCURRENCY : 1);
   try {
      await Promise.race([ask(), ended.promise]);
   } finally {
      signal.removeEventListener("abort", end);
      io.release();
   }
   return new Map(answers);
}

async function askConnection(
   { connection: name, dialect, tables = [] }: StringQuestion,
   connection: Connection,
   io: CatalogIO,
   { host, onUnread, onUnplanned }: Told,
): Promise<StringAnswer | undefined> {
   if (isExtractBound(connection)) {
      // It refuses every statement but a read of its own extracts.
      const { said, unread } = await extractBoundCapability(
         dialect,
         name,
         connection,
         async () => sharedCatalogIO(identityOf(connection) as Connection),
         { onUnplanned },
      );
      return {
         of: "connection",
         said,
         ...(unread && { unread: true as const }),
      };
   }
   const isTold = isDryRun(dialect);
   let failed = false;
   const said = await connectionCapability(
      {
         ...io,
         rows: (sql) =>
            io.rows(sql).catch((error: unknown) => {
               // BigQuery's has another way to read it, and tells when none did.
               failed ||= !isTold;
               throw error;
            }),
      },
      dialect,
      name,
      () => tables,
      {
         host,
         onUnplanned,
         onUnread: (unread) => {
            failed = true;
            onUnread?.(unread);
         },
      },
      connection,
   );
   // The build IDs that a dry run is judged by hold it.
   let buildDigest: string | undefined;
   try {
      if (isTold) buildDigest = connection.getDigest();
   } catch {
      // Without it what reads a stored table there is refused, so it is asked again.
      failed = true;
   }
   return {
      of: "connection",
      said: { ...said, ...(buildDigest && { digest: buildDigest }) },
      ...(failed ? { unread: true as const } : {}),
   };
}

async function askSource(
   { connection, sourceID, probes = [], dialect }: StringQuestion,
   io: CatalogIO,
   dryRuns: DryRuns,
   { onDryRunFallback }: Told,
): Promise<StringAnswer | undefined> {
   const reads = probes.flatMap(({ sql, fields }): ProbedField[] => {
      const probe = probeSaved(sql);
      return fields.map((path, i) => ({
         path,
         probe,
         column: `probe_value_${i}`,
      }));
   });
   const { fields, gap } = isDryRun(dialect)
      ? await dryRuns.read(reads)
      : {
           fields: await readOnPostgres(reads, io, "no row"),
           gap: undefined,
        };
   if (gap !== undefined) {
      onDryRunFallback?.({
         connectionName: connection,
         sourceName: sourceID!,
         reason: gap,
      });
   }
   return {
      of: "source",
      said: { connectionName: connection, fields, ...(gap && { gap }) },
   };
}

/** Whether each question has an answer, and no part of one could not be read. */
export const stringsAreRead = ({ questions, answers }: AskedStrings): boolean =>
   questions.every(({ key }) => {
      const answer = answers.get(key);
      return (
         answer !== undefined &&
         (answer.of === "connection"
            ? !answer.unread
            : unreadOf(answer.said).length === 0)
      );
   });

const unreadOf = ({ fields }: SourceCapability): string[] =>
   [...fields].flatMap(([path, { unread }]) => (unread ? path : []));

/**
 * `now`, with what `last` holds of the same questions where `now` could not be read:
 * a source over a table that is gone is judged by its last answer. What a connection
 * compares by where nothing else is said is not kept, also where it was not asked: it
 * may have been altered.
 */
export function keepingLastStrings(
   last: AskedStrings | undefined,
   now: AskedStrings,
): AskedStrings {
   const answers = new Map(now.answers);
   for (const { key } of now.questions) {
      const before = last?.answers.get(key);
      const after = answers.get(key);
      if (before?.of !== "source") continue;
      if (!after) {
         answers.set(key, before);
      } else if (after.of === "source") {
         const fields = new Map(after.said.fields);
         for (const path of unreadOf(after.said)) {
            const field = before.said.fields.get(path);
            if (field) fields.set(path, field);
         }
         answers.set(key, { of: "source", said: { ...after.said, fields } });
      }
   }
   return { ...now, answers };
}

const isDryRun = (dialect: string) =>
   capabilitiesOf(dialect).stringCollation === "dataset";

/** What each connection said of itself, by its name. */
export function connectionsAsked({
   questions,
   answers,
}: AskedStrings): Map<string, ConnectionCapability> {
   const connections = new Map<string, ConnectionCapability>();
   for (const { key, connection } of questions) {
      const answer = answers.get(key);
      if (answer?.of === "connection") connections.set(connection, answer.said);
   }
   return connections;
}

/**
 * How the sources of a model compare strings, by name, as read admission looks it
 * up. What is not in it, a field too, is not known, so it is never taken as alike.
 */
export function stringCapabilitiesFrom(
   { contents }: Pick<ModelDef, "contents">,
   { questions, answers }: AskedStrings,
): StringCapabilities {
   const connections = connectionsAsked({ questions, answers });
   const said = new Map<string, SourceCapability>();
   for (const { key, sourceID } of questions) {
      const answer = answers.get(key);
      if (answer?.of === "source") said.set(sourceID!, answer.said);
   }
   const sources = new Map<string, SourceCapability>();
   for (const [name, entry] of Object.entries(contents)) {
      const { sourceID } = entry as { sourceID?: string };
      const own = sourceID === undefined ? undefined : said.get(sourceID);
      if (own) sources.set(name, own);
   }
   return { connections, sources };
}
