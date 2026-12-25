// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The binding check as a job (docs/inputs.md, §4): each input of a version's
 * contract held to what its table, handle or query holds now. It compiles no
 * model: a load says what each input is bound to ({@link CheckRead}). It runs
 * on the main thread, where every schema read is made anyway, so a slow
 * warehouse holds no load worker.
 */

import "../../core/native_type_names";
import "../../core/annotations/tag_copies";
import {
   getDialect,
   MalloyConfig,
   Runtime,
   type Connection,
   type InfoConnection,
   type LookupConnection,
   type SQLSourceRequest,
} from "@malloydata/malloy";
import { databaseRefusedRead } from "../../../errors";
import { errorCodeOf } from "../../../error_code";
import { backoffDelayMs } from "../../../http_retry";
import { logger } from "../../../logger";
import { errMessage } from "../../../utils";
import {
   affirmativeUnreadCode,
   checkIncomplete,
   checkReadInput,
   contractLarge,
   targetAsPredicted,
   virtualTypeConflict,
   type CheckRead,
   type FindingDraft,
   type LiveRelation,
   type SqlRead,
} from "../../inputs/binding_check";
import { REFUSED_STAND_IN_COLUMN } from "../../extracts/extract_binding";
import { checkFileOf } from "../../inputs/check_file";
import {
   alignDuckdbTypes,
   ranDuckdb1,
} from "../../inputs/duckdb_contract_types";
import { inputKey } from "../../model/ir/column_reads";
import { columnsRetypedByRelease } from "../../inputs/duckdb_release_reads";
import type {
   ContractRelease,
   InputContract,
   VersionContract,
} from "../../inputs/contract";
import {
   upstreamTableKey,
   type UpstreamSchemaReadings,
   type UpstreamTable,
} from "../../materialization/domain/upstream_schemas";
import { readKey } from "../../model/ir/column_reads";
import {
   applyNativeReadings,
   beforeDeadline,
   confirmMissing,
   declaredFindings,
   diagnosticSqlRead,
   diagnosticTableRead,
   LATE,
   thrownCheckProblems,
   unreadForNow,
} from "./check_reads";
import { REFUSED_READ_RETRY, type RefusedReadRetry } from "./package_load_pool";

export interface BindingCheckJob {
   packageName: string;
   contract: VersionContract;
   reads: readonly CheckRead[];
   connections: LookupConnection<InfoConnection>;
   /** The tables' native types as their catalogs hold them now. */
   nativeTypes: (tables: UpstreamTable[]) => Promise<UpstreamSchemaReadings>;
   /**
    * What the bound generation of an extract's target holds; undefined when
    * none is bound, so the target awaits its build.
    */
   extractTarget?: (
      connectionName: string,
      path: string,
   ) => Promise<LiveRelation | undefined>;
   contractLargeColumns: number;
   /** The inputs an earlier check of this contract read here, by `inputKey`. */
   readBefore?: ReadonlySet<string>;
   /** A `performance.now()` instant: what is not read by it is incomplete. */
   deadline: number;
   /** For specs: how a refused read is read again. */
   retry?: RefusedReadRetry;
}

export interface BindingCheckResult {
   findings: FindingDraft[];
   /** The inputs the check tried, each `read` when it could; any other keeps the verdict it had. */
   checked: { connectionName: string; handle: string; read?: true }[];
}

/** Every read is the check's own: past each schema cache, writing none. */
interface Target {
   key: string;
   connectionName: string;
   read: (conn: InfoConnection) => Promise<LiveRelation>;
}

const keyOf = (i: Pick<CheckRead, "connectionName" | "kind" | "handle">) =>
   readKey(i.connectionName, i.kind, i.handle);

/**
 * Check `job`'s inputs. Never throws: what could not be read is
 * `load-check-incomplete`, so its input keeps the verdict it had.
 */
export async function runBindingCheck(
   job: BindingCheckJob,
): Promise<BindingCheckResult> {
   const reads = new Map(job.reads.map((r) => [keyOf(r), r]));
   const sourcesOf = (input: InputContract) =>
      reads.get(keyOf(input))?.sources ?? [];
   try {
      const live = await readLiveInputs(job, reads);
      const findings: FindingDraft[] = [];
      const declared: InputContract[] = [];
      const checked: BindingCheckResult["checked"] = [];
      for (const input of job.contract.inputs) {
         const read = reads.get(keyOf(input));
         const relation = live.get(keyOf(input));
         // Only what a compiled model reads is checked.
         if (!read || !relation) continue;
         checked.push({
            connectionName: input.connectionName,
            handle: input.handle,
            ...(read.kind === "sql" && relation.schema !== undefined
               ? { read: true }
               : {}),
         });
         // An extract's target not built yet: awaiting its build, not drift.
         if (relation === AWAITING_BUILD) continue;
         const result = checkReadInput(
            input,
            relation,
            read.sources,
            // Told of a column the table gained: the sources with a plain
            // read of it, not one through a declared type, `table('t')::T`.
            read.kind === "table"
               ? read.sources.filter((s) => read.plainSources?.includes(s))
               : read.sources,
            job.contract.capturedBy,
         );
         findings.push(...result.findings);
         if (result.declared) declared.push(input);
      }
      findings.push(...(await checkDeclared(job, declared, live, sourcesOf)));
      const large = contractLarge(job.contract, job.contractLargeColumns);
      if (large) findings.push(large);
      findings.push(...job.reads.flatMap(virtualTypeConflict));
      for (const input of job.contract.inputs) {
         const relation = live.get(keyOf(input));
         if (relation && !reads.get(keyOf(input))?.extractTarget) {
            markRetyped(input, relation, findings, job.contract.capturedBy);
         }
      }
      return { findings, checked };
   } catch (error) {
      logger.warn("The binding check did not run", {
         packageName: job.packageName,
         code: errorCodeOf(error),
      });
      // Nothing was checked: each input keeps the verdict it had.
      return {
         checked: [],
         findings: job.contract.inputs.flatMap((input) =>
            reads.has(keyOf(input))
               ? checkIncomplete(input, ["structure"], sourcesOf(input))
               : [],
         ),
      };
   }
}

/**
 * Name, in each of `findings` that says `input` changed type, the columns
 * whose new type is DuckDB 2.0's own: no build reads past those.
 */
function markRetyped(
   input: InputContract,
   relation: LiveRelation,
   findings: readonly FindingDraft[],
   capturedBy: ContractRelease | undefined,
): void {
   const mismatches = findings.filter(
      (f) =>
         f.code === "load-type-field-mismatch" &&
         f.detail?.connection === input.connectionName &&
         f.detail.virtualName === input.handle &&
         f.detail.contractOrigin === input.origin,
   );
   for (const { detail } of mismatches) {
      const columns = columnsRetypedByRelease(
         input,
         relation,
         capturedBy,
         detail!.tableColumns as string[] | undefined,
      );
      if (columns.length > 0) detail!.retypedByRelease = columns;
   }
}

/** An extract's target with no generation bound. */
const AWAITING_BUILD: LiveRelation = Object.freeze({});

/**
 * What each input holds now. Every path and SQL text read is the compiled
 * model's, never the contract's. An input that cannot be read carries its
 * error.
 */
async function readLiveInputs(
   job: BindingCheckJob,
   reads: ReadonlyMap<string, CheckRead>,
): Promise<Map<string, LiveRelation>> {
   const live = new Map<string, LiveRelation>();
   const targets = new Map<string, Target>();
   const tables: { key: string; table: UpstreamTable }[] = [];
   for (const input of job.contract.inputs) {
      const key = keyOf(input);
      const read = reads.get(key);
      if (!read || targets.has(key)) continue;
      const { connectionName, selectStr, path } = read;
      if (read.kind === "sql") {
         if (selectStr === undefined) continue;
         targets.set(key, {
            key,
            connectionName,
            read: async (conn) => {
               const answer = await diagnosticSqlRead(conn, {
                  connection: connectionName,
                  selectStr,
               } as SQLSourceRequest);
               return answer.structDef
                  ? { schema: answer.structDef }
                  : { error: answer.error ?? "no schema" };
            },
         });
         continue;
      }
      if (path === undefined) {
         live.set(key, { error: "The handle is not a table path" });
         continue;
      }
      const asked = read.asked ?? path;
      if (read.extractTarget) {
         // Its columns could not be predicted when the contract was
         // captured: there is nothing to compare a generation with.
         if (input.columns.every((c) => c.name === REFUSED_STAND_IN_COLUMN)) {
            live.set(key, AWAITING_BUILD);
            continue;
         }
         targets.set(key, {
            key,
            connectionName,
            read: async () => {
               const built = await job.extractTarget?.(connectionName, asked);
               if (!built?.schema) return built ?? AWAITING_BUILD;
               return {
                  ...built,
                  schema: targetAsPredicted(input, built.schema),
               };
            },
         });
         continue;
      }
      tables.push({ key, table: { connectionName, table: path } });
      targets.set(key, {
         key,
         connectionName,
         read: async (conn) => {
            // Keyed as Malloy keys a table's fetch.
            const k = `${connectionName}:${asked}`;
            const answer = await diagnosticTableRead(conn, { [k]: asked });
            return answer.schemas[k]
               ? { schema: answer.schemas[k] }
               : { error: answer.errors[k] ?? "no schema" };
         },
      });
   }
   const read = async (keys: Iterable<string>) => {
      const answers = new Map<string, LiveRelation>();
      const byConnection = new Map<string, Target[]>();
      for (const key of keys) {
         const target = targets.get(key);
         if (!target) continue;
         const list = byConnection.get(target.connectionName) ?? [];
         byConnection.set(target.connectionName, [...list, target]);
      }
      await Promise.all(
         [...byConnection.values()].map((list) =>
            readInTurn(job, list, answers),
         ),
      );
      return answers;
   };
   for (const [key, relation] of await read(targets.keys())) {
      live.set(key, relation);
   }
   // SQL a check has read here has run on this DuckDB, whatever captured it.
   const sqlReadOf = (key: string): SqlRead | undefined => {
      const read = reads.get(key);
      return read?.kind === "sql"
         ? {
              ranDuckdb1:
                 ranDuckdb1(job.contract.capturedBy) &&
                 !job.readBefore?.has(
                    inputKey(read.connectionName, read.handle),
                 ),
           }
         : undefined;
   };
   for (const [key, relation] of live) {
      if (relation !== AWAITING_BUILD)
         live.set(key, unreadForNow(relation, sqlReadOf(key)));
   }
   // A table read as missing is refused only if a second read, a few seconds
   // later, still finds it missing: a deploy's create-or-replace is not a
   // drop (docs/inputs.md, §4).
   const awaiting = [...live].filter(([, r]) => r === AWAITING_BUILD);
   for (const [key] of awaiting) live.delete(key);
   await confirmMissing(live, read, job.deadline);
   for (const [key, relation] of awaiting) live.set(key, relation);
   // Native types, read fresh: a failed read, or one past the deadline, is
   // unknown, never the last one and never taken as unchanged.
   if (tables.length > 0) {
      const readings = await beforeDeadline(
         () =>
            job
               .nativeTypes(tables.map((t) => t.table))
               .catch((): UpstreamSchemaReadings => ({})),
         job.deadline,
      );
      applyNativeReadings(
         live,
         tables.map(({ key, table }) => ({
            key,
            readingKey: upstreamTableKey(table),
         })),
         readings === LATE ? {} : readings,
      );
   }
   return live;
}

/**
 * Read `targets`, one connection's, one at a time into `answers`. A read the
 * database refused at once (no session for it) is read again after a growing
 * wait; when it is still refused, the rest carry that refusal unread, since
 * the database has no session for them either.
 */
async function readInTurn(
   job: BindingCheckJob,
   targets: readonly Target[],
   answers: Map<string, LiveRelation>,
): Promise<void> {
   const policy = job.retry ?? REFUSED_READ_RETRY;
   let refused: LiveRelation | undefined;
   for (const target of targets) {
      if (refused) {
         answers.set(target.key, refused);
         continue;
      }
      for (let attempt = 1; ; attempt++) {
         const answer = await beforeDeadline(async () => {
            try {
               return await target.read(
                  await job.connections.lookupConnection(target.connectionName),
               );
            } catch (error) {
               return { error: errMessage(error) };
            }
         }, job.deadline);
         const relation: LiveRelation =
            answer === LATE ? { incomplete: ["structure"] } : answer;
         answers.set(target.key, relation);
         if (!databaseRefusedRead(relation.error)) break;
         const delay = backoffDelayMs(policy, attempt);
         if (
            attempt >= policy.maxAttempts ||
            performance.now() + delay >= job.deadline
         ) {
            refused = relation;
            break;
         }
         await policy.sleep(delay);
      }
   }
}

/**
 * The declared contracts' check: one check file, a `source: chk_<n> is
 * <conn>.table(<handle>)::<T_n>` per input, compiled once over the schemas
 * this check read, so it reads nothing itself. Each problem maps back to its
 * input by the line it is reported on.
 */
async function checkDeclared(
   job: BindingCheckJob,
   declared: readonly InputContract[],
   live: ReadonlyMap<string, LiveRelation>,
   sourcesOf: (input: InputContract) => readonly string[],
): Promise<FindingDraft[]> {
   const checkFile = checkFileOf({ ...job.contract, inputs: [...declared] });
   if (!checkFile) return [];
   const inputAt = new Map(
      checkFile.sources.map(({ line }, i) => [line, declared[i]]),
   );
   const incomplete = () =>
      declared.flatMap((input) =>
         checkIncomplete(input, ["structure"], sourcesOf(input)),
      );
   const url = new URL("internal://binding-check/check.malloy");
   const runtime = new Runtime({
      urlReader: {
         readURL: async (u: URL) => {
            if (u.toString() === url.toString()) return checkFile.text;
            throw new Error(`not readable: ${u.toString()}`);
         },
      },
      config: answeringConfig(job, declared, live),
   });
   let problems: { code?: string; message: string; line?: number }[];
   try {
      const model = await beforeDeadline(
         () => runtime.loadModel(url).getModel(),
         job.deadline,
      );
      if (model === LATE) return incomplete();
      problems = model.problems
         .filter((p) => p.severity === "error")
         .map((p) => ({
            code: p.code,
            message: p.message,
            line: p.at?.range.start.line,
         }));
   } catch (error) {
      // A compile that threw with no problem of its own says nothing of any
      // table.
      const thrown = thrownCheckProblems(error);
      if (!thrown) return incomplete();
      problems = thrown;
   }
   const byInput = new Map<
      InputContract,
      { code?: string; message: string }[]
   >();
   for (const { code, message, line } of problems) {
      const input = line !== undefined ? inputAt.get(line) : undefined;
      for (const target of input ? [input] : declared) {
         const list = byInput.get(target) ?? [];
         list.push({ ...(code ? { code } : {}), message });
         byInput.set(target, list);
      }
   }
   return [...byInput].flatMap(([input, list]) => {
      const relation = live.get(keyOf(input));
      return declaredFindings(
         input,
         list,
         sourcesOf(input),
         relation?.schema === undefined &&
            affirmativeUnreadCode(relation?.error) === "load-table-missing",
      );
   });
}

/** The path a compile asks for `handle`: as `conn`'s dialect writes it. */
function asCompiled(conn: InfoConnection, handle: string): string | undefined {
   const written = getDialect(conn.dialectName).sqlValidateTableName(handle);
   return written.ok ? written.canonical : undefined;
}

/** Connections that answer each declared handle with what this check read of it. */
function answeringConfig(
   job: BindingCheckJob,
   declared: readonly InputContract[],
   live: ReadonlyMap<string, LiveRelation>,
): MalloyConfig {
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(() => ({
      lookupConnection: async (name?: string) => {
         const conn = await job.connections.lookupConnection(name);
         const fetchSchemaForTables = async (
            tables: Record<string, string>,
         ) => {
            const schemas: Record<string, unknown> = {};
            const errors: Record<string, string> = {};
            for (const [key, path] of Object.entries(tables)) {
               const input = declared.find(
                  (i) =>
                     i.connectionName === conn.name &&
                     (i.handle === path || asCompiled(conn, i.handle) === path),
               );
               const relation = input && live.get(keyOf(input));
               // A copy: the compile may annotate what it is answered.
               if (input && relation?.schema) {
                  schemas[key] = structuredClone(
                     alignDuckdbTypes(input, relation, job.contract.capturedBy)
                        .live.schema,
                  );
               } else errors[key] = relation?.error ?? "not read by this check";
            }
            return { schemas, errors };
         };
         return new Proxy(conn as Connection, {
            get(target, prop) {
               if (prop === "fetchSchemaForTables") return fetchSchemaForTables;
               const value = Reflect.get(target, prop, target) as unknown;
               return typeof value === "function"
                  ? (value as (...a: unknown[]) => unknown).bind(target)
                  : value;
            },
         });
      },
   }));
   return config;
}
