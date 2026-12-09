// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a tolerant load (a published version's) refused, as findings: each
 * part the load worker refused (`SerializedModel.refused`) becomes a
 * {@link LoadFinding} in model names, its physical names and dependency in
 * `detail`, and a load left with nothing it may serve fails with a
 * `package`-scope finding (docs/schema-drift.md, sections 2, 4 and 6).
 */
import { boundedRows } from "./bounded_sql";
import type { LoadPackageOutcome } from "../package_load/package_load_pool";
import type { WireRefusedPart } from "../package_load/protocol";
import { INDEX_MODEL_NAME } from "../constants";
import { logger } from "../logger";
import {
   loadFindingId,
   type LoadFinding,
   type LoadFindingCause,
   type LoadFindingDetail,
} from "./load_findings";

/** Where a load ran, which every finding's `id` and `cause` read. */
export interface LoadContextForFindings {
   environment: string;
   package: string;
   versionId: string | undefined;
   /** `origin` for a version that loaded before, `model_text` for text never compiled here. */
   cause: Exclude<LoadFindingCause, "connection">;
   detectedAt: string;
}

const CONNECTION_CODES: ReadonlySet<string> = new Set([
   "load-table-unreadable",
   "load-connection-unavailable",
]);

/** What a part of `kind` named `name` in `file` is called in a message. */
function partName(part: WireRefusedPart, name: string | undefined): string {
   if (name === undefined) return "a run: statement";
   return part.keyword === "query" ? `query ${name}` : `source ${name}`;
}

const VIA_PHRASE: Record<NonNullable<WireRefusedPart["via"]>, string> = {
   join: "a join",
   extend: "its base",
   query: "its query's base",
   gate: "its gate",
};

/**
 * The message and why for one refused part, naming only the part as the
 * model declares it: never a table, a column, a connection or the file,
 * which `location` and the operator's `detail` carry. A gate's compared
 * column in a message would tell any viewer what the gate compares.
 */
function wording(
   part: WireRefusedPart,
   name: string | undefined,
   cause: LoadFindingCause,
): { message: string; why: string } {
   const what =
      part.scope === "model" ? "This model file" : partName(part, name);
   const reload =
      "The next reload re-checks it, and it answers again once it compiles.";
   switch (part.code) {
      case "load-table-missing":
         return {
            message: `${what} reads a table that does not exist`,
            why: `The table was dropped or renamed after this version was published. Restore it, or publish a version that does not read it. ${reload}`,
         };
      case "load-table-unreadable":
         return {
            message: `${what} reads a table its connection is not allowed to read`,
            why: `The connection's grant on the table was revoked. Restore the grant, or publish a version that does not read it. ${reload}`,
         };
      case "load-connection-unavailable":
         return {
            message: `${what} reads through a connection that cannot be opened`,
            why: `The connection could not be opened or authenticated, or its database is gone. Fix the connection. ${reload}`,
         };
      case "load-import-refused":
         return {
            message:
               part.scope === "model"
                  ? `${what} imports a file that is refused`
                  : `${what} is refused: it reads a definition it imports, which is refused`,
            why: `A part that reads a refused part is refused with it. It answers again once what it reads does.`,
         };
      case "load-dependency-refused":
         return {
            message: `${what} is refused: ${VIA_PHRASE[part.via ?? "extend"]} reads a definition that is refused`,
            why:
               part.via === "gate"
                  ? `A gated source is never served without its gate. It answers again once what its gate reads does.`
                  : `A part that reads a refused part is refused with it. It answers again once what it reads does.`,
         };
      case "load-type-changed":
         return {
            message: `${what} reads a column whose type changed since this version was published`,
            why: `The published model's filters, measures and answers are typed by the old type. Restore the column's type, or publish a version written for it. ${reload}`,
         };
      case "load-gate-compare-changed":
         return {
            message: `${what} is refused: its gate compares a column whose type or collation changed since this version was published`,
            why: `A gate that compares another type, or by another collation, may match what it did not when it was published, so the source is never served without its gate meaning what was published. Restore the column, or publish a version written for it. ${reload}`,
         };
      case "load-refusal-unbounded":
         return {
            message: `${what} could not be reduced to the parts that still compile within the refusal bound, so the whole file is refused`,
            why: `Its parts depend on each other in a chain longer than a load follows. Fix what no longer compiles, or publish a version that does not read it. ${reload}`,
         };
      default:
         if (cause === "model_text") {
            return {
               message: `${what} does not compile`,
               why: "Its text does not compile against its databases. Fix it and publish again.",
            };
         }
         return {
            message:
               part.tableColumn !== undefined
                  ? `${what} reads a column its table no longer has`
                  : `${what} no longer compiles`,
            why: `What it reads changed after this version was published (a column dropped or renamed, a type changed). Restore it, or publish a version that does not read it. ${reload}`,
         };
   }
}

/** The findings for one part, one per name it declares (a `run:` gives one). */
function partFindings(
   part: WireRefusedPart,
   modelPath: string,
   context: LoadContextForFindings,
): LoadFinding[] {
   const cause: LoadFindingCause = CONNECTION_CODES.has(part.code)
      ? "connection"
      : context.cause;
   const detail: LoadFindingDetail = {
      ...(part.table !== undefined ? { table: part.table } : {}),
      ...(part.connection !== undefined ? { connection: part.connection } : {}),
      ...(part.tableColumn !== undefined
         ? { tableColumn: part.tableColumn }
         : {}),
      ...(part.compilerCode !== undefined
         ? { compilerCode: part.compilerCode }
         : {}),
      ...(part.at !== undefined ? { at: part.at } : {}),
      ...(part.dependsOn !== undefined ? { dependsOn: part.dependsOn } : {}),
      ...(part.via !== undefined ? { via: part.via } : {}),
   };
   const names: (string | undefined)[] =
      part.scope === "model" || part.names.length === 0
         ? [undefined]
         : part.names;
   return names.map((name) => {
      const scope = part.scope;
      const location: LoadFinding["location"] =
         scope === "model"
            ? { file: modelPath }
            : {
                 file: modelPath,
                 ...(part.line !== undefined ? { line: part.line } : {}),
                 ...(part.character !== undefined
                    ? { character: part.character }
                    : {}),
                 ...(name === undefined
                    ? {}
                    : part.keyword === "query"
                      ? { queryName: name }
                      : { sourceName: name }),
              };
      const subject = name ?? modelPath;
      const { message, why } = wording(part, name, cause);
      return {
         id: loadFindingId({
            environment: context.environment,
            package: context.package,
            versionId: context.versionId,
            scope,
            code: part.code,
            subject,
            location,
            ...(part.code === "load-connection-unavailable" &&
            part.connection !== undefined
               ? { connection: part.connection }
               : {}),
         }),
         scope,
         cause,
         code: part.code,
         severity: "error",
         message,
         why,
         location,
         phase: "load",
         detectedAt: context.detectedAt,
         ...(Object.keys(detail).length > 0 ? { detail } : {}),
      };
   });
}

/** Every finding a tolerant load's worker outcome carries, by model path. */
export function refusalFindings(
   outcome: Pick<LoadPackageOutcome, "models">,
   context: LoadContextForFindings,
): Map<string, LoadFinding[]> {
   const byModel = new Map<string, LoadFinding[]>();
   for (const model of outcome.models) {
      if (!model.refused || model.refused.length === 0) continue;
      const findings = model.refused.flatMap((part) =>
         partFindings(part, model.modelPath, context),
      );
      byModel.set(model.modelPath, findings);
      for (const part of model.refused) {
         // The compiler's text can name a physical table: the log, never a caller.
         logger.warn("A published version's load refused part of a model", {
            packageName: context.package,
            versionId: context.versionId,
            modelPath: model.modelPath,
            scope: part.scope,
            code: part.code,
            names: part.names,
            compilerMessage: part.compilerMessage,
         });
      }
   }
   return byModel;
}

/** The names a refused part may be queried by in its file: its source and query names. */
export function exportedRefusals(model: {
   refused?: WireRefusedPart[];
}): Set<string> {
   return new Set(
      (model.refused ?? [])
         .filter((part) => part.exported)
         .flatMap((part) => part.names),
   );
}

/** Each refused source's own declaration text, by the names it declared. */
export function refusedDeclarations(model: {
   refused?: WireRefusedPart[];
}): Map<string, string> {
   const out = new Map<string, string>();
   for (const part of model.refused ?? []) {
      if (part.declaration === undefined) continue;
      for (const name of part.names) out.set(name, part.declaration);
   }
   return out;
}

/**
 * The `package`-scope finding that fails a tolerant load, or undefined when
 * it may serve: `load-curation-refused` when the root `index.malloy` is
 * refused whole (serving the files uncurated would expose what it hides),
 * `load-nothing-servable` when every model is, or is left declaring nothing.
 */
export function packageRefusal(
   models: Pick<LoadPackageOutcome, "models">["models"],
   context: LoadContextForFindings,
): LoadFinding | undefined {
   // Refused whole, or left declaring nothing once its refused parts went.
   const refusedWhole = (m: (typeof models)[number]) =>
      m.refused?.some((part) => part.scope === "model") === true ||
      (m.refused !== undefined &&
         m.refused.length > 0 &&
         (m.sources ?? []).length === 0 &&
         (m.queries ?? []).length === 0);
   const index = models.find((m) => m.modelPath === INDEX_MODEL_NAME);
   let code: "load-curation-refused" | "load-nothing-servable" | undefined;
   if (index !== undefined && refusedWhole(index)) {
      code = "load-curation-refused";
   } else if (models.length > 0 && models.every(refusedWhole)) {
      code = "load-nothing-servable";
   }
   if (code === undefined) return undefined;
   const subject =
      context.versionId !== undefined
         ? `${context.package} ${context.versionId}`
         : context.package;
   return {
      id: loadFindingId({
         environment: context.environment,
         package: context.package,
         versionId: context.versionId,
         scope: "package",
         code,
         subject: context.package,
      }),
      scope: "package",
      cause: context.cause,
      code,
      severity: "error",
      message:
         code === "load-curation-refused"
            ? `${subject} did not load: its ${INDEX_MODEL_NAME}, which decides what the package exposes, is refused`
            : `${subject} did not load: every model in it is refused`,
      why:
         code === "load-curation-refused"
            ? `Without its curation nothing in the package may be served, since serving its files uncurated would expose what ${INDEX_MODEL_NAME} hides. Fix what ${INDEX_MODEL_NAME} reads, or publish a version that does not read it; the next load re-checks it.`
            : `Nothing in the package can answer. Fix what its models read, or publish a version that does not read it; the next load re-checks it.`,
      phase: "load",
      detectedAt: context.detectedAt,
   };
}

/**
 * The findings of a strict load that refused (a publish): one `model`-scope
 * finding per file that did not compile, `load-import-refused` for one whose
 * errors are in a file it imports.
 */
export function strictFindings(
   outcome: Pick<LoadPackageOutcome, "models">,
   context: LoadContextForFindings,
): LoadFinding[] {
   return outcome.models.flatMap((model) => {
      const error = model.compilationError;
      if (!error) return [];
      const problems = (error.malloyProblems ?? []) as {
         code?: string;
         message?: string;
         at?: {
            url?: string;
            range?: { start?: { line: number; character: number } };
         };
      }[];
      const first = problems[0];
      const own = (url: string | undefined) =>
         url !== undefined && decodeURI(url).endsWith(`/${model.modelPath}`);
      const imported = problems.some((p) => p.at && !own(p.at.url));
      const start = first?.at?.range?.start;
      return partFindings(
         {
            scope: "model",
            code: imported
               ? "load-import-refused"
               : first?.code === "failed-to-fetch-table-schema"
                 ? "load-table-missing"
                 : "load-compile-failed",
            names: [],
            ...(first?.code ? { compilerCode: first.code } : {}),
            ...(start ? { at: start } : {}),
         },
         model.modelPath,
         context,
      );
   });
}

/**
 * A table a load could not read, on a dialect whose schema read hides a
 * table the role may not read (Postgres reads columns from
 * `information_schema`, which lists only what the role has a privilege on):
 * when its catalog still has the table, the read was refused for permission,
 * so its parts are `load-table-unreadable` (a revoked grant), not missing.
 * Rewrites those parts in place. A probe that fails leaves a part as it is.
 */
export async function confirmUnreadableTables(
   outcome: Pick<LoadPackageOutcome, "models">,
   lookupConnection: (name: string) => Promise<unknown>,
): Promise<void> {
   for (const model of outcome.models) {
      for (const part of model.refused ?? []) {
         if (
            part.code !== "load-table-missing" ||
            part.connection === undefined ||
            part.table === undefined
         ) {
            continue;
         }
         try {
            const connection = (await lookupConnection(
               part.connection,
            )) as Parameters<typeof boundedRows>[0] & {
               dialectName?: string;
            };
            if (connection.dialectName !== "postgres") continue;
            const literal = `'${part.table.replace(/'/g, "''")}'`;
            // Malloy's Postgres connection reads each row from a `row` column.
            const rows = await boundedRows(
               connection,
               `SELECT json_build_object('present', to_regclass(${literal}) IS NOT NULL) AS row`,
            );
            if (rows[0]?.present === true) part.code = "load-table-unreadable";
         } catch {
            // Unconfirmed: it stays missing.
         }
      }
   }
}
