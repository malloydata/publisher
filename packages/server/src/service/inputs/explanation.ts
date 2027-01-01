// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What is said of a broken input, in two parts. The operator's names the
 * connection, the table and its columns. The caller's names the source that
 * was asked for and those of its fields that the caller may list, and never
 * says that there are others.
 *
 * Pure: the judge's finding and the compiled source go in.
 */

import { getDialect } from "@malloydata/malloy";
import { anotherKindWording, findingWording } from "../../finding_wording";
import { redactSecrets } from "../../redaction";
import { affectedFields, columnKey } from "./affected_fields";
import {
   declaredProblemCode,
   type FindingDraft,
   missingNotes,
   ONE_NAME_WHY,
   USER_TYPE_CODES,
} from "./binding_check";
import type { ContractRelease, InputContract } from "./contract";
import type { BrokenColumn, Finding } from "./judge";

/** An input the judge found broken. */
export interface BrokenInput {
   input: InputContract;
   /** The release that captured the contract. */
   capturedBy?: ContractRelease;
   finding: Finding;
   /** When its schema last changed, as far as checks have seen. */
   changedAt?: Date;
}

/** A field a caller may list, as the API has it. */
type AffectedField = NonNullable<FindingDraft["fields"]>[number];

/** The caller's part: a finding with no operator's detail. */
type CallerFinding = Omit<FindingDraft, "detail"> &
   Required<Pick<FindingDraft, "fixedBy">>;

/**
 * The operator's part, about the source `sourceName` that reads the input: a
 * finding for the columns that are gone, and another for those of another type.
 */
export function operatorFindings(
   broken: BrokenInput,
   sourceName: string,
): FindingDraft[] {
   const { finding } = broken;
   if (finding.kind !== "columns") return [operatorFinding(broken, sourceName)];
   const isGone = ({ found }: BrokenColumn) => found === undefined;
   return [
      finding.columns.filter(isGone),
      finding.columns.filter((column) => !isGone(column)),
   ].flatMap((columns) =>
      columns.length === 0
         ? []
         : [
              operatorFinding(
                 { ...broken, finding: { kind: "columns", columns } },
                 sourceName,
              ),
           ],
   );
}

export function operatorFinding(
   { input, finding, capturedBy }: BrokenInput,
   sourceName: string,
): FindingDraft {
   const { fixedBy: _, ...said } = saidOf(finding, sourceName);
   return {
      ...said,
      why: [
         said.why,
         ...differences(input, finding),
         ...notesOfGone(input, finding, capturedBy),
      ].join(" "),
      detail: {
         ...operatorDetail(input),
         ...(finding.kind === "columns"
            ? { tableColumns: finding.columns.map((c) => c.name) }
            : {}),
         ...(input.origin === "declared" ? compilerCodeOf(said.code) : {}),
      },
   };
}

/** Malloy's own code for a column that a declared type names and `code` is about. */
function compilerCodeOf(code: string): { compilerCode?: string } {
   const compilerCode = USER_TYPE_CODES.find(
      (each) => declaredProblemCode(each) === code,
   );
   return compilerCode ? { compilerCode } : {};
}

/** What its author can write where SQL on DuckDB lost columns. It names none of them. */
export const notesOfGone = (
   input: InputContract,
   finding: Finding,
   capturedBy: ContractRelease | undefined,
): string[] => {
   const gone =
      finding.kind === "columns"
         ? finding.columns.filter(({ found }) => found === undefined)
         : [];
   return gone.length === 0
      ? []
      : missingNotes(
           input,
           gone.map(({ name }) => name),
           capturedBy,
        );
};

/** What only the operator is told of `input`: where it is, with no credential that a path holds. */
export function operatorDetail(
   input: InputContract,
): NonNullable<FindingDraft["detail"]> {
   const handle = redactSecrets(input.handle, "operator");
   return {
      provider: "runtime-default",
      virtualName: handle,
      contractOrigin: input.origin,
      connection: input.connectionName,
      ...(input.kind === "sql" ? {} : { table: handle }),
   };
}

/**
 * The caller's part, for a query on `source` that reads the inputs of
 * `broken`, of which there is at least one. A source with an access rule
 * names no field, whichever column broke, nor does one that goes unnamed.
 */
export function callerFinding(
   broken: readonly BrokenInput[],
   source: { name: string | undefined; def: unknown; hasAccessRule: boolean },
): CallerFinding {
   // An input that cannot be read at all says more than one of its columns.
   const whole = broken.find((b) => b.finding.kind !== "columns");
   const columns = broken.flatMap(({ input, finding, changedAt }) =>
      whole === undefined && finding.kind === "columns"
         ? finding.columns.map((column) => ({
              key: columnKey(input, column.name),
              column,
              types: malloyTypes(input, column),
              changedAt,
           }))
         : [],
   );
   const affected =
      source.hasAccessRule || source.name === undefined
         ? []
         : affectedFields(source.def, new Set(columns.map((c) => c.key)));
   const types = new Map(columns.map((c) => [c.key, c.types]));
   const fields: AffectedField[] = affected.map((f) => ({
      name: f.name,
      ...(f.columnListed ? types.get(f.column) : {}),
   }));
   // What is said comes from the columns that are shown, and the time from
   // those the named fields read: more would tell that there are others.
   const read = new Set(affected.map((f) => f.column));
   const listed = new Set(
      affected.filter((f) => f.columnListed).map((f) => f.column),
   );
   const told = whole
      ? [whole]
      : columns.filter((c) => read.size === 0 || read.has(c.key));
   const changed = told.flatMap((c) => c.changedAt?.getTime() ?? []);
   const said = saidOf(
      whole?.finding ?? {
         kind: "columns",
         columns: columns.filter((c) => listed.has(c.key)).map((c) => c.column),
      },
      source.name,
   );
   return {
      ...said,
      ...(fields.some((f) => f.expected && f.expected === f.found)
         ? {
              why: `${said.why} Where the two types are the same, the database's own type now holds less.`,
           }
         : {}),
      ...(whole === undefined && listed.size === 0
         ? {
              message: `Something that ${readerNamed(source.name)} reads has changed.`,
              why: "Put back what was changed, or publish a new version of the package that fits the data as it is now.",
           }
         : {}),
      ...(fields.length > 0 ? { fields } : {}),
      ...(changed.length > 0
         ? { changedAt: new Date(Math.max(...changed)).toISOString() }
         : {}),
   };
}

/** What differs, in the database's own words. */
function differences(input: InputContract, finding: Finding): string[] {
   switch (finding.kind) {
      case "columns":
         return finding.columns.map(
            ({ name, expected, found, unlisted, shared }) =>
               shared
                  ? `The input had several columns named ${name}, and has fewer now.`
                  : found === undefined
                    ? `Column ${name}, of type ${expected}, is ${unlisted ? "no longer listed by the database's catalog" : "gone"}.`
                    : `Column ${name} was ${expected} and is ${found} now.`,
         );
      case "dialect_changed":
         return [
            `The connection was ${finding.expected} and is ${finding.found} now.`,
         ];
      case "resolves_elsewhere": {
         const [asked, held, now] = [
            finding.asked,
            finding.held,
            finding.now,
         ].map((path) => path && redactSecrets(path, "operator"));
         return [
            `On connection ${input.connectionName}, ${asked} was read at ${held}, and leads to ${now ?? "no table"} now.`,
         ];
      }
      default:
         return [];
   }
}

/** A column's types as Malloy names them: the database's own are the operator's. */
function malloyTypes(
   input: InputContract,
   column: BrokenColumn,
): Omit<AffectedField, "name"> {
   const { dialect } = (input.schema ?? {}) as { dialect?: string };
   const expected =
      input.columns.find((c) => c.name === column.name)?.type ?? "sql native";
   return column.found === undefined
      ? { expected }
      : { expected, found: malloyType(column.found, dialect) };
}

function malloyType(native: string, dialect: string | undefined): string {
   // Malloy may read a list as its element, so a nested type is told by its text.
   if (/\[\d*\]$|^(ARRAY|LIST)\b/i.test(native)) return "array";
   if (/^(STRUCT|RECORD|ROW)\b/i.test(native)) return "record";
   return dialect === undefined
      ? "sql native"
      : getDialect(dialect).sqlTypeToMalloyType(native).type;
}

/** What reads the input, in a sentence. */
export const readerNamed = (sourceName: string | undefined): string =>
   sourceName === undefined ? "this query" : `source ${sourceName}`;

/**
 * What a caller hears of a package with no version whose connection no longer fits what
 * it was loaded for: as of a version, but a reload repairs it.
 */
export const changedSinceLoad = (
   finding: Extract<
      Finding,
      { kind: "dialect_changed" | "resolves_elsewhere" }
   >,
   sourceName: string | undefined,
): FindingDraft => ({
   ...saidOf(finding, sourceName),
   why:
      finding.kind === "dialect_changed"
         ? "Set the connection back to the kind of database that the package was loaded on, and the package answers again with no reload. Or change its files to fit the new database, and reload the package."
         : "The settings of its connection send the name elsewhere than when the package was loaded. Set them back, and the package answers again with no reload. Or reload the package, which then reads the table that the name leads to now.",
});

/** What both parts say: what is wrong, how to repair it, and who can. */
function saidOf(
   finding: Finding,
   /** Undefined for a source that is not named to the caller. */
   sourceName: string | undefined,
): Omit<CallerFinding, "fields" | "changedAt"> {
   const said = {
      scope: "source",
      severity: "error",
      ...(sourceName !== undefined && { location: { sourceName } }),
   } as const;
   const reader = readerNamed(sourceName);
   switch (finding.kind) {
      case "columns": {
         const { columns } = finding;
         // One that is gone or changed says more, and only its owner can cure it.
         if (columns.length > 0 && columns.every((c) => c.unlisted)) {
            return {
               ...said,
               cause: "origin",
               code: "load-type-field-missing",
               fixedBy: "operator",
               message: `Something that ${reader} reads has changed: the database's catalog no longer lists a column of its input.`,
               why: "If the connection's login may no longer see the column, give it that right back, or publish a new version of the package, which accepts the column as it is. If the column was dropped, put it back, or publish a new version that does not read it.",
            };
         }
         if (columns.some((c) => c.shared)) {
            return {
               ...said,
               cause: "origin",
               code: "load-type-field-missing",
               fixedBy: "author",
               message: `Something that ${reader} reads has changed: one of several columns of one name is gone from its input.`,
               why: ONE_NAME_WHY,
            };
         }
         const gone = columns.some((c) => c.found === undefined);
         return {
            ...said,
            cause: "origin",
            code: gone ? "load-type-field-missing" : "load-type-field-mismatch",
            fixedBy: "data_owner",
            message: gone
               ? `Something that ${reader} reads has changed: a column is gone from its input.`
               : `Something that ${reader} reads has changed: the type of a column in its input.`,
            why: "Put the column back as it was, or publish a new version of the package that fits the table as it is now.",
         };
      }
      case "gone":
         return {
            ...said,
            cause: "origin",
            code: "load-table-missing",
            fixedBy: "data_owner",
            message: `An input of ${reader} is gone, or this login may no longer read it.`,
            why: "Put the table back or let the login read it, or publish a new version of the package that does not read it.",
         };
      case "sql_refused":
         return {
            ...said,
            cause: "origin",
            code: "load-sql-refused",
            fixedBy: "author",
            ...findingWording("load-sql-refused", sourceName),
         };
      case "refused_before":
         return {
            ...said,
            cause: finding.cause,
            code: finding.code,
            fixedBy: "operator",
            message: `An input of ${reader} was refused before the server was upgraded, and no check has read it since.`,
            why: "The next check that reads the input decides. If none can, let the connection's login read it, or publish a new version of the package.",
         };
      case "connection_removed":
         return {
            ...said,
            cause: "connection",
            code: "load-table-unreadable",
            fixedBy: "operator",
            message: `A connection that ${reader} reads through was removed.`,
            why: "Add the connection again under the same name, or publish a new version of the package that does not use it.",
         };
      case "resolves_elsewhere":
         return {
            ...said,
            cause: "connection",
            code: "load-table-resolves-elsewhere",
            fixedBy: "operator",
            ...findingWording("load-table-resolves-elsewhere", sourceName),
            message: `A table name that ${reader} uses leads to another table now.`,
         };
      case "dialect_changed":
         return {
            ...said,
            cause: "connection",
            code: "load-table-unreadable",
            fixedBy: "operator",
            ...anotherKindWording(reader),
         };
   }
}
