// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The text of each load finding (docs/inputs.md), by code, in three forms of
 * its source: named (`Source orders reads …`, the stored finding and the
 * logs), anonymous (`A source reads …`, the caller's form `/status` and an
 * error body carry, which names no model entity), and as a clause after a
 * refusal that already names its subject (`Source orders is refused: it
 * reads …`). A leaf module, so `errors.ts` reads it without the binding
 * check's imports.
 */

/** How a finding's text refers to its source. */
interface Subject {
   /** The source as the subject of a clause, lowercase. */
   it: string;
   /** Something of the source (`its input`, `the input of a source`), lowercase. */
   its: (thing: string) => string;
}

function named(name: string): Subject {
   return {
      it: `source ${name}`,
      its: (thing) => `the ${thing} of source ${name}`,
   };
}

const ANONYMOUS: Subject = {
   it: "a source",
   its: (thing) => `the ${thing} of a source`,
};

/** The source a refusal's own prefix already names. */
const REFERRED: Subject = { it: "it", its: (thing) => `its ${thing}` };

/**
 * A source the refused one reads (a join, a base): the refusal's prefix
 * names the source queried, and the finding is another's.
 */
const READ_THROUGH: Subject = {
   it: "a source it reads",
   its: (thing) => `the ${thing} of a source it reads`,
};

const capitalized = (text: string): string =>
   text.charAt(0).toUpperCase() + text.slice(1);

const lowercased = (text: string): string =>
   text.charAt(0).toLowerCase() + text.slice(1);

/**
 * The finding text for one code: naming `source` when it is given, and in
 * the caller's form, `a source`, when it is not.
 */
export function findingWording(
   code: string,
   source?: string,
): { message: string; why: string } {
   const words = wordingFor(
      code,
      source === undefined || source === "" ? ANONYMOUS : named(source),
   );
   return { message: capitalized(words.message), why: words.why };
}

/**
 * The finding's text as a clause about a source a refusal already names
 * (`Source orders is refused: <clause>`), lowercase: `it reads a column its
 * input no longer has.`, `its stored table is past its freshness bound.`
 * With `readThrough`, the finding is a source's the named one reads (a join,
 * a base): `a source it reads reads a column its input no longer has.`
 * Worded for the source-scope codes a refusal carries; a package- or
 * model-scope code has its own error (`MODEL_REFUSED`, `VERSION_LOAD_REFUSED`).
 */
export function refusalClause(
   finding: { code: string; message: string },
   readThrough = false,
): string {
   return lowercased(
      wordingOf(finding, readThrough ? READ_THROUGH : REFERRED).message,
   );
}

/** `finding`'s text in the caller's form, which names no source. */
export function callerWording(finding: { code: string; message: string }): {
   message: string;
   why: string;
} {
   const words = wordingOf(finding, ANONYMOUS);
   return { message: capitalized(words.message), why: words.why };
}

const ANOTHER_KIND = "is now another kind of database.";

/**
 * That a connection is another kind of database than the version was published
 * on. `reader` is what reads through it: `source orders`, `this query`.
 */
export const anotherKindWording = (
   reader: string,
): { message: string; why: string } => ({
   message: `A connection that ${reader} reads through ${ANOTHER_KIND}`,
   why: "Set the connection back to the kind of database that the version was published on, and the version answers again with no reload. Or publish a new version of the package that fits the new database: its table names, its SQL, and the types and functions that it names.",
});

/**
 * By its code, except for a connection of another kind: its code is also that
 * of inputs that could not be checked, and this one was, so its message tells.
 */
const wordingOf = (
   { code, message }: { code: string; message: string },
   s: Subject,
): { message: string; why: string } =>
   message.endsWith(ANOTHER_KIND)
      ? anotherKindWording(s.it)
      : wordingFor(code, s);

function wordingFor(
   code: string,
   s: Subject,
): { message: string; why: string } {
   switch (code) {
      case "load-type-field-missing":
         return {
            message: `${s.it} reads a column its input no longer has.`,
            why: "A column in the version's contract is absent from the table it is bound to. Restore the column, or republish the version to adopt the change.",
         };
      case "load-type-field-mismatch":
         return {
            message: `${s.it} reads a column whose type changed in its input.`,
            why: "A column in the version's contract has another type, a native type that does not hold every value it held, or another number kind in the table it is bound to. Restore the type, or republish the version to adopt it.",
         };
      case "load-type-field-widened":
         return {
            message: `${s.it} reads a column its input widened.`,
            why: "A column in the version's inferred contract widened in the table it is bound to; every value it held is still one it holds. Nothing is refused; republish the version to adopt the wider type.",
         };
      case "load-type-field-narrowed":
         return {
            message: `${s.it} reads a column whose type became narrower in its input.`,
            why: "A column in the version's inferred contract has a narrower type in the table it is bound to, so the table may no longer hold every value that it held before. Nothing is refused; republish the version to adopt the type.",
         };
      case "load-type-field-remapped":
         return {
            message: `${s.it} reads a column this release reads with another spelling of its type.`,
            why: "A column in the version's inferred contract reads, on this release, as another spelling of the same type: a native-type synonym, another case, or another Malloy reading of one native type (a number kind, a zoned timestamp, or `sql native` on one side and a type of its own on the other, a record's or an array's members included). The table did not change; the release that captured the contract read it differently. Nothing is refused: the column is checked as this release reads it. Republish the version to capture the contract on this release.",
         };
      case "load-type-field-precision":
         return {
            message: `${s.it} declares a number over a column wider than a number reads exactly.`,
            why: "A declared `number` reads a bigint, or a decimal beyond 2^53, through Malloy, which rounds values beyond 2^53. Declare an id or an exact amount as `string`.",
         };
      case "load-input-columns-added":
         return {
            message: `${s.its("input")} has columns it did not have when its contract was captured.`,
            why: "The table or query the version's contract is bound to gained columns since the contract was captured. A version's contract is fixed once captured, so an added column is outside it, and nothing is refused: publish a new version to serve it.",
         };
      case "load-table-missing":
         return {
            message: `${s.its("input")} does not exist.`,
            why: "The table the version's contract is bound to was not found. Restore it, or republish the version against the table that replaced it.",
         };
      case "load-sql-refused":
         return {
            message: `The SQL of ${s.its("input")} is refused by its database.`,
            why: "DuckDB cannot run the SQL written in the model's `.sql()`: it does not parse, or, in a version published on DuckDB 1.x, it uses a function that this DuckDB does not have or that does not take the types it is given. The package's author must change the SQL and publish the package again as a new version. The details are in the server log.",
         };
      case "load-virtual-type-conflict":
         return {
            message: `${s.it} declares a column of its input with another type than a source before it.`,
            why: "Two declarations of one virtual() handle type a column differently. The input's contract holds the first type, so only that type is checked against the table; the other declaration is not. Declare the column with one type in every source that reads the handle.",
         };
      case "load-check-incomplete":
         return {
            message: `${s.its("input")} was not fully checked.`,
            why: "The binding check has not read all of the input: it has not run yet since the version was loaded on a DuckDB release that may read a file's types otherwise, the load's deadline passed, or the read failed for now without saying the table is gone or not permitted (the database or its connection was unreachable, busy, out of sessions, rate-limited, resuming, or hit its statement timeout). What it did not read is unknown: the source keeps the verdict it had (a refused source stays refused), and the next check reads it again.",
         };
      case "load-extract-unchecked":
         return {
            message: `${s.it} reads a table for its extract that the version's input contract does not hold.`,
            why: "An earlier release published the version, before 0.30.1 or while the table could not be read, and this server could not read it since, so a change to its columns would go unseen. The server adds the table to the contract once it can read it: make sure that the extract's database answers and that the connection's login may describe the table.",
         };
      case "load-input-type-unchecked":
         return {
            message:
               "A declared input type holds a column the binding check cannot declare.",
            why: "The version's contract is refused, so the version is not loaded. Remove the column from the declared type, or cast it to a type a `type:` can declare (string, number, boolean, date, timestamp), and publish again.",
         };
      case "load-contract-unreadable":
         return {
            message: "The version's input contract could not be read.",
            why: "A later release wrote the contract, in a format that this release does not read. Until it is replaced, the version is held to what its tables hold when it is loaded, and the contract stays as it is. Send the version's contract in a format that this release reads, or serve the version on the release that wrote it.",
         };
      case "load-contract-absent":
         return {
            message:
               "The version has no whole input contract yet. What reads a table or an SQL text whose columns could not be read, or a connection that could not be opened, or is no longer configured, does not answer; where only the database's column types could not be read, it does.",
            why: "A table or an SQL text that the version reads could not be read in full, or a connection could not be opened, or is no longer configured, when its contract was recorded; GET …/contract lists them. They are read again when a query names the version, when the package is reloaded, and when its inputs are checked. A host may also send a whole contract as contractLocation.",
         };
      case "load-binding-record-passed-over":
         return {
            message:
               "A binding record sent with the version was passed over: its host named no input contract.",
            why: "The version was placed or bound with a binding record but its host has named no contractLocation. The record names handles of a contract that only its host has, so nothing it says was applied. Send, beside the record, a contractLocation holding a contract this release reads (GET …/contract answers one).",
         };
      case "load-model-refused":
         return {
            message: "A model file of the version did not compile.",
            why: "The file is refused, and every file that imports it; the rest of the version serves. Publish a version whose files compile.",
         };
      case "load-import-refused":
         return {
            message:
               "A model file of the version imports a file that did not compile.",
            why: "The file is refused with the file it imports; the rest of the version serves. Publish a version whose files compile.",
         };
      case "load-curation-refused":
         return {
            message: "The version's index.malloy did not compile.",
            why: "What the version publishes is unknown, so nothing of it serves. Publish a version whose index.malloy compiles.",
         };
      case "load-table-expired":
         return {
            message: `${s.its("stored table")} is past its freshness bound.`,
            why: "Its table is older than its freshness.max= (or twice its freshness window when it declares none), and the source does not answer live: it is an extract, its freshness.fallback is refuse, or its upstream input is refused. It answers again once a build lands and passes its check.",
         };
      case "load-table-withdrawn":
         return {
            message: `${s.its("stored table")} was taken out of serving.`,
            why: "Its freshness.fallback is refuse, so it never answers live, and its table no longer holds what its contract records (a column or the table changed since its build), or could not be read, so no stored table of it serves. It answers again once a build lands and passes its check, or a read finds it unchanged.",
         };
      case "load-table-entry-missing":
         return {
            message: `The manifest bound to the version binds no table for ${s.its("stored table")}.`,
            why: "The host's bound manifest has no entry for a table the version's build plan holds, so the source answers by its freshness.fallback: live, or refused with load-table-unbuilt when it is refuse. It clears once a bound manifest holds an entry for it that this server binds. If a release before 0.31.0 built the table, and the version was placed here without its manifest, the table is under an address that this server does not look for. Then publish the version again and build it. Or remove the version from this server, and publish it again as an accepted version (strict=false) with the location of its manifest, as a host does when it places one. The host-only manifestEntry names the source and its address.",
         };
      case "load-table-entry-declined":
         return {
            message: `The manifest bound to the version holds an entry for ${s.its("stored table")} that this server did not bind.`,
            why: "The entry is declined (the host-only manifestEntry.declineReason says why: it has no table name or one this server does not put in SQL, it names a table in a storage destination, the plan refuses the source here, the entry's address or connection is not the planned source's, its connection cannot be resolved, or its table name cannot be quoted in the source's dialect), so the source answers by its freshness.fallback: live, or refused with load-table-unbuilt when it is refuse. Sending the same entry again does not change it: correct the entry, or what the reason names, and bind again.",
         };
      case "load-table-unbuilt":
         return {
            message: `No stored table of ${s.it} is built yet.`,
            why: "It never answers live (it is an extract, or its freshness.fallback is refuse), and no table of it has been built or bound here yet. It answers once a build lands and passes its check.",
         };
      case "load-table-unreadable":
         return {
            message: `${s.its("input")} could not be checked.`,
            why: "The binding check could not check the table the version's contract is bound to against its declared type, for a reason other than a missing column or a type mismatch, or an extract it reads was refused with no code of its own. A read the database refused (a revoked grant, a table no longer visible) is load-check-incomplete, not this. It is checked again on the next load.",
         };
      case "load-table-resolves-elsewhere":
         return {
            message: `A table name that ${s.it} uses leads to another table now.`,
            why: "The settings of its connection send the name elsewhere than when the version was published. Set them back, and the version answers again with no reload. Or publish a new version of the package, which reads the table that the name leads to now.",
         };
      case "load-nothing-servable":
         return {
            message: "Every source of the version is refused.",
            why: "Each source reads an input that fails its binding check, or depends on one that does. The version stays loaded and serves again, with no reload, as its inputs pass their check.",
         };
      default:
         if (code.startsWith("extract-")) {
            return {
               message: `The extract ${s.it} reads was refused when the package loaded.`,
               why: "The finding's code says why; /status reports the extract with the finding and its fix. It never answers live, and answers once the package or its origin is fixed.",
            };
         }
         return {
            message: `${s.its("input")} could not be read.`,
            why: "The binding check could not hold the table the version's contract is bound to against its contract. The finding's code says why.",
         };
   }
}
