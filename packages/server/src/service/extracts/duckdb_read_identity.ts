// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a DuckDB origin's `.table()` read names, as an extract's table name
 * hashes it: the dataset part the connection's own identity (its name and
 * attachments) cannot carry, because a DuckDB read can name a file.
 *
 * - **A file inside the package**, by a path relative to the package root
 *   (a glob included): its package-relative path, and each file it matches
 *   with its size and SHA-256, so an edited file is another dataset. The
 *   digests are kept in a cache the caller holds per package version, so a
 *   version's files are hashed once.
 * - **A URL** (`https://`, `s3://`, `gs://`, …): the URL alone, any
 *   userinfo (a credential, never part of the address) stripped. What it
 *   served is the build's provenance (its ETag), not the address. A URL
 *   with a query string is refused: a query can carry a credential (a
 *   presigned signature) or name the content (a version), and the two
 *   cannot be told apart, so neither is hashed nor dropped. (A URL is
 *   refused through a `publisher` proxy, by the describe route.)
 * - **A table**: `database.schema.table`, every part named.
 *
 * Refused: an absolute local path, or a relative one that leaves the package
 * (by `..` or through a link), which names a file outside what the package
 * versions; a table that does not name its database and schema; and a path
 * that matches no file.
 */

import { createHash } from "crypto";
import * as fs from "fs";
import * as path from "path";
import {
   GLOB_CHARS,
   filePathOf,
   namesFile,
   tableParts,
   URL_SCHEME,
} from "./duckdb_describe";
import {
   type ExtractFinding,
   type ExtractTarget,
   targetFields,
   targetText,
} from "./extract_findings";

/** One file a read matches: its package-relative path, size and SHA-256. */
export interface FileDigest {
   readonly path: string;
   readonly size: number;
   readonly sha256: string;
}

/** What a DuckDB read names, for an extract's table name. */
export type DuckdbReadIdentity =
   | {
        readonly kind: "file";
        /** The read's path, package-relative, `/`-separated. */
        readonly path: string;
        /** Every file it matches, by path. */
        readonly files: readonly FileDigest[];
     }
   | { readonly kind: "url"; readonly url: string }
   | { readonly kind: "table"; readonly table: string };

/** Why a read cannot be identified, and what to name instead. */
export interface DuckdbReadRefusal {
   readonly refused:
      | "absolute_path"
      | "outside_package"
      | "no_file"
      | "url_query"
      | "url_unreadable"
      | "url_userinfo"
      | "url_unnormalized"
      | "unqualified_table";
   /** What the read leaves unnamed, for `extract-table-unqualified`. */
   readonly part: string;
}

/** The digests a caller keeps for one package version. */
export type FileDigestCache = Map<string, FileDigest>;

/** A DuckDB glob (`*`, `**`, `?`, `[…]`, `{a,b}`) as a regular expression over `/` paths. */
export function globRegExp(glob: string): RegExp {
   let out = "";
   for (let i = 0; i < glob.length; i++) {
      const c = glob[i];
      if (c === "*") {
         if (glob[i + 1] === "*") {
            i++;
            if (glob[i + 1] === "/") {
               i++;
               out += "(?:.*/)?";
            } else out += ".*";
         } else out += "[^/]*";
      } else if (c === "?") out += "[^/]";
      else if (c === "[") {
         const end = glob.indexOf("]", i + 1);
         if (end < 0) out += "\\[";
         else {
            const body = glob.slice(i + 1, end).replace(/^!/, "^");
            out += `[${body.replace(/\\/g, "\\\\")}]`;
            i = end;
         }
      } else if (c === "{") {
         const end = glob.indexOf("}", i + 1);
         if (end < 0) out += "\\{";
         else {
            out += `(?:${glob
               .slice(i + 1, end)
               .split(",")
               .map((a) => a.replace(/[.+^$()|\\]/g, "\\$&"))
               .join("|")})`;
            i = end;
         }
      } else out += c.replace(/[.+^$()|\\]/g, "\\$&");
   }
   return new RegExp(`^${out}$`);
}

/** Every file under `root`'s directory `dir` (package-relative, `/`), links not followed out. */
function walk(root: string, dir: string, out: string[]): void {
   let entries: fs.Dirent[];
   try {
      entries = fs.readdirSync(path.join(root, dir), { withFileTypes: true });
   } catch {
      return;
   }
   for (const e of entries) {
      const rel = dir === "" ? e.name : `${dir}/${e.name}`;
      if (e.isDirectory()) walk(root, rel, out);
      else if (e.isFile() || e.isSymbolicLink()) out.push(rel);
   }
}

/** Whether `abs` resolves (links followed) inside `root`. */
function inside(root: string, abs: string): boolean {
   let real: string;
   try {
      real = fs.realpathSync(abs);
   } catch {
      return false;
   }
   const realRoot = fs.realpathSync(root);
   const rel = path.relative(realRoot, real);
   return rel !== "" && !rel.startsWith("..") && !path.isAbsolute(rel);
}

/** `file`'s size and SHA-256, from `cache` when it holds the file at this size and time. */
async function digest(
   root: string,
   rel: string,
   cache: FileDigestCache | undefined,
): Promise<FileDigest> {
   const abs = path.join(root, rel);
   const stat = fs.statSync(abs);
   const key = `${rel}\u0000${stat.size}\u0000${stat.mtimeMs}`;
   const held = cache?.get(key);
   if (held) return held;
   const hash = createHash("sha256");
   await new Promise<void>((resolve, reject) => {
      fs.createReadStream(abs)
         .on("data", (chunk) => hash.update(chunk))
         .on("end", () => resolve())
         .on("error", reject);
   });
   const d = { path: rel, size: stat.size, sha256: hash.digest("hex") };
   cache?.set(key, d);
   return d;
}

/**
 * What the DuckDB read `tablePath` names, for a package rooted at
 * `packageRoot`, or why it cannot be named. `cache` holds the digests of one
 * package version.
 */
export async function duckdbReadIdentity(
   tablePath: string,
   packageRoot: string,
   cache?: FileDigestCache,
): Promise<DuckdbReadIdentity | DuckdbReadRefusal> {
   if (URL_SCHEME.test(tablePath)) {
      if (/^file:\/\//i.test(tablePath)) {
         return { refused: "absolute_path", part: "path inside the package" };
      }
      return urlIdentity(tablePath);
   }
   if (!namesFile(tablePath)) {
      const parts = tableParts(tablePath);
      if (parts.length < 3) {
         return {
            refused: "unqualified_table",
            part: parts.length === 2 ? "database" : "database and schema",
         };
      }
      return { kind: "table", table: parts.join(".") };
   }
   // `"x"."csv"` reads the file `x.csv`, as DuckDB's replacement scan joins it.
   const filePath = filePathOf(tablePath);
   if (
      path.isAbsolute(filePath) ||
      /^[A-Za-z]:[\\/]/.test(filePath) ||
      filePath.startsWith("~")
   ) {
      return { refused: "absolute_path", part: "path inside the package" };
   }
   const normalized = path.posix.normalize(filePath.replace(/\\/g, "/"));
   if (normalized === ".." || normalized.startsWith("../")) {
      return { refused: "outside_package", part: "path inside the package" };
   }
   const root = path.resolve(packageRoot);
   let matched: string[];
   if (GLOB_CHARS.test(normalized)) {
      // Walk from the glob's fixed directory, never above the root.
      const fixed = normalized
         .split("/")
         .slice(0, -1)
         .filter(
            (_, i, a) => !a.slice(0, i + 1).some((s) => GLOB_CHARS.test(s)),
         )
         .join("/");
      const all: string[] = [];
      walk(root, fixed, all);
      const re = globRegExp(normalized);
      matched = all.filter((f) => re.test(f));
   } else {
      matched = fs.existsSync(path.join(root, normalized)) ? [normalized] : [];
   }
   if (matched.some((f) => !inside(root, path.join(root, f)))) {
      return { refused: "outside_package", part: "path inside the package" };
   }
   if (matched.length === 0) {
      return { refused: "no_file", part: "path inside the package" };
   }
   const files: FileDigest[] = [];
   for (const f of matched.sort()) files.push(await digest(root, f, cache));
   return { kind: "file", path: normalized, files };
}

/**
 * A URL's identity, or why it has none:
 *
 * - refused when `new URL()` cannot parse it, or it carries a query string
 *   or a fragment;
 * - `http`/`https`: the normalized `toString()` form with any userinfo (a
 *   credential, never part of the address) cleared;
 * - any other scheme (`s3`, `gs`, `az`, `abfss`, `hf`, …): refused when it
 *   carries userinfo, which may be part of the address (`abfss://container@
 *   account`) or a credential, so it is neither kept nor cleared; refused
 *   when its text has a dot segment (`.`/`..`) or a percent-escape, which
 *   the parser would rewrite into another object's key; otherwise its
 *   `toString()` form.
 */
function urlIdentity(
   tablePath: string,
): DuckdbReadIdentity | DuckdbReadRefusal {
   let u: URL;
   try {
      u = new URL(tablePath);
   } catch {
      return { refused: "url_unreadable", part: "URL that parses" };
   }
   if (u.search !== "" || u.hash !== "" || /[?#]/.test(tablePath)) {
      return { refused: "url_query", part: "URL without a query string" };
   }
   if (u.protocol === "http:" || u.protocol === "https:") {
      u.username = "";
      u.password = "";
      return { kind: "url", url: u.toString() };
   }
   if (u.username !== "" || u.password !== "") {
      return { refused: "url_userinfo", part: "URL without userinfo" };
   }
   const rest = tablePath.replace(URL_SCHEME, "");
   if (
      rest.includes("%") ||
      rest.split("/").some((s) => s === "." || s === "..")
   ) {
      return { refused: "url_unnormalized", part: "URL as its object's key" };
   }
   return { kind: "url", url: u.toString() };
}

/**
 * `tablePath` for a message: a URL without its query or fragment, its
 * userinfo shown as `<userinfo>` (so `abfss://<userinfo>@account/…` still
 * says which URL it was, and never shows a credential).
 */
export function shownPath(tablePath: string): string {
   if (!URL_SCHEME.test(tablePath)) return tablePath;
   try {
      const u = new URL(tablePath);
      const userinfo = u.username !== "" || u.password !== "";
      u.username = "";
      u.password = "";
      u.search = "";
      u.hash = "";
      return userinfo
         ? `${u.protocol}//<userinfo>@${u.host}${u.pathname}`
         : u.toString();
   } catch {
      return tablePath
         .replace(/[?#].*$/, "")
         .replace(/\/\/[^/@]*@/, "//<userinfo>@");
   }
}

/** Where a refused read is declared, for its finding. */
export interface DuckdbReadContext {
   readonly connectionName: string;
   readonly target?: ExtractTarget;
   readonly file?: string;
}

/**
 * The finding that refuses a DuckDB read `tablePath`, in the contract's
 * wording: `extract-file-outside-package` for an absolute path or one that
 * leaves the package, `extract-table-unqualified` for a table that does not
 * name its database and schema, and `extract-origin-unreachable` for a path
 * that matches no file.
 */
export function duckdbReadFinding(
   tablePath: string,
   refusal: DuckdbReadRefusal,
   ctx: DuckdbReadContext,
): ExtractFinding {
   const q =
      ctx.target !== undefined ? targetText(ctx.target) : "the extract query";
   const conn = ctx.connectionName;
   const location = {
      ...(ctx.file !== undefined ? { file: ctx.file } : {}),
      ...targetFields(ctx.target),
   };
   switch (refusal.refused) {
      case "url_userinfo":
         return {
            code: "extract-origin-unsupported",
            severity: "error",
            location,
            message: `${q} reads ${shownPath(tablePath)} on ${conn} by a URL with userinfo: an extract reads a URL of this scheme without one, and ${conn} carries the credentials`,
            why: "an extract's table name hashes a URL as its address; on this scheme the userinfo can be part of the address (an abfss container) or a credential, which cannot be told apart, so it is neither hashed nor dropped",
            fix: [],
         };
      case "url_unnormalized":
         return {
            code: "extract-origin-unsupported",
            severity: "error",
            location,
            message: `${q} reads ${shownPath(tablePath)} on ${conn} by a URL with a dot segment or a percent-escape: name the object by its key as written`,
            why: "an extract's table name hashes a URL as its address; a dot segment or an escape would be rewritten into another object's key, so two objects could share one name",
            fix: [],
         };
      case "url_unreadable":
         return {
            code: "extract-origin-unsupported",
            severity: "error",
            location,
            message: `${q} reads ${shownPath(tablePath)} on ${conn}, which does not parse as a URL: an extract reads a URL only in a form it can name`,
            why: "an extract's table name hashes a URL as its address, in its normalized form, so one address has one name",
            fix: [],
         };
      case "url_query":
         return {
            code: "extract-origin-unsupported",
            severity: "error",
            location,
            message: `${q} reads the URL ${shownPath(tablePath)} on ${conn} with a query string: an extract reads a URL without one, and ${conn} carries the credentials`,
            why: "an extract's table name hashes a URL as its address; a query string can carry a credential (a presigned signature) or name the content (a version), which cannot be told apart, so it is neither hashed nor dropped",
            fix: [],
         };
      case "absolute_path":
      case "outside_package":
         return {
            code: "extract-file-outside-package",
            severity: "error",
            location,
            message: `${q} reads the file ${tablePath} on ${conn}, outside the package: an extract reads a file by a path inside the package or by a URL`,
            why: "an extract's table name hashes a file by its path in the package and its content, which a file outside the package does not have: the same path can hold other data on another server, or tomorrow",
            fix: [],
         };
      case "unqualified_table": {
         const parts = tableParts(tablePath);
         const qualified = [
            ...(parts.length < 3 ? ["<database>"] : []),
            ...(parts.length < 2 ? ["<schema>"] : []),
            ...parts,
         ].join(".");
         return {
            code: "extract-table-unqualified",
            severity: "error",
            location,
            message: `${q} reads ${tablePath} on ${conn} without naming its ${refusal.part}: an extract's table name hashes the dataset ${conn} reaches, never a default schema or search path, so name the table in full, as ${conn}.table('${qualified}')`,
            why: "an extract that read whatever a session default points at could change its rows with no change to its name",
            fix: [],
         };
      }
      default:
         return {
            code: "extract-origin-unreachable",
            severity: "error",
            location,
            message: `${conn} could not describe ${q}: ${tablePath} matches no file in the package`,
            why: "an extract's types and collations are read from its origin; it never falls back to Malloy's own types",
            fix: [],
         };
   }
}
