// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A file an extract reads by URL, as its table name hashes it
 * (docs/extracts.md, "The table's name", the DuckDB row): by its URL, as a
 * warehouse table is by its name, in one normalized form, or refused.
 *
 * - A URL `new URL()` cannot parse, or one with a query string or a
 *   fragment, is refused: a query can carry a credential (a presigned
 *   signature) or name the content (a version), which cannot be told apart.
 * - `http`/`https`: `new URL(url)` with its username and password cleared,
 *   serialized by `toString()`.
 * - Any other scheme: refused when it carries userinfo (in
 *   `abfss://container@account` the userinfo is the container, so it is
 *   neither kept nor cleared), or when the text after `scheme://` holds a
 *   `%` or a `.`/`..` segment, which the parser would rewrite into another
 *   object's key; otherwise `new URL(url).toString()`.
 *
 * What a build reads at the URL (its ETag) is provenance, never the
 * address, so a load needs no network request. A `file://` URL is not
 * read here: it is an absolute path, refused as outside the package.
 */

/** Why a URL cannot name an extract's file. */
export type UrlRefusal = "unparsed" | "query" | "userinfo" | "unnormalized";

/** A URL's scheme, as `scheme://` opens it. */
export const URL_SCHEME = /^[a-z][a-z0-9+.-]*:\/\//i;

/** `url`'s identity, its normalized form, or why it has none. */
export function urlIdentity(
   url: string,
): { identity: string } | { refused: UrlRefusal } {
   let u: URL;
   try {
      u = new URL(url);
   } catch {
      return { refused: "unparsed" };
   }
   if (u.search !== "" || u.hash !== "" || /[?#]/.test(url)) {
      return { refused: "query" };
   }
   if (u.protocol === "http:" || u.protocol === "https:") {
      u.username = "";
      u.password = "";
      return { identity: u.toString() };
   }
   if (u.username !== "" || u.password !== "") return { refused: "userinfo" };
   const rest = url.replace(URL_SCHEME, "");
   if (
      rest.includes("%") ||
      rest.split("/").some((s) => s === "." || s === "..")
   ) {
      return { refused: "unnormalized" };
   }
   return { identity: u.toString() };
}

/** `url` for a message: without its userinfo, query or fragment. */
export function shownUrl(url: string): string {
   try {
      const u = new URL(url);
      u.username = "";
      u.password = "";
      u.search = "";
      u.hash = "";
      return u.toString();
   } catch {
      return url.replace(/[?#].*$/, "").replace(/\/\/[^/@]*@/, "//");
   }
}

/**
 * The `extract-origin-unsupported` refusal of `q`'s read of `url` on `conn`,
 * in the contract's words.
 */
export function urlRefusal(
   refused: UrlRefusal,
   q: string,
   url: string,
   conn: string,
): { code: "extract-origin-unsupported"; message: string; why: string } {
   const shown = shownUrl(url);
   const code = "extract-origin-unsupported" as const;
   switch (refused) {
      case "unparsed":
         return {
            code,
            message: `${q} reads ${shown} on ${conn}, which does not parse as a URL: an extract reads a URL only in a form it can name`,
            why: "an extract's table name hashes a URL as its address, in its normalized form, so one address has one name",
         };
      case "query":
         return {
            code,
            message: `${q} reads the URL ${shown} on ${conn} with a query string: an extract reads a URL without one, and ${conn} carries the credentials`,
            why: "an extract's table name hashes a URL as its address; a query string can carry a credential (a presigned signature) or name the content (a version), which cannot be told apart, so it is neither hashed nor dropped",
         };
      case "userinfo":
         return {
            code,
            message: `${q} reads ${shown} on ${conn} by a URL with userinfo: an extract reads a URL of this scheme without one, and ${conn} carries the credentials`,
            why: "an extract's table name hashes a URL as its address; on this scheme the userinfo can be part of the address (an abfss container) or a credential, which cannot be told apart, so it is neither hashed nor dropped",
         };
      case "unnormalized":
         return {
            code,
            message: `${q} reads ${shown} on ${conn} by a URL with a dot segment or a percent-escape: name the object by its key as written`,
            why: "an extract's table name hashes a URL as its address; a dot segment or an escape would be rewritten into another object's key, so two objects could share one name",
         };
   }
}
