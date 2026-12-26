// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a table's path or a SQL text surely has a credential written into
 * it: a password in a URL, a signed link, or a connection string with a
 * password. Narrow on purpose, since a publish is refused by it: a filter on
 * a column named `password`, a link with a `token`, or a password that is a
 * placeholder is not one. It lets through a password that looks like one of
 * these: one with `<`, `>`, `[`, `]`, `{` or `}` in it, one that begins with
 * `$`, or with a port and a comma. Text on its way out is masked by `redactSecrets`,
 * whose net is wide.
 */
export function hasCredential(text: string): boolean {
   const links = (text.match(/:\/\/[^\s'"]+/g) ?? []).flatMap((run) =>
      run.split("://"),
   );
   return (
      links.some((link) => hasPassword(link) || isSigned(link)) ||
      (text.match(QUOTED_OR_COMMENT) ?? []).some(
         (part) =>
            /^['$]/.test(part) &&
            isConnectionString(part.replace(/^('|\$\$)|('|\$\$)$/g, "")),
      )
   );
}

/** What an author does about such a text. It names nothing of the text itself. */
export const INSTEAD_OF_CREDENTIAL =
   "Give a connection the credentials, and write the plain table or path in the model. A signed Azure link goes into the connection's `sasUrl`. For a signed link to somebody else's S3 or Google Cloud Storage bucket, or a password in a web address, copy the file into the package or into storage of your own.";

/** `user:password@`, before any path. After a host, `:443,` is a port. */
function hasPassword(link: string): boolean {
   const password = /^[^:/@?#]*:([^/@?#]+)@/.exec(link)?.[1];
   return (
      password !== undefined &&
      !/^\d+[,;]/.test(password) &&
      !isPlaceholder(password)
   );
}

/** Stands for a password: `***`, `<password>`, `${PASSWORD}`, a pattern. */
const isPlaceholder = (password: string): boolean =>
   /^[*%]+$|^\$|[[\]<>{}]/.test(password);

/** Signed as S3, Google Cloud Storage or Azure signs a link. */
function isSigned(link: string): boolean {
   const names = new Set(
      link
         .slice(link.indexOf("?") + 1)
         .split("&")
         .map((parameter) => parameter.split("=")[0].toLowerCase()),
   );
   const has = (...all: string[]) => all.every((name) => names.has(name));
   return (
      has("x-amz-signature") ||
      has("x-goog-signature") ||
      has("signature", "expires") ||
      has("sig", "sv")
   );
}

/**
 * SQL's quoted texts and names, a doubled quote in one included, and its
 * comments, so that an apostrophe in a comment opens no text. One that never
 * ends runs to the end: the match takes linear time.
 */
const QUOTED_OR_COMMENT =
   /'(?:[^']|'')*(?:'|$)|\$\$[\s\S]*?(?:\$\$|$)|"[^"]*(?:"|$)|--[^\n]*|\/\*[\s\S]*?(?:\*\/|$)/g;
const NAMES_A_SERVER =
   /(?:^|[\s;'])(?:host|hostaddr|server|data source|dbname|database|user|user id|uid)\s*=/i;
/** In a quoted text, a quote around the value is doubled. */
const PASSWORD = /(?:^|[\s;'])(?:password|pwd)\s*=\s*(?:'')?([^\s;']+)/i;

function isConnectionString(text: string): boolean {
   const password = PASSWORD.exec(text)?.[1];
   return (
      password !== undefined &&
      !isPlaceholder(password) &&
      NAMES_A_SERVER.test(text)
   );
}
