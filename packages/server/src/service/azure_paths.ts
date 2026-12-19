// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An Azure Blob URL in any spelling an attachment may hold (`https://`,
 * `abfss://<container>@<account>.dfs…/`, short `abfss://<container>/` or
 * `az://<container>/`, or a fully qualified `az://<account host>/…`), its
 * query dropped, as the fully qualified
 * `az://<account>.blob.<suffix>/<container>/<path>` path DuckDB's `azure`
 * extension reads through a secret. A short form takes its account from
 * `accountName`. The account stays in the path, so a secret scoped to it never
 * signs a read of another account's container of the same name. Undefined
 * when the URL names no container or no account, or has a `.` or `..` path
 * segment, which the store resolves after a scope has matched the text.
 */
export function azureQualifiedPath(
   url: string,
   accountName?: string,
): string | undefined {
   const match = /^([a-z][a-z0-9+.-]*):\/\/([^/?#]*)(\/[^?#]*)?/i.exec(url);
   if (!match || hasDotSegment(match[3] ?? "")) return undefined;
   const scheme = match[1].toLowerCase();
   const authority = match[2];
   let rest = match[3] ?? "";
   let host: string | undefined;
   let container: string | undefined;
   const takeContainer = () => {
      const segment = /^\/([^/]+)(\/.*)?$/.exec(rest);
      container = segment?.[1];
      rest = segment?.[2] ?? "";
   };
   if (scheme === "https" || scheme === "http") {
      host = authority;
      takeContainer();
   } else if (scheme === "abfss" || scheme === "abfs") {
      const userinfo = /^([^@]*)@(.*)$/.exec(authority);
      if (userinfo) {
         container = userinfo[1];
         host = userinfo[2];
      } else if (authority.includes(".")) {
         host = authority;
         takeContainer();
      } else {
         container = authority;
      }
   } else if (scheme === "az" || scheme === "azure") {
      if (authority.includes(".")) {
         host = authority;
         takeContainer();
      } else {
         container = authority;
      }
   } else {
      return undefined;
   }
   if (host === undefined && accountName) {
      host = `${accountName}.blob.core.windows.net`;
   }
   if (!host || !container) return undefined;
   host = host.toLowerCase().replace(/^([^.]+)\.(?:blob|dfs)\./, "$1.blob.");
   return `az://${host}/${container}${rest || "/"}`;
}

/** Whether a URL path has a `.` or `..` segment, percent-encoded or not. */
function hasDotSegment(path: string): boolean {
   // Each valid `%XX` escape decoded on its own, so an invalid one elsewhere
   // cannot keep the rest encoded.
   const decoded = path.replace(/%[0-9a-fA-F]{2}/g, (escape) =>
      String.fromCharCode(parseInt(escape.slice(1), 16)),
   );
   return [path, decoded].some((text) =>
      text
         .split(/[/\\]/)
         .some((segment) => segment === "." || segment === ".."),
   );
}
