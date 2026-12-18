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
 * when the URL names no container, or no account.
 */
export function azureQualifiedPath(
   url: string,
   accountName?: string,
): string | undefined {
   const match = /^([a-z][a-z0-9+.-]*):\/\/([^/?#]*)(\/[^?#]*)?/i.exec(url);
   if (!match) return undefined;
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
