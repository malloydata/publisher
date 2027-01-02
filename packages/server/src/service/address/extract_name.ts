// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The physical name of an extract's table: generational and content-hashed.
 *
 * The hash covers what the table's rows are made of, and nothing else:
 *
 * - the extract query's text and its ancestors' (canonical: code tokens
 *   only, extract_scan.ts), so an edited query, or an edited source it reads,
 *   builds a new table, while a comment, a doc note or a moved file does not;
 * - its `into=` target;
 * - the identity of each connection it reads: the host's fingerprint, else
 *   the data-locating fields of its configuration, never a credential
 *   (extracts/extract_connection_identity.ts), so pointing a connection at other data
 *   re-addresses the extract and rotating its password or key does not;
 * - the package files it reads, each by path and content;
 * - the address of each extract whose copy it reads, so a chained extract
 *   moves when anything under it does;
 * - the environment and package, so a table is reused only within its own
 *   package (two packages with one query pay for two tables).
 *
 * Not the package version, so a new version with an unchanged query reuses
 * the table; not the SQL Malloy emits, so a Publisher or Malloy upgrade does
 * not re-address it.
 */

import { digest, short } from "./digest";

/** Bumped only to re-address every extract on purpose. */
const NAME_SCHEME = "publisher-extract/1";

export interface ExtractNameInput {
   environmentName: string;
   packageName: string;
   /** What it hashes of the extract's declaration (extract_scan.ts's `ExtractDeclaration`). */
   declaration: {
      connection: string;
      target: string;
      queryText: string;
      /** As the scan records them; `name` and `text` are hashed. */
      ancestors: readonly { name: string; text: string; modelPath?: string }[];
      readsConnections: readonly string[];
   };
   /** Each connection it reads, by name: its identity (extracts/extract_connection_identity.ts), or undefined when it does not resolve. */
   connectionIdentities: Readonly<Record<string, string | undefined>>;
   /**
    * The package files it reads (a DuckDB file by a package-relative path),
    * each pattern's matched files by path, size and sha256: a file is named
    * by its content, never its server's path.
    */
   files?: readonly string[];
   /**
    * Each extract whose copy it reads, by its target (`<connection>.<target>`)
    * and address: a chained extract moves when anything under it does.
    */
   upstreams?: readonly { target: string; address: string }[];
}

/** `<target>__x<16 hex>`, lower case: the extract's table in its destination schema. */
export function extractPhysicalName(input: ExtractNameInput): string {
   const d = input.declaration;
   const hash = short(
      digest([
         NAME_SCHEME,
         input.environmentName,
         input.packageName,
         d.connection.toLowerCase(),
         d.target.toLowerCase(),
         d.queryText,
         d.ancestors.map((a) => [a.name, a.text]),
         d.readsConnections.map((c) => [
            c,
            input.connectionIdentities[c] ?? null,
         ]),
         // Only when it reads one, so no other address moves.
         ...(input.files?.length ? [["files", [...input.files].sort()]] : []),
         // Likewise, only when it reads another extract.
         ...(input.upstreams?.length
            ? [
                 [
                    "upstreams",
                    input.upstreams
                       .map((u) => [u.target.toLowerCase(), u.address])
                       .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)),
                 ],
              ]
            : []),
      ]),
      16,
   );
   return `${d.target.toLowerCase()}__x${hash}`;
}
