// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's answers for its stored tables' text addresses
 * (`BuildPlanPackage.storedAddressPort`): each definition's text, read by the
 * walk an extract's address reads; each connection's `storedIdentity/1`,
 * read from the connection as built; and each package file a source reads,
 * by content in a published version (the hashes it was published with),
 * else by path.
 */

import type { Connection } from "@malloydata/malloy";
import * as path from "path";
import type { components } from "../api";
import {
   storedIdentity,
   type UnknownConnectionKeys,
} from "./address/stored_identity";
import { connectionConfigOf, connectionTypeOf } from "./connection_type";
import { storedDeclarationTexts } from "./extracts/extract_scan";
import type { StoredAddressPort } from "./materialization/domain/plan_input";
import { recordedDriverDigest } from "./secret_free_digest";
import type { VersionFiles } from "./versions/package_content_hash";
import { selectFiles } from "./versions/version_file_hashes";

type ApiConnection = components["schemas"]["Connection"];

/**
 * The package's DuckDB sandbox: the one connection that reads the package's
 * files by a relative path, from the package's (a published version's)
 * directory. An environment's own DuckDB connection resolves a relative path
 * against the environment's directory (`workingDirectory`,
 * connection_config.ts), never a version's, so a path it reads names one
 * file whichever version reads it, and is hashed by path.
 */
const SANDBOX_CONNECTION = "duckdb";

/** Connection `name`'s stored identity, from `connection` as built. */
export function connectionStoredIdentity(
   name: string,
   connection: Connection,
   unknownKeys: UnknownConnectionKeys,
): string {
   const config =
      (connectionConfigOf(connection) as ApiConnection | undefined) ??
      ({ name, type: connectionTypeOf(connection) } as ApiConnection);
   return storedIdentity(config, {
      driverDigest: () => recordedDriverDigest(connection),
      unknownKeys,
   });
}

/**
 * The patterns a sandbox table read names, package-relative, or none when it
 * names no file of the package: one path, glob or directory, or a list of
 * them (`['a.csv', 'b.csv']`); DuckDB's table path keeps a file's quotes,
 * each doubled quote inside them read as one.
 */
function packagePatternsOf(root: string, written: string): string[] {
   const listed = /^\[(.*)\]$/s.exec(written.trim());
   const unquoted = (quote: string, text: string) =>
      text.replaceAll(quote + quote, quote);
   const single = /^(['"])(.*)\1$/s.exec(written.trim());
   const parts = listed
      ? [...listed[1].matchAll(/'((?:[^']|'')*)'|"((?:[^"]|"")*)"/g)].map(
           (m) =>
              m[1] !== undefined ? unquoted("'", m[1]) : unquoted('"', m[2]),
        )
      : single
        ? [unquoted(single[1], single[2])]
        : [written.trim()];
   return parts.flatMap((part) => {
      if (/^[a-z][a-z0-9+.-]*:/i.test(part) || path.isAbsolute(part)) return [];
      const resolved = path.resolve(root, part);
      if (!resolved.startsWith(root + path.sep)) return [];
      return [path.relative(root, resolved).split(path.sep).join("/")];
   });
}

export async function storedAddressPortOf(pkg: {
   packagePath: string;
   environmentName: string;
   packageName: string;
   /** The published version it is, if any. */
   versionId: string | undefined;
   /**
    * The file manifest that version was published with
    * (`VersionFileStore`); undefined when none was kept.
    */
   files?: VersionFiles;
   unknownKeys: UnknownConnectionKeys;
}): Promise<StoredAddressPort> {
   const texts = await storedDeclarationTexts({ packagePath: pkg.packagePath });
   const manifest = pkg.versionId !== undefined ? pkg.files : undefined;
   const byContent = manifest !== undefined && !manifest.overCaps;
   const root = path.resolve(pkg.packagePath);
   return {
      environmentName: pkg.environmentName,
      packageName: pkg.packageName,
      texts: new Map(
         [...texts].map(([key, t]) => [
            key,
            {
               kind: t.kind,
               body: t.body,
               ancestors: t.ancestors.map((a) => [a.name, a.text] as const),
               aliases: t.aliases,
               givens: t.givens,
               flags: t.flags,
            },
         ]),
      ),
      connectionIdentity: (name, connection) =>
         connectionStoredIdentity(name, connection, pkg.unknownKeys),
      packageFiles: async (connectionName, written) => {
         // The sandbox reads a relative path from the package's root; any
         // other connection's path is not one of the package's files.
         if (connectionName !== SANDBOX_CONNECTION) return [];
         return packagePatternsOf(root, written).flatMap((pattern) => {
            const versionId = pkg.versionId;
            if (!byContent || versionId === undefined) {
               return [{ path: pattern }];
            }
            // Every file the pattern covers, by content; one that could not
            // be named, by path. A pattern that covers none still reads
            // something (a name the file system folds in case, a glob it
            // spells otherwise): the version's id stands for it.
            const { entries, refused } = selectFiles(manifest, pattern);
            const named = [
               ...entries.map(([file, size, sha256]) => ({
                  path: file,
                  size,
                  sha256,
               })),
               ...refused.map((file) => ({
                  path: file,
                  refused: true as const,
               })),
            ];
            return named.length > 0 ? named : [{ path: pattern, versionId }];
         });
      },
      packageConnection: SANDBOX_CONNECTION,
      ...(byContent
         ? {
              manifestFiles: [
                 ...[...manifest.files].map(([file, { size, sha256 }]) => ({
                    path: file,
                    size,
                    sha256,
                 })),
                 ...[...manifest.refused.keys()].map((file) => ({
                    path: file,
                    refused: true as const,
                 })),
              ],
           }
         : {}),
      // A published version past the caps, or with no manifest kept, folds
      // its id in place of its files.
      ...(pkg.versionId !== undefined && !byContent
         ? { foldVersionId: pkg.versionId }
         : {}),
   };
}
