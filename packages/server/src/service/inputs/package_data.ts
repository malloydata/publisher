// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a package reads of its own data files. A package with no version can have them
 * edited at any time, so no load may take their columns from an earlier one.
 */

import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import { globRe } from "../extracts/glob_re";
import { isFailedRead } from "../materialization/domain/types";
import { askedFor, type MissingInput } from "./capture";
import type { VersionContract } from "./contract";

/**
 * What a later load of the package need not read again: `contract` without what it holds
 * of the package's own files, and without each input whose types could not be read,
 * which `missing` names.
 */
export function knownForNextLoad(
   contract: VersionContract,
   missing: readonly MissingInput[],
): VersionContract {
   const lacksTypes = missing.filter(({ lacks }) => lacks === "types");
   return {
      ...contract,
      upstreamSchemas: Object.fromEntries(
         Object.entries(contract.upstreamSchemas ?? {}).filter(
            ([, reading]) =>
               !("unread" in reading && isFailedRead(reading.unread)),
         ),
      ),
      inputs: contract.inputs.filter(
         (input) =>
            input.connectionName !== PACKAGE_SANDBOX_CONNECTION &&
            !lacksTypes.some(
               ({ connectionName, asked }) =>
                  connectionName === input.connectionName &&
                  askedFor(input).includes(asked),
            ),
      ),
   };
}

/**
 * The paths and patterns in the package that `contract` and `missing` may read: each
 * table's path, and each string that an SQL text or a table function holds. One that is
 * no file does no harm.
 */
export function packageDataNames(
   { inputs }: VersionContract,
   missing: readonly MissingInput[],
): string[] {
   const texts = [
      ...inputs.map(({ connectionName, handle, selectStr }) => ({
         connectionName,
         asked: selectStr ?? handle,
      })),
      ...missing,
   ].flatMap(({ connectionName, asked }) =>
      connectionName === PACKAGE_SANDBOX_CONNECTION ? [asked] : [],
   );
   const names = texts.flatMap((text) => [
      text,
      ...[...text.matchAll(/'((?:[^']|'')+)'/g)].map(([, name]) =>
         name!.replaceAll("''", "'"),
      ),
      // DuckDB reads a file by a quoted name too, and between dollar signs.
      ...[...text.matchAll(/"([^"]+)"|\$\$(.+?)\$\$/gs)].map(
         ([, quoted, dollars]) => (quoted ?? dollars)!,
      ),
   ]);
   return [...new Set(names.map((name) => name.replace(/^(\.\/)+/, "")))];
}

/** Whether one of `names` ({@link packageDataNames}) is, or matches, the file `relative`. */
export const namesPackageFile = (
   names: readonly string[],
   relative: string,
): boolean =>
   names.some((name) =>
      // A set of characters, which `globRe` does not know, as any one of them.
      globRe(name.replace(/\[[^\]]*\]/g, "?")).test(relative),
   );

/** The folder in the package that holds every file that `name` can match. */
export const folderOfPackageFiles = (name: string): string =>
   name
      .split("/")
      .slice(0, -1)
      .reduce<{ path: string[]; isOpen: boolean }>(
         ({ path, isOpen }, part) =>
            isOpen && !/[*?[]/.test(part)
               ? { path: [...path, part], isOpen }
               : { path, isOpen: false },
         { path: [], isOpen: true },
      )
      .path.join("/") || ".";
