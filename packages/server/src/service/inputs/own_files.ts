// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One version's own files, checked when a query or a build first reads them,
 * where the DuckDB that described them for the contract may have read another
 * type than this one does. A file of the package does not change with the
 * version, so one check that finishes is the last one, also of a table there
 * that reads a remote address, which may change. What it found stays in memory.
 */

import type { Connection } from "@malloydata/malloy";
import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import {
   type CheckerParts,
   InputChecker,
   type InputState,
   mayReadOtherwise,
   type VersionInput,
} from "./checker";
import { InputObservations } from "./observations";

type OpenConnection = (connectionName: string) => Promise<Connection>;

/** Earlier than any check, so that none is made again for a load since. */
const ALWAYS = new Date(0);

/** Whether `input` is a file of the version's own that its first reader checks. */
export const isFileToCheck = (input: VersionInput): boolean =>
   input.name.connectionName === PACKAGE_SANDBOX_CONNECTION &&
   mayReadOtherwise(input, { dialect: "duckdb" });

export class OwnFiles {
   private readonly checker: InputChecker;
   /** The connection of whoever asked last. */
   private open: OpenConnection | undefined;

   constructor(
      parts: Pick<CheckerParts, "describe" | "clock">,
      version: NonNullable<CheckerParts["ofOwnFiles"]>,
   ) {
      this.checker = new InputChecker({
         ...parts,
         ofOwnFiles: version,
         observations: InputObservations.ofOneVersion(),
         facts: () => ({
            identity: { value: PACKAGE_SANDBOX_CONNECTION, lasting: false },
            dialect: "duckdb",
            editedAt: ALWAYS,
            measured: false,
            needsCompute: false,
         }),
         open: async (_, connectionName) => {
            if (!this.open) throw new Error("No connection was given.");
            return this.open(connectionName);
         },
         broken: () => [],
         columns: () => [],
         intervalMs: () => 0,
      });
   }

   /** How each of `files` ({@link isFileToCheck}) stands, after the check it waits for. */
   beforeQuery(
      environmentId: string,
      files: readonly VersionInput[],
      open: OpenConnection,
   ): Promise<InputState[]> {
      this.open = open;
      return this.checker.beforeQuery(environmentId, files, ALWAYS, new Set());
   }
}
