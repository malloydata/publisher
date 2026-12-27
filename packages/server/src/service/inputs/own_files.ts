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
import { isDuckDBSqlRefused } from "../../relation_errors";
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
   async beforeQuery(
      environmentId: string,
      files: readonly VersionInput[],
      open: OpenConnection,
   ): Promise<InputState[]> {
      this.open = open;
      const states = await this.checker.beforeQuery(
         environmentId,
         files,
         ALWAYS,
         new Set(),
      );
      return states.map(withRefusedSql(files));
   }

   /** How each of `files` stands by the last check; starts none. */
   states(environmentId: string, files: readonly VersionInput[]): InputState[] {
      return this.checker
         .states(environmentId, files)
         .map(withRefusedSql(files));
   }
}

/**
 * A SQL text that DuckDB takes no longer is broken and not only unread: no query of
 * it can run. It is read again as one that is unread, since the data alone may be why.
 */
const withRefusedSql =
   (files: readonly VersionInput[]) =>
   (state: InputState, i: number): InputState => {
      const { unfinished, ...known } = state;
      const { verdict } = known;
      return verdict.state === "waiting" &&
         unfinished !== undefined &&
         files[i]!.name.kind === "sql" &&
         isDuckDBSqlRefused(unfinished, true)
         ? {
              ...known,
              verdict: { state: "broken", finding: { kind: "sql_refused" } },
           }
         : state;
   };
