// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How a saved model names an extract's target. A save holds no address, for the
 * target has another one in each package and environment. A managed connection can
 * read no schema of this name. Another connection may have one, so a path names a
 * target only where the package declares that target on that connection.
 */

/** The schema, as DuckDB's parser gives it back. */
export const SAVED_TARGETS = "extract target";

/** The schema, as a save's table path has it. */
export const SAVED_TARGET_SCHEMA = `"${SAVED_TARGETS}"`;

const PREFIX = `${SAVED_TARGET_SCHEMA}.`;

/** The table path of the extract target `table` in a save. */
export const savedTargetPath = (table: string): string =>
   `${PREFIX}${table.toLowerCase()}`;

/**
 * Whether the table that a version asks for by `name` is an extract's target: it is
 * given back under another name, that of a target, only where the package declares it.
 */
export const isSavedTarget = (name: string, tablePath: string): boolean =>
   name !== tablePath && tablePath.startsWith(PREFIX);

/** Whether `sql` holds the name in any case or quoting. Only a parse says that it names a table so. */
export const mayNameSavedTarget = (sql: string): boolean =>
   sql.toLowerCase().includes(SAVED_TARGETS);

/**
 * Names each of `targets` as its author declared it, in place, in each table of
 * `definition`: a model's, as JSON gives it back.
 */
export function nameTargetsAsDeclared(
   definition: unknown,
   targets: readonly { connection: string; table: string; declared: string }[],
): void {
   if (typeof definition !== "object" || definition === null) return;
   const node = definition as Record<string, unknown>;
   const target = targets.find(
      (t) =>
         t.connection === node.connection &&
         savedTargetPath(t.table) === node.tablePath,
   );
   if (target) node.tablePath = target.declared;
   for (const value of Object.values(node)) {
      nameTargetsAsDeclared(value, targets);
   }
}
