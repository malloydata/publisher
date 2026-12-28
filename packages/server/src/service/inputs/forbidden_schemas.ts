// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a query reaches SQL that its connection may not run.
 *
 * What an author's SQL names is a fact of the model; what a managed
 * connection may read is one of its settings. This compares the two, and
 * keeps nothing.
 */

import {
   managedTextFact,
   managedTextRefusal,
   type ManagedTextScope,
} from "../connections/managed_catalog_scope";
import type { AuthorSqlFact } from "../model/author_sql_facts";
import type { AuthorSqlInventory } from "../model/author_sql_inventory";

/**
 * What the model text on each connection is held to. `not_held` is a
 * connection known not to be managed, and `away` one that does not open now.
 */
export type ConnectionScopes = ReadonlyMap<
   string,
   ManagedTextScope | "not_held" | "away"
>;

/** One SQL text of an author's that a query reaches. */
type ReachedText = AuthorSqlInventory["byConnection"][number];

/**
 * Why a query that reaches the texts `reached` may not run: `refused` for the
 * first that may not, else `away` for one whose connection does not open, so
 * that nothing can judge it now; undefined when every one may run. `refused`
 * names schemas and tables, so it is the operator's to read. `facts`, those of the model file, save the
 * parse of a text; one with no fact is parsed here. A fact that no definition
 * holds is of the whole file, so every query is judged by it. `scopes` holds
 * what each connection may read, by its name; one it does not hold is
 * refused, since nothing says that it is not managed.
 */
export async function forbiddenSqlRefusal(
   facts: readonly AuthorSqlFact[],
   reached: readonly ReachedText[],
   scopes: ConnectionScopes,
): Promise<{ refused: string } | { away: string } | undefined> {
   const known = new Map(facts.map((fact) => [keyOf(fact), fact]));
   const ofTheFile = facts.filter((fact) => fact.definitions.length === 0);
   let away: string | undefined;
   for (const text of [...reached, ...ofTheFile]) {
      const scope = scopes.get(text.connection);
      if (scope === "not_held") continue;
      if (scope === "away") {
         away ??= text.connection;
         continue;
      }
      if (!scope) {
         return {
            refused: `${text.what} is on connection '${text.connection}', which this environment does not have.`,
         };
      }
      const kept = known.get(keyOf(text));
      if (text.minusBeforeArgument || kept?.minusBeforeArgument) {
         return {
            refused: `${text.what} on managed connection '${text.connection}' has a minus directly before an argument. Fix: put a space after the minus, or the argument in brackets.`,
         };
      }
      const fact =
         kept ?? (await managedTextFact(text.connection, text.what, text.sql));
      const refusal = managedTextRefusal(fact, scope);
      if (refusal) return { refused: refusal };
   }
   return away === undefined ? undefined : { away };
}

const keyOf = ({ connection, sql }: ReachedText): string =>
   JSON.stringify([connection, sql]);
