// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether the connections still fit what a package that has no permits, as one with no
 * version, was loaded for. It is compared as a version is, and held to nothing else: no
 * contract says what its tables' columns have to be.
 */

import type { components } from "../../api";
import { logger } from "../../logger";
import { redactSecrets } from "../../redaction";
import { inputKey, inputOfKey } from "../model/ir/column_reads";
import type { AskedNames, AskedTable, CompiledFor } from "./asked_names";
import { finishFinding } from "./binding_check";
import type {
   ConnectionFit,
   HeldNames,
   Misfit,
   Written,
} from "./connection_fit";
import { changedSinceLoad } from "./explanation";
import type { FitAnswer } from "./permit_proof";
import { type CompiledQuery, relationsReached } from "./refusal";

export type { CompiledFor } from "./asked_names";

type LoadFinding = components["schemas"]["LoadFinding"];

export class PackageFit {
   private readonly held: HeldNames;
   /** Of the edit whose refusal is in the log. */
   private logged?: AskedNames;

   constructor(
      private readonly parts: {
         fit: ConnectionFit;
         compiledFor: CompiledFor;
         environment: string;
         package: string;
      },
   ) {
      const { readAt, dialects } = parts.compiledFor;
      this.held = { compiled: { readAt, dialects } };
   }

   private names(): AskedNames | undefined {
      return this.parts.fit.namesOf(this.parts.environment, this.held);
   }

   /** How a table stands that the package's extracts ask for. */
   askedFor(table?: AskedTable): ReturnType<AskedNames["asked"]> {
      return this.names()?.asked(table);
   }

   /** Whether nothing that it was loaded for has changed. It looks in the settings alone. */
   isWhole(): boolean {
      const names = this.names();
      return (
         !names ||
         (names.otherDialect.size + names.refused.size === 0 &&
            names.dialectUnknown.size === 0)
      );
   }

   /** As {@link changed}, once each connection whose dialect only that tells was opened, or did not open. */
   async changedOnceOpen(): Promise<string[]> {
      const { fit, environment, compiledFor } = this.parts;
      const reached = new Set(
         compiledFor.dialects.map(({ name }) => inputKey(name, "")),
      );
      await fit.learnDialects(environment, this.held, { reached });
      return this.changed();
   }

   /** The connections of which something is refused, as far as it is known. */
   changed(): string[] {
      const names = this.names();
      if (!names) return [];
      const led = [...names.refused.keys()].map(
         (key) => inputOfKey(key).connectionName,
      );
      return [...new Set([...names.otherDialect.keys(), ...led])].sort();
   }

   /**
    * Whether `compiled` may run now. It opens a connection whose dialect only that
    * tells, unless the SQL is only shown: that is sent nowhere.
    */
   async ask(
      { query, contents, build, inputs = [] }: CompiledQuery,
      {
         sourceName,
         runs,
         isCompiledAgain = !runs,
         writesTo,
      }: {
         /** Undefined where the caller may not see the source. */
         sourceName: string | undefined;
         runs: boolean;
         /** As a build and a compile that is asked for are, and a query is not. */
         isCompiledAgain?: boolean;
         writesTo?: Written;
      },
   ): Promise<FitAnswer<LoadFinding>> {
      const { fit, environment } = this.parts;
      const reached = relationsReached(query, contents, { build });
      for (const key of inputs) reached.add(key);
      const reads = { reached, writesTo, isCompiledAgain };
      const judge = () => fit.misfit(environment, this.held, reads);
      let found = judge();
      if (found === "waiting" && runs) {
         await fit.learnDialects(environment, this.held, reads);
         // By the settings of now: an edit can come while it opens.
         found = judge();
      }
      if (found === undefined) return { permit: true };
      if (found === "waiting") {
         if (!runs) return { permit: true };
         const failed = fit.whyUnopened(environment, reads);
         return { waiting: true, unread: "input", failed };
      }
      this.log(found);
      const where = { environment, package: this.parts.package };
      const said = changedSinceLoad(found.finding, sourceName);
      return { refused: finishFinding(said, where, new Date(), "query") };
   }

   private log({ connectionName, finding }: Misfit): void {
      const names = this.names();
      if (this.logged === names) return;
      this.logged = names;
      const { environment, package: packageName } = this.parts;
      const shown = (text: string | null) =>
         text && redactSecrets(text, "operator");
      logger.warn(
         "A connection no longer fits a package since it was loaded: what reads it there is refused until the connection is set back or the package is reloaded",
         {
            environment,
            packageName,
            connection: connectionName,
            ...(finding.kind === "dialect_changed"
               ? { expected: finding.expected, found: finding.found }
               : {
                    asked: shown(finding.asked),
                    held: shown(finding.held),
                    now: shown(finding.now),
                 }),
         },
      );
   }
}
