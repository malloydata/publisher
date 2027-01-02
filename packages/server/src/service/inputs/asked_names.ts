// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether an environment's connections still fit what a version was compiled for: the
 * tables its names led to, and the dialects. It goes by what was recorded when the
 * version was compiled, never by what a contract says now. Pure: the settings are
 * handed in, and no database is asked.
 */

import { inputKey } from "../model/ir/column_reads";
import type { ConnectionDialect } from "./contract";
import { leadsTo, type ReadsThrough } from "./where_read";

/** What the file of a version records (`VersionFile`). */
export interface CompiledFor {
   readAt: readonly { connection: string; asked: string; held: string }[];
   dialects: readonly ConnectionDialect[];
}

/** A connection by its settings now. `dialect`: undefined where they do not tell it. */
export type ConnectionNow = ReadsThrough & { dialect?: string };

/** A name that leads elsewhere than to `held`. `now`: null where it leads to no table. */
export interface LedElsewhere {
   kind: "resolves_elsewhere";
   asked: string;
   held: string;
   now: string | null;
}

/** A table as a model asks a connection for it. */
export interface AskedTable {
   connection: string;
   path: string;
}

export class AskedNames {
   /** The recorded tables that a name of theirs no longer leads to, by `inputKey`. */
   readonly refused: ReadonlyMap<string, LedElsewhere>;
   /** Of `refused`, by the table that the name leads to now: what compiles again reads that one. */
   readonly ledTo: ReadonlyMap<string, LedElsewhere>;
   /** By connection, those with no input too. */
   readonly otherDialect: ReadonlyMap<
      string,
      { expected: string; found: string }
   >;
   /**
    * The recorded tables that a name of theirs is not read at any more, by `inputKey`:
    * the version is to be compiled again.
    */
   readonly outdated: ReadonlySet<string>;
   /** The connections whose dialect the settings do not tell. */
   readonly dialectUnknown: ReadonlySet<string>;
   /** The recorded tables of which the settings cannot say it, by `inputKey`. */
   private readonly undetermined = new Set<string>();
   private readonly recorded = new Set<string>();
   private readonly readAt: CompiledFor["readAt"];

   /** `on`: undefined for a connection that is gone, which the checks of its inputs say. */
   constructor(
      { readAt, dialects }: CompiledFor,
      private readonly on: (
         connectionName: string,
      ) => ConnectionNow | undefined,
      {
         placeOf,
         canCompile = true,
      }: {
         /**
          * Where the version's contract has a name by the settings of now
          * (`contract_at_settings.ts`). Absent: where it was compiled for.
          */
         placeOf?(connection: string, asked: string, held: string): string;
         /** False: to compile it again failed, so what is outdated is refused. */
         canCompile?: boolean;
      } = {},
   ) {
      this.readAt = readAt;
      const outdated = new Set<string>();
      const refused = new Map<string, LedElsewhere>();
      const ledTo = new Map<string, LedElsewhere>();
      for (const { connection, asked, held } of readAt) {
         const key = inputKey(connection, held);
         this.recorded.add(key);
         const now = on(connection);
         if (!now || refused.has(key)) continue;
         const at = placeOf?.(connection, asked, held) ?? held;
         const leads = leadsTo(now, asked, at);
         const isToCompile = at !== held && canCompile;
         // Also one that is refused: a table built where it was read is not to answer.
         if (isToCompile) outdated.add(key);
         if (typeof leads === "string" && isToCompile) continue;
         if (leads === "undetermined" && at === held) {
            this.undetermined.add(key);
         } else if (leads !== "there" || at !== held) {
            const led: LedElsewhere = {
               kind: "resolves_elsewhere",
               asked,
               ...(typeof leads === "string"
                  ? { held, now: at }
                  : { held: at, now: leads.now }),
            };
            refused.set(key, led);
            if (led.now !== null) ledTo.set(inputKey(connection, led.now), led);
         }
      }
      const other = new Map<string, { expected: string; found: string }>();
      const unknown = new Set<string>();
      for (const { name, dialect: expected } of dialects) {
         const now = on(name);
         if (!now) continue;
         const { dialect: found } = now;
         if (found === undefined) unknown.add(name);
         else if (found !== expected) other.set(name, { expected, found });
      }
      this.outdated = outdated;
      this.refused = refused;
      this.ledTo = ledTo;
      this.otherDialect = other;
      this.dialectUnknown = unknown;
   }

   /**
    * How what the model asks for stands; undefined where nothing moved it. Of a table
    * that is not recorded, or not known (absent), nothing says where it is read: it
    * stands as any other name of its connection that was moved.
    */
   asked(table?: AskedTable): LedElsewhere | "outdated" | undefined {
      const on = this.readAt.filter(
         ({ connection }) => !table || connection === table.connection,
      );
      const recorded = on.filter(({ asked }) => asked === table?.path);
      for (const { connection, held } of recorded.length > 0 ? recorded : on) {
         const key = inputKey(connection, held);
         const led = this.refused.get(key);
         if (led) return led;
         if (this.outdated.has(key)) return "outdated";
      }
      return undefined;
   }

   /**
    * How the table `handle`, which a query or a step of a build reaches, stands. One
    * that is not recorded has to be named by the version's own bind on that very
    * connection (`isBound`), or be where its own name leads.
    */
   table(
      connectionName: string,
      handle: string,
      isBound: () => boolean,
   ): "there" | "undetermined" | LedElsewhere {
      const key = inputKey(connectionName, handle);
      if (this.recorded.has(key)) {
         const led = this.refused.get(key);
         if (led) return led;
         return this.undetermined.has(key) ? "undetermined" : "there";
      }
      const on = this.on(connectionName);
      if (!on || isBound()) return "there";
      const leads = leadsTo(on, handle, handle);
      return typeof leads === "string"
         ? leads
         : {
              kind: "resolves_elsewhere",
              asked: handle,
              held: handle,
              now: leads.now,
           };
   }
}
