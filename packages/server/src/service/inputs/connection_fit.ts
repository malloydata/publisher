// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether the connections of an environment still fit what a version, or a package
 * with none, was compiled for. Only a connection whose dialect its settings do not tell
 * is opened for it, once for all that ask.
 */

import type { Connection } from "@malloydata/malloy";
import type { components } from "../../api";
import { logger } from "../../logger";
import { redactSecrets } from "../../redaction";
import { errMessage } from "../../utils";
import {
   bigQueryDefaultProject,
   dialectOfConnectionType,
} from "../connections/connection_type";
import type { TableMoves } from "../../storage/DatabaseInterface";
import type { DestinationMove } from "../materialization/domain/destination_table_path";
import { inputKey, inputOfKey } from "../model/ir/column_reads";
import { AskedNames, type CompiledFor } from "./asked_names";
import { placeOf, type ShortName } from "./contract_at_settings";
import {
   type CheckClock,
   endedInTime,
   outsideCallers,
   systemClock,
   WAIT_MS,
} from "./connection_checks";
import type { Finding } from "./judge";

type ApiConnection = components["schemas"]["Connection"];

/** What an environment says of one of its connections now. */
export interface ConnectionSettings {
   config: ApiConnection;
   /** The storage destinations it reads through. */
   destinations?: readonly ApiConnection[];
   /** When its settings were last edited, or read at the start. */
   editedAt: Date;
   /** How it moves the tables of a package that is bound for extracts there, if it can. */
   movesTo?(): DestinationMove | undefined;
}

/** An environment's connections, as a check reads them. */
export interface CheckedConnections {
   /** Another number after each edit of a connection or a storage destination, and in each environment. */
   edits(): number;
   /** What a version does when an edit leads a table name to another project. Absent: `refuse`. */
   tableMoves?(): TableMoves;
   /** Undefined once the connection is removed. */
   settings(connectionName: string): ConnectionSettings | undefined;
   /**
    * The dialect that the connection had when it was opened, by the settings of now:
    * another Publisher's connection has its remote's. Undefined until it is opened, and
    * again after an edit.
    */
   openedDialect(connectionName: string): string | undefined;
   open(connectionName: string): Promise<Connection>;
}

/** How long after a connection was opened in vain it is opened again, as a check is. */
const OPEN_AGAIN_MS = 60_000;

/** What a version was compiled for, and how that stood at the edit `at`. */
export interface HeldNames {
   compiled: CompiledFor;
   /** What its contract in the store says of its BigQuery names. Absent: it is held to none. */
   shortNames?: readonly ShortName[];
   /** The edit (`CheckedConnections.edits`) that it could not be compiled again for. */
   notCompiledAt?: number;
   at?: number;
   names?: AskedNames;
}

/** An opening of a connection whose dialect only that tells. */
interface Opening {
   /** `CheckedConnections.edits`, as it began. */
   at: number;
   startedAt: number;
   /** Why it did not open, as the log has it. */
   failed?: unknown;
   /** It never rejects. */
   ended: Promise<void>;
}

/** Where an extract writes. */
export interface Written {
   connectionName: string;
   table: string;
}

/** What a query or a step of a build reaches. */
interface FitReads {
   /** Every relation, by `inputKey`. */
   reached: ReadonlySet<string>;
   /** Of those, the tables that its contract holds. */
   tables?: readonly { connectionName: string; handle: string }[];
   isStored?(connectionName: string, handle: string): boolean;
   /** A connection that it reads nothing of, maybe. */
   writesTo?: Written;
   /** It was compiled by the settings of now, so a name that leads elsewhere is read where it leads. */
   isCompiledAgain?: boolean;
}

/** What no longer fits, and the relation that shows it. */
export interface Misfit {
   connectionName: string;
   handle: string;
   finding: Extract<
      Finding,
      { kind: "dialect_changed" | "resolves_elsewhere" }
   >;
}

export class ConnectionFit {
   /** By environment and connection, those that are open for {@link learnDialects}, or failed. */
   private readonly openings = new Map<string, Opening>();

   constructor(
      /** Undefined once the environment is removed. */
      private readonly connections: (
         environmentId: string,
      ) => CheckedConnections | undefined,
      private readonly clock: CheckClock = systemClock,
   ) {}

   /** How the names of what is held stand by the settings of now; undefined where nothing says what it was compiled for. */
   namesOf(
      environmentId: string,
      held: HeldNames | undefined,
   ): AskedNames | undefined {
      const connections = this.connections(environmentId);
      if (!held || !connections) return undefined;
      const at = connections.edits();
      const isLearnt = [...(held.names?.dialectUnknown ?? [])].some(
         (name) => connections.openedDialect(name) !== undefined,
      );
      if (!held.names || held.at !== at || isLearnt) {
         held.at = at;
         const on = (name: string) => {
            const settings = connections.settings(name);
            if (!settings) return undefined;
            const { config } = settings;
            const connectionType = String(config.type);
            return {
               name,
               connectionType,
               bigQueryProject: bigQueryDefaultProject(config),
               movesTo: settings.movesTo?.(),
               dialect:
                  dialectOfConnectionType(connectionType) ??
                  connections.openedDialect(name),
            };
         };
         const shortNames = new Map(
            held.shortNames?.map((one) => [
               inputKey(one.connection, one.asked),
               one,
            ]),
         );
         const moves = connections.tableMoves?.() ?? "refuse";
         held.names = new AskedNames(held.compiled, on, {
            placeOf: (connection, asked, was) => {
               const name = shortNames.get(inputKey(connection, asked));
               return name ? placeOf(name, on(connection), moves, was) : was;
            },
            canCompile: held.notCompiledAt !== at,
         });
      }
      return held.names;
   }

   /**
    * What an operator is to know of the version's table names: `refused`, those that
    * lead to another table than it reads; `inSeveral`, those that its contract holds
    * under several projects, and where it reads each, while nothing is followed.
    */
   namesToTell(
      environmentId: string,
      held: HeldNames | undefined,
   ): { refused: object[]; inSeveral: object[] } {
      const names = this.namesOf(environmentId, held);
      if (!held || !names) return { refused: [], inSeveral: [] };
      const follows =
         this.connections(environmentId)?.tableMoves?.() === "follow";
      const reads = new Map(
         held.compiled.readAt.map(({ connection, asked, held: at }) => [
            inputKey(connection, asked),
            at,
         ]),
      );
      return {
         refused: [...names.refused].map(([key, { asked, held: at, now }]) => ({
            connection: inputOfKey(key).connectionName,
            asked,
            reads: at,
            leadsTo: now,
         })),
         inSeveral: (held.shortNames ?? []).flatMap(
            ({ connection, asked, places }) => {
               const at = reads.get(inputKey(connection, asked));
               return follows ||
                  places.length < 2 ||
                  !at ||
                  names.refused.has(inputKey(connection, at))
                  ? []
                  : [{ connection, asked, reads: at, contractHas: places }];
            },
         ),
      };
   }

   /**
    * Opens each connection of `on` whose dialect only that tells, and waits as long as a
    * read waits for a check. The queries that come together share one opening, and one
    * that failed is not tried again for a while. It never rejects.
    */
   async learnDialects(
      environmentId: string,
      held: HeldNames | undefined,
      reads: Pick<FitReads, "reached" | "writesTo">,
   ): Promise<void> {
      const names = this.namesOf(environmentId, held);
      const connections = this.connections(environmentId);
      if (!connections || !names || names.dialectUnknown.size === 0) return;
      await Promise.all(
         [...new Set(connectionsOf(reads))]
            .filter((name) => names.dialectUnknown.has(name))
            .map(async (name) => {
               const { ended, startedAt } = this.openingOf(
                  environmentId,
                  name,
                  connections,
               );
               const left = WAIT_MS - (this.clock.now().getTime() - startedAt);
               await endedInTime(ended, this.clock, left);
            }),
      );
   }

   /** Why a connection of `reads` did not open, by the settings of now; undefined while it may. */
   whyUnopened(
      environmentId: string,
      reads: Pick<FitReads, "reached" | "writesTo">,
   ): unknown {
      const at = this.connections(environmentId)?.edits();
      return connectionsOf(reads)
         .map((name) => this.openings.get(openingKey(environmentId, name)))
         .find((last) => last?.at === at && last?.failed !== undefined)?.failed;
   }

   private openingOf(
      environmentId: string,
      connectionName: string,
      connections: CheckedConnections,
   ): Opening {
      const key = openingKey(environmentId, connectionName);
      const at = connections.edits();
      const now = this.clock.now().getTime();
      const last = this.openings.get(key);
      if (last?.at === at && now - last.startedAt < OPEN_AGAIN_MS) return last;
      const opening: Opening = {
         at,
         startedAt: now,
         ended: outsideCallers(() => connections.open(connectionName)).then(
            () => {
               if (this.openings.get(key) === opening)
                  this.openings.delete(key);
            },
            (error) => {
               opening.failed = error;
               logger.warn(
                  "A connection did not open, so its kind of database is not known; what reads it is answered once it does",
                  {
                     connection: connectionName,
                     error: redactSecrets(errMessage(error), "operator"),
                  },
               );
            },
         ),
      };
      this.openings.set(key, opening);
      return opening;
   }

   /**
    * Why the connections no longer fit what is reached: one is of another dialect than
    * it was compiled in, or a name leads to another table. `waiting`: the dialect of one
    * is not known, or the version is to be compiled again for where a name is read now.
    */
   misfit(
      environmentId: string,
      held: HeldNames | undefined,
      {
         reached,
         tables = [],
         isStored = () => false,
         writesTo,
         isCompiledAgain = false,
      }: FitReads,
   ): Misfit | "waiting" | undefined {
      const names = this.namesOf(environmentId, held);
      if (!names) return undefined;
      if (names.otherDialect.size > 0) {
         for (const { connectionName, handle } of [
            ...[...reached].map(inputOfKey),
            ...(writesTo ? [{ ...writesTo, handle: writesTo.table }] : []),
         ]) {
            const changed = names.otherDialect.get(connectionName);
            if (!changed) continue;
            const finding = { kind: "dialect_changed" as const, ...changed };
            return { connectionName, handle, finding };
         }
      }
      const judged = new Set<string>();
      for (const { connectionName, handle } of tables) {
         judged.add(inputKey(connectionName, handle));
         const led = names.table(connectionName, handle, () =>
            isStored(connectionName, handle),
         );
         if (typeof led !== "string") {
            return { connectionName, handle, finding: led };
         }
      }
      for (const key of reached) {
         if (judged.has(key)) continue;
         const led =
            names.refused.get(key) ??
            (isCompiledAgain ? names.ledTo.get(key) : undefined);
         if (led) return { ...inputOfKey(key), finding: led };
      }
      const isOutdated = [...reached, ...judged].some((key) =>
         names.outdated.has(key),
      );
      return isOutdated ||
         connectionsOf({ reached, writesTo }).some((name) =>
            names.dialectUnknown.has(name),
         )
         ? "waiting"
         : undefined;
   }
}

const openingKey = (environmentId: string, connectionName: string) =>
   JSON.stringify([environmentId, connectionName]);

const connectionsOf = ({
   reached,
   writesTo,
}: Pick<FitReads, "reached" | "writesTo">): string[] =>
   [...[...reached].map(inputOfKey), ...(writesTo ? [writesTo] : [])].map(
      ({ connectionName }) => connectionName,
   );
