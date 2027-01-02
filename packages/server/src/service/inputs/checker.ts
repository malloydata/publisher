// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The checker: before a live read, a build or on request, sees to it that the
 * inputs were checked as lately as that needs, and says how each stands.
 *
 * It compiles nothing and changes no contract. No timer starts a check: a
 * query starts one by the ages of check_ages.ts, and a build or a request
 * whenever it asks. There is one per server, so one check runs for a
 * connection at a time whichever versions read through it.
 *
 * An input on a package's own DuckDB is bound and asks for nothing: its files
 * are part of the version. own_files.ts checks those that an older DuckDB
 * described.
 */

import { isDuckDBSqlRefused } from "../../relation_errors";
import type { ConnectionIdentity } from "../address/connection_identity";
import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import { type CheckAges, checkAges, checkNeed } from "./check_ages";
import { logUnread } from "./check_failures";
import { toldNativeTypes } from "./check_statements";
import {
   type CheckClock,
   ConnectionChecks,
   endedInTime,
} from "./connection_checks";
import type { ContractRelease, InputContract } from "./contract";
import { ranDuckdb1 } from "./duckdb_contract_types";
import {
   judge,
   type NeededColumn,
   neededColumns,
   type RefusedBefore,
} from "./judge";
import { KeptVerdicts } from "./kept_verdicts";
import type { InputObservations } from "./observations";
import {
   type InputName,
   READER_VERSION,
   type Reading,
   readInputs,
} from "./read_inputs";
import { lacksMore } from "./second_read";

/** An input of a version: what a check asks of the database, and what the version relies on. */
export interface VersionInput {
   /** Its `columns` and `mayWakeCompute` are the checker's to say. */
   name: InputName;
   contract: InputContract;
   /** The release that captured the contract; undefined, one before 0.26.0. */
   capturedBy: ContractRelease | undefined;
   /**
    * Set where an earlier release did not answer from it: why it refused it,
    * or `"unread"` where it only waited for a check. It holds until a check
    * has read the input.
    */
   refusedBefore?: RefusedBefore | "unread";
}

/** What a capture read of an input, when, and of which place. */
interface CapturedReading {
   input: InputName;
   reading: Reading;
   startedAt: Date;
   identity: ConnectionIdentity;
}

/** What the settings say of a connection now, and what is known of its kind of database. */
interface ConnectionFacts {
   identity: ConnectionIdentity;
   /** Undefined for a proxy that was not opened yet: its remote decides. */
   dialect: string | undefined;
   /** When its settings were last edited, or read at the start. */
   editedAt: Date;
   /** Whether what a check costs has been measured on this kind of database. */
   measured: boolean;
   /** Whether reading the catalog keeps a warehouse running. */
   needsCompute: boolean;
}

export interface CheckerParts {
   observations: Pick<InputObservations, "seen" | "record">;
   /** Undefined once the connection is removed. */
   facts(
      environmentId: string,
      connectionName: string,
   ): ConnectionFacts | undefined;
   open(
      environmentId: string,
      connectionName: string,
   ): ReturnType<Parameters<typeof toldNativeTypes>[1]>;
   describe: Parameters<typeof toldNativeTypes>[2];
   /** The broken inputs of the loaded versions, which each check reads again. */
   broken(environmentId: string, connectionName: string): Iterable<InputName>;
   /**
    * The columns that the loaded versions read of an input, as each contract
    * has them ({@link neededColumns}), joined over all of them.
    */
   columns(environmentId: string, input: InputName): readonly NeededColumn[];
   /** The server's setting; 0 turns off the checks that age starts. */
   intervalMs(): number;
   clock: CheckClock;
   /** Set for the checker of one version's own files; any other passes them over. */
   ofOwnFiles?: { packageName: string; versionId: string };
}

/** How an input stands. */
export interface InputState {
   verdict: ReturnType<typeof judge>;
   /** The last check that finished is older than the ages allow. */
   overdue?: true;
   /** When the last check that finished began, of the place it is read from now. */
   checkedAt?: Date;
   /** When a finished check last found other than the one before it. */
   changedAt?: Date;
   /** When a check last tried to read it. */
   lastAttempt?: Date;
   /** Why that one did not finish: the database's own words, for no caller. */
   unfinished?: string;
}

export class InputChecker {
   private readonly connections = new Map<string, ConnectionChecks>();
   private readonly verdicts = new KeptVerdicts();

   constructor(private readonly parts: CheckerParts) {}

   /**
    * How each of `inputs` stands for a query that is about to read them, after
    * the check it has to wait for, if any. A `waiting` one is answered with
    * `INPUT_CHECK_PENDING`; where age starts no checks, only one that
    * {@link isUntrusted} is.
    * `loadedAt` is when the version was loaded.
    *
    * `runsSqlOn` names the connections that the query itself will run SQL on,
    * or would were it not refused: else nothing sees that a broken input is
    * repaired where age starts no check.
    * An overdue check may start a warehouse there, since the query needs it
    * next; on any other (an extract or a stored table elsewhere answers) it
    * may not, so what the catalog does not tell waits for a build, a request or
    * a query that does.
    */
   async beforeQuery(
      environmentId: string,
      inputs: readonly VersionInput[],
      loadedAt: Date,
      runsSqlOn: ReadonlySet<string>,
   ): Promise<InputState[]> {
      const waits = [...this.byConnection(inputs)].flatMap(([name, group]) =>
         this.startNeeded(
            environmentId,
            name,
            group,
            loadedAt,
            runsSqlOn.has(name),
         ),
      );
      if (waits.length > 0) {
         // One wait, however many connections the query reads.
         await endedInTime(
            Promise.all(waits).then(() => {}),
            this.parts.clock,
         );
      }
      const factsOf = this.factsOf(environmentId);
      return inputs.map((input) => {
         const facts = factsOf(input.name.connectionName);
         const state = this.judged(environmentId, input, facts);
         const trusted =
            state.verdict.state === "waiting" &&
            facts &&
            !this.ages(facts, false) &&
            !isUntrusted(input, facts, state);
         return trusted ? { ...state, verdict: BOUND } : state;
      });
   }

   /**
    * How each of `inputs` stands after a check that began at `notBefore` or
    * later, whatever their age. One whose `checkedAt` is earlier was not
    * reached by it, or not in the minute that this waits at most, and stands
    * as it did.
    */
   async check(
      environmentId: string,
      inputs: readonly VersionInput[],
      notBefore: Date,
   ): Promise<InputState[]> {
      const before = this.factsOf(environmentId);
      const checks = Promise.all(
         [...this.byConnection(inputs)].map(([name, group]) => {
            const reachable = group.filter((input) =>
               canCheck(this.judged(environmentId, input, before(name))),
            );
            return reachable.length > 0
               ? this.checksOf(environmentId, name).check(
                    reachable.map((input) => asking(input, true)),
                    notBefore,
                 )
               : undefined;
         }),
      ).then(() => {});
      await endedInTime(checks, this.parts.clock, LONGEST_WAIT_MS);
      const after = this.factsOf(environmentId);
      return inputs.map((input) =>
         this.judged(environmentId, input, after(input.name.connectionName)),
      );
   }

   /**
    * Records what a capture read as checks of the same start would, and as
    * nothing else: it changes how an input stands, never what a build plan or
    * an address is made from. A reading older than the last check changes
    * nothing, and one of a place that the connection has left is dropped. Give
    * each column that was read, with all that Malloy read of it. It never
    * rejects.
    */
   async recordReadings(
      environmentId: string,
      readings: readonly CapturedReading[],
   ): Promise<void> {
      const reads = new Map<string, CapturedReading[]>();
      for (const one of readings) {
         if (this.passesOver(one.input)) continue;
         const key = JSON.stringify([
            one.input.connectionName,
            one.startedAt.getTime(),
            one.identity.value,
         ]);
         reads.set(key, [...(reads.get(key) ?? []), one]);
      }
      await Promise.all(
         [...reads.values()].map((read) => {
            const [{ input, startedAt, identity }] = read;
            return this.checksOf(environmentId, input.connectionName).take(
               { startedAt, identity },
               read,
            );
         }),
      );
   }

   /** How each of `inputs` stands by the last check; starts none. */
   states(
      environmentId: string,
      inputs: readonly VersionInput[],
   ): InputState[] {
      const factsOf = this.factsOf(environmentId);
      return inputs.map((input) =>
         this.judged(environmentId, input, factsOf(input.name.connectionName)),
      );
   }

   /**
    * The database rejected a query on `inputs` for a table or a column that is
    * gone, or for a type: checks them beside it, so that the next query is
    * told why. At most once an hour for one input, since the query itself may
    * be wrong, and not within a minute of another check of it.
    */
   noteRejected(environmentId: string, inputs: readonly VersionInput[]): void {
      const now = this.parts.clock.now().getTime();
      const factsOf = this.factsOf(environmentId);
      for (const [name, group] of this.byConnection(inputs)) {
         const checks = this.checksOf(environmentId, name);
         const doubted = group.flatMap((input) => {
            const judged = this.judged(environmentId, input, factsOf(name));
            const { lastAttempt } = judged;
            const isRecent =
               lastAttempt !== undefined &&
               now - lastAttempt.getTime() <= 60_000;
            const asked = asking(input, true);
            return canCheck(judged) && !isRecent && checks.mayDoubt(asked)
               ? [asked]
               : [];
         });
         if (doubted.length > 0) void checks.check(doubted);
      }
   }

   /** A build runs on the connection now. A query says so by itself. */
   noteUse(environmentId: string, connectionName: string): void {
      this.checksOf(environmentId, connectionName).noteUse();
   }

   /** Starts the check that a query's read of `inputs` needs; the ends it waits for. */
   private startNeeded(
      environmentId: string,
      connectionName: string,
      inputs: readonly VersionInput[],
      loadedAt: Date,
      runsSql: boolean,
   ): Promise<void>[] {
      const facts = this.parts.facts(environmentId, connectionName);
      if (!facts) return [];
      const checks = this.checksOf(environmentId, connectionName);
      const ages = this.ages(facts, checks.isQuiet(this.parts.intervalMs()));
      checks.noteUse();
      const connection = {
         ages,
         since: facts.editedAt > loadedAt ? facts.editedAt : loadedAt,
      };
      const waits: Promise<void>[] = [];
      const needed = { wait: [] as InputName[], beside: [] as InputName[] };
      for (const input of inputs) {
         const judged = this.judged(environmentId, input, facts);
         if (!canCheck(judged)) continue;
         const asked = asking(input, false);
         checks.noteRead(asked);
         const { verdict } = judged;
         const need = checkNeed(
            {
               ...judged,
               unfinished: judged.unfinished !== undefined,
               state: verdict.state,
               notLookedFor:
                  verdict.state === "waiting" &&
                  verdict.notLookedFor === true &&
                  judged.unfinished === undefined &&
                  !checks.lookedFor(asked, judged.lastAttempt),
               untrusted: isUntrusted(input, facts, judged),
               ...(runsSql ? { mayWake: checks.lastWakeOf(asked) } : {}),
            },
            connection,
            this.parts.clock.now(),
         );
         if (need === "none") continue;
         // One that no check of now has read has no other way to an answer. Any
         // other broken one is read by no query, so it wakes a warehouse only
         // now and then.
         const isUnread =
            verdict.state === "waiting" ||
            (verdict.state === "broken" && verdict.unread === true);
         const mayWake =
            need === "wait" &&
            (isUnread ||
               (verdict.state === "bound" && runsSql) ||
               (verdict.state === "broken" &&
                  runsSql &&
                  checks.mayWakeForBroken(asked)));
         // The query runs there itself, so a check beside it wakes nothing more.
         const repeats =
            need === "beside" &&
            runsSql &&
            (!ages || checks.lastWakeOf(asked).failed === true) &&
            (isUnread || checks.mayWakeForBroken(asked));
         needed[need].push(asking(input, mayWake || repeats));
      }
      // The first to start takes the others along, as all were noted.
      if (needed.wait.length > 0) waits.push(checks.check(needed.wait));
      if (needed.beside.length > 0) void checks.check(needed.beside);
      return waits;
   }

   private passesOver({ connectionName }: InputName): boolean {
      return (
         connectionName === PACKAGE_SANDBOX_CONNECTION && !this.parts.ofOwnFiles
      );
   }

   /** Those a check can be asked for, by connection. */
   private byConnection(
      inputs: readonly VersionInput[],
   ): Map<string, VersionInput[]> {
      const groups = new Map<string, VersionInput[]>();
      for (const input of inputs) {
         if (this.passesOver(input.name)) continue;
         const { connectionName } = input.name;
         groups.set(connectionName, [
            ...(groups.get(connectionName) ?? []),
            input,
         ]);
      }
      return groups;
   }

   private ages(facts: ConnectionFacts, idle: boolean): CheckAges | undefined {
      return checkAges({ ...facts, idle, intervalMs: this.parts.intervalMs() });
   }

   /** The settings of the moment, asked for once per connection. */
   private factsOf(environmentId: string) {
      const known = new Map<string, ConnectionFacts | undefined>();
      return (name: string): ConnectionFacts | undefined => {
         if (!known.has(name)) {
            known.set(name, this.parts.facts(environmentId, name));
         }
         return known.get(name);
      };
   }

   private judged(
      environmentId: string,
      { name, contract, capturedBy, refusedBefore }: VersionInput,
      facts: ConnectionFacts | undefined,
   ): InputState {
      if (this.passesOver(name)) return { verdict: BOUND };
      if (!facts) {
         return {
            verdict: judge(contract, undefined, { removed: true }, capturedBy),
         };
      }
      const now = {
         identity: facts.identity.value,
         dialect: facts.dialect,
         readerVersion: READER_VERSION,
      };
      const seen = this.parts.observations.seen(
         environmentId,
         name.connectionName,
         name,
         contract,
      );
      const verdict = asBefore(
         this.verdicts.of(contract, seen, now, capturedBy),
         refusedBefore,
      );
      const ofNow =
         seen?.connectionIdentity === now.identity &&
         seen.readerVersion === now.readerVersion;
      const quiet = this.connections
         .get(connectionKey(environmentId, name.connectionName))
         ?.looksQuiet(this.parts.intervalMs());
      const ages = this.ages(facts, quiet ?? true);
      const overdue =
         ofNow &&
         ages !== undefined &&
         seen.checkedAt !== undefined &&
         this.parts.clock.now().getTime() - seen.checkedAt.getTime() >
            ages.overdueMs;
      return {
         verdict,
         ...(overdue ? { overdue } : {}),
         ...(ofNow
            ? {
                 checkedAt: seen.checkedAt,
                 lastAttempt: seen.lastAttempt,
                 changedAt: seen.changedAt,
                 ...(seen.unfinished !== undefined
                    ? { unfinished: seen.unfinished }
                    : {}),
              }
            : {}),
      };
   }

   private checksOf(
      environmentId: string,
      connectionName: string,
   ): ConnectionChecks {
      const key = connectionKey(environmentId, connectionName);
      let checks = this.connections.get(key);
      if (!checks) {
         const { observations, facts, open, describe, broken, columns, clock } =
            this.parts;
         checks = new ConnectionChecks(
            {
               identity: () => facts(environmentId, connectionName)?.identity,
               read: async (inputs) => {
                  const readings = await readInputs(
                     toldNativeTypes(
                        environmentId,
                        (name) => open(environmentId, name),
                        describe,
                     ),
                     inputs,
                  );
                  return this.parts.ofOwnFiles
                     ? readings.map(readAgainWhereRefused)
                     : readings;
               },
               record: (check, readings) => {
                  logUnread(
                     environmentId,
                     connectionName,
                     readings,
                     this.parts.ofOwnFiles,
                  );
                  return observations.record(
                     environmentId,
                     connectionName,
                     { ...check, readerVersion: READER_VERSION },
                     readings,
                  );
               },
               broken: () => broken(environmentId, connectionName),
               checkedAt: (input) =>
                  observations.seen(environmentId, connectionName, input)
                     ?.checkedAt,
               columns: (input) => columns(environmentId, input),
               lacksMore: (input, reading) => {
                  const now = facts(environmentId, connectionName);
                  const seen = observations.seen(
                     environmentId,
                     connectionName,
                     input,
                  );
                  const isOfNow =
                     seen?.readerVersion === READER_VERSION &&
                     seen.connectionIdentity === now?.identity.value;
                  const needed = [
                     ...(input.columns ?? []),
                     ...columns(environmentId, input),
                  ];
                  return lacksMore(
                     { ...input, columns: needed },
                     reading,
                     isOfNow ? seen : undefined,
                     now?.dialect,
                  );
               },
            },
            clock,
         );
         this.connections.set(key, checks);
      }
      return checks;
   }
}

/** A build may ask while a transaction of its own is open, and a request holds a caller. */
const LONGEST_WAIT_MS = 60_000;

const connectionKey = (environmentId: string, connectionName: string): string =>
   JSON.stringify([environmentId, connectionName]);
/** An input that its contract alone vouches for. */
const BOUND: InputState["verdict"] = { state: "bound", widened: [] };

/** `verdict`, or while no check has read the input, what `refusedBefore` says of it. */
function asBefore(
   verdict: InputState["verdict"],
   refusedBefore: VersionInput["refusedBefore"],
): InputState["verdict"] {
   const isRead =
      verdict.state === "broken" ||
      (verdict.state === "bound" ? !verdict.unread : verdict.readBefore);
   if (!refusedBefore || isRead) return verdict;
   if (refusedBefore === "unread") {
      return verdict.state === "waiting" ? verdict : { state: "waiting" };
   }
   const finding = { kind: "refused_before", ...refusedBefore } as const;
   return { state: "broken", finding, unread: true };
}

/** Whether nothing vouches for a waiting input until a check has read it. */
const isUntrusted = (
   input: VersionInput,
   facts: ConnectionFacts,
   { verdict }: InputState,
): boolean =>
   mayReadOtherwise(input, facts) ||
   (input.refusedBefore === "unread" &&
      !(verdict.state === "waiting" && verdict.readBefore));

/** Whether a check can change how it stands: not where the settings alone decide. */
const canCheck = ({ verdict }: InputState): boolean =>
   !(
      verdict.state === "broken" &&
      (verdict.finding.kind === "connection_removed" ||
         verdict.finding.kind === "dialect_changed")
   );

/** `input` as a check is asked for it, with the columns that its version reads. */
const asking = (
   {
      name: { connectionName, kind, asked },
      contract,
      capturedBy,
   }: VersionInput,
   mayWakeCompute: boolean,
): InputName => ({
   connectionName,
   kind,
   asked,
   columns: neededColumns(contract, capturedBy),
   ...(mayWakeCompute ? { mayWakeCompute } : {}),
});

/**
 * Whether DuckDB 2.0 may read the input as another type than the 1.x that the
 * contract was captured on did: nothing is trusted of it before a check. Of a
 * table as of a file, since a view may read one.
 */
export const mayReadOtherwise = (
   { capturedBy }: Pick<VersionInput, "capturedBy">,
   { dialect }: Partial<ConnectionFacts>,
): boolean => dialect === "duckdb" && ranDuckdb1(capturedBy);

/**
 * SQL over a file that DuckDB refuses did not read: the data alone may be why, and
 * no other check would find it back.
 */
const readAgainWhereRefused = (reading: Reading): Reading =>
   "gone" in reading &&
   reading.detail !== undefined &&
   isDuckDBSqlRefused(reading.detail, true)
      ? { notFinished: reading.detail }
      : reading;
