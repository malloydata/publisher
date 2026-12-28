// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The server's one {@link LiveChecks}, joined to its environments and to the
 * store that keeps what checks have found; and what the versions that the
 * server holds are to it.
 */

import {
   type ConnectionIdentity,
   connectionIdentity,
} from "../address/connection_identity";
import type { Environment } from "../environment/environment";
import { describeOutputTypes } from "../extracts/describe_extract";
import { LiveChecks } from "../inputs/live_checks";
import type { InputName, Reading } from "../inputs/read_inputs";
import { settings } from "../../settings";

/** What reads through each connection counts for, by the connection's name. */
type Places = ReadonlyMap<string, ConnectionIdentity>;

/** What a capture read of one input. */
interface CaptureRead {
   input: InputName;
   reading: Reading;
   startedAt: Date;
}

/** What tells the checks of the versions that the server holds. */
export interface HeldChecks extends Pick<LiveChecks, "hold" | "release"> {
   /** What says which of a version's queries may run. Absent: nothing is checked. */
   checks?: LiveChecks;
   /** Where each connection points and who logs in, now: take it before a capture. */
   places(environmentId: string): Places;
   /**
    * Records what a capture read as the checks that they are. Wait for it
    * before {@link LiveChecks.hold}. A connection that `places`, of before the
    * capture, does not have is left out.
    */
   recordReadings(
      environmentId: string,
      readings: readonly CaptureRead[],
      places: Places,
   ): Promise<void>;
}

type Environments = () => Iterable<
   Pick<Environment, "catalogId" | "checkedConnections">
>;

/** The checks over `environments`, asked at each use, and what `store` keeps of them. */
export async function liveChecks(
   store: Parameters<typeof LiveChecks.open>[0],
   environments: Environments,
): Promise<{ checks: LiveChecks; held: HeldChecks }> {
   const connections = (environmentId: string) => {
      for (const each of environments()) {
         if (each.catalogId() === environmentId) {
            return each.checkedConnections();
         }
      }
      return undefined;
   };
   const checks = await LiveChecks.open(store, {
      describe: describeOutputTypes,
      connections,
      intervalMs: () => settings.get("inputs.checkIntervalSeconds") * 1000,
   });
   return {
      checks,
      held: {
         checks,
         hold: (...args) => checks.hold(...args),
         release: (version) => checks.release(version),
         places: (environmentId) => {
            const found = connections(environmentId);
            return new Map(
               found?.names().flatMap((name) => {
                  const now = found.settings(name);
                  return now
                     ? [
                          [
                             name,
                             connectionIdentity(now.config, now.destinations),
                          ] as const,
                       ]
                     : [];
               }),
            );
         },
         recordReadings: (environmentId, readings, places) =>
            checks.recordReadings(
               environmentId,
               readings.flatMap((read) => {
                  const identity = places.get(read.input.connectionName);
                  return identity ? [{ ...read, identity }] : [];
               }),
            ),
      },
   };
}
