// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Captures a version that its host accepted before and that has no contract, so that
 * nothing says which release published it. Before 0.31.0 the address of a stored table
 * could go without the types of a column. The manifest that the host names tells: the
 * rule that finds the tables in it is the one that they were built by.
 */

import type { Version } from "../../storage/DatabaseInterface";
import type { StartingEnvironment } from "../environment/environment";
import { addressesNow } from "../materialization";
import { Away } from "./away";
import { connectionsNow } from "./bind_at_start";
import { captureSaves } from "./capture_saves";

const MANIFEST_TIMEOUT_MS = 30_000;

type Captured = Exclude<
   Awaited<ReturnType<typeof captureSaves>>,
   { refused: unknown }
>;

/**
 * Not `isDecided`: the manifest, or what the version reads, could not be read, or a
 * connection was away, so a later try may choose the other rule. No contract of it is to be kept until then.
 */
export async function captureByManifest(
   environment: StartingEnvironment,
   row: Version,
   given: Omit<Parameters<typeof captureSaves>[2], "published" | "file">,
): Promise<Captured & { published: "since" | "before"; isDecided: boolean }> {
   const capturedAs = async (published: "since" | "before") => {
      const made = await captureSaves(environment, row, {
         ...given,
         file: undefined,
         published,
      });
      if ("refused" in made) {
         throw new Error("Only a new publish is refused for what it reads.");
      }
      return { ...made, published };
   };
   const since = await capturedAs("since");
   if (row.manifestPath === null) return { ...since, isDecided: true };
   const manifest = await environment.manifestTables(
      row,
      AbortSignal.any([given.signal, AbortSignal.timeout(MANIFEST_TIMEOUT_MS)]),
   );
   given.signal.throwIfAborted();
   if (typeof manifest !== "object" || manifest === null) {
      return { ...since, isDecided: false };
   }
   const built = Object.keys(manifest.tables);
   let isAway = false;
   const found = async ({ captured: { saves } }: Captured) => {
      const storedTables = saves.storedTables?.facts;
      if (!storedTables || "failed" in storedTables) return 0;
      const connections = await connectionsNow(
         environment,
         storedTables.connections,
         { away: new Away() },
      );
      // A table on one that is away has no address by either rule.
      isAway ||= storedTables.connections.some(
         (name) => !connections.has(name),
      );
      const addresses = addressesNow(storedTables, {
         environmentName: environment.environmentName,
         packageName: row.packageName,
         connection: (name) => connections.get(name),
         // Only counted here: a bind withholds what two connections share.
         digestShared: {},
      });
      return built.filter((address) => addresses.has(address)).length;
   };
   const foundSince = await found(since);
   if (foundSince === built.length) return { ...since, isDecided: true };
   const before = await capturedAs("before");
   return (await found(before)) > foundSince
      ? { ...before, isDecided: true }
      : { ...since, isDecided: !isAway && since.captured.missing.length === 0 };
}
