// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Faults for a listing that a package-load worker runs, where a spec's own
 * spies do not reach. A spec writes them to a file that
 * `faulted_listing_worker.ts` reads at each step it can fail; the file is
 * named by the process, which a worker thread shares.
 */
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import {
   __setPackageLoadPoolForTests,
   PackageLoadPool,
} from "../service/package/load/package_load_pool";

interface ListingFaults {
   /** The listing never answers: its worker is busy with it until it is stopped. */
   hold?: true;
   /** Building the report manifest of this model throws. */
   manifestThrowsFor?: string;
   /** This model gives no report facts and no error. */
   noFactsFor?: string;
   /** The lint of the given tags throws. */
   lintThrows?: true;
   /** The `.malloynb` cell check of every model throws. */
   cellCheckThrows?: true;
   /** The curation warnings, an early step of the report lint, throw. */
   curationThrows?: true;
   /**
    * The load gates' async step (a model's prepared cell queries): `hold`
    * waits there, until a later `setListingFaults` says `pass` (go on) or
    * `throw` (fail with "boom"). {@link listingGatesEntered} says when a
    * worker waits there.
    */
   gates?: "hold" | "pass" | "throw";
}

/** The same text as in `faulted_listing_worker.ts`. */
const FAULTS_FILE = path.join(
   os.tmpdir(),
   `publisher-listing-faults-${process.pid}.json`,
);

const WORKER = new URL("./faulted_listing_worker.ts", import.meta.url);

/** From now on, a listing on a worker of {@link useFaultedListingPool} has `faults`. */
export function setListingFaults(faults: ListingFaults): void {
   fs.writeFileSync(FAULTS_FILE, JSON.stringify(faults));
}

/** No fault from now on. */
export function clearListingFaults(): void {
   fs.rmSync(FAULTS_FILE, { force: true });
   fs.rmSync(`${FAULTS_FILE}.entered`, { force: true });
}

/** Resolves once a worker waits in the gates' step that `gates: "hold"` holds. */
export async function listingGatesEntered(): Promise<void> {
   while (!fs.existsSync(`${FAULTS_FILE}.entered`)) {
      await new Promise((turn) => setTimeout(turn, 5));
   }
}

/** Loads run on real workers that take the faults. Undo with {@link restoreListingPool}. */
export async function useFaultedListingPool(): Promise<PackageLoadPool> {
   clearListingFaults();
   const pool = new PackageLoadPool(1, WORKER);
   await __setPackageLoadPoolForTests(pool);
   return pool;
}

export async function restoreListingPool(): Promise<void> {
   clearListingFaults();
   await __setPackageLoadPoolForTests(null);
}

/** Whether a worker of `pool` has a job now. */
export const listingPoolBusy = (pool: PackageLoadPool): boolean =>
   (pool as unknown as { workers: { inFlight: Set<string> }[] }).workers.some(
      (w) => w.inFlight.size > 0,
   );
