// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import fs from "fs";
import path from "path";
import { PUBLISHER_DATA_DIR } from "../constants";
import { logger } from "../logger";
import { lazyInstrument, publisherMeter } from "../telemetry";
import { UNUSABLE_DIR } from "./unusable_store";

/** How often the disk is read, whatever the scrape rate. */
export const SAMPLE_INTERVAL_MS = 15_000;

/** A reading older than this no longer stands for the disk, so it is not reported. */
export const STALE_AFTER_MS = 60_000;

/** The `directory` label of `publisher_root_free_bytes`. */
export type FreeSpaceDirectory = "root" | "publisher_data";

/** docs/configuration.md quotes both descriptions. */
export const ROOT_FREE_BYTES_DESCRIPTION =
   "Bytes the server can still write in `directory`, as its filesystem reports them: `root` is the server root (`publisher.db`), `publisher_data` is `publisher_data/` in it (packages), often a volume of its own. On one filesystem both read the same, so do not add them up; until `publisher_data/` exists its series reads the root's. 0 means full. Read every 15s, not at the scrape. `NaN` while it is unknown: the root is missing, the filesystem reports no size, or there is no reading from the last 60s.";
export const SET_ASIDE_DESCRIPTION =
   "Stores set aside under `.unusable/` in the store's directory, which is the server root unless `store.directory` is set (`store.onUnusable=recreate`), each a whole copy of a store that takes disk space until it is deleted. Normally 0 or 1. It can read 2 while a boot replaces an older one; more than 1 for long means a removal failed. Read every 15s, not at the scrape. `NaN` while it is unknown: the root is missing, the folder cannot be read, or there is no reading from the last 60s.";

/** The fields read of `fs.StatsFs`; Bun and newer Node releases also report `frsize`. */
interface FilesystemStats {
   bsize: number;
   frsize?: number;
   blocks: number;
   bavail: number;
}

/** What a sampler reads, injectable for tests. Bun on Windows can resolve `undefined` for a missing path. */
export interface RootDiskProbes {
   statfs?: (path: string) => Promise<FilesystemStats | undefined>;
   readdir?: (path: string) => Promise<{ isDirectory(): boolean }[]>;
   stat?: (path: string) => Promise<unknown>;
   /** A monotonic clock in ms. */
   now?: () => number;
}

/** One disk read and its last answer. */
class DiskReading {
   private last: { value: number; at: number } | null = null;
   private failures = 0;
   private warned = false;

   constructor(
      private readonly metric: string,
      private readonly path: string,
      private readonly read: () => Promise<number>,
      private readonly now: () => number,
   ) {}

   /**
    * The last value, or NaN when it is unknown or too old. NaN and not no
    * observation: the metrics SDK repeats a series' last value at every scrape
    * that observes nothing, so a lost disk would keep its last reading.
    */
   current(): number {
      if (!this.last || this.now() - this.last.at > STALE_AFTER_MS) {
         return NaN;
      }
      return this.last.value;
   }

   async refresh(): Promise<void> {
      try {
         const value = await this.read();
         this.last = { value, at: this.now() };
         this.failures = 0;
         this.warned = false;
      } catch (error) {
         this.last = null;
         // The first read can come before the boot has created the root.
         if (++this.failures > 1) {
            this.warnOnce(
               `${this.metric} is unknown and reads NaN: its disk read fails`,
               error instanceof Error ? error.message : String(error),
            );
         }
      }
   }

   /** The read has been out for `waitedMs`, and holds up those after it. */
   stalled(waitedMs: number): void {
      this.warnOnce(
         "The server root's disk gauges are unknown and read NaN: a disk read does not return",
         `no answer in ${Math.round(waitedMs / 1000)}s`,
      );
   }

   private warnOnce(message: string, error: string): void {
      if (this.warned) return;
      this.warned = true;
      logger.warn(message, { path: this.path, error });
   }
}

let observed: RootDiskSampler | null = null;
const diskGauges = lazyInstrument(() => {
   const meter = publisherMeter();
   const free = meter.createObservableGauge("publisher_root_free_bytes", {
      description: ROOT_FREE_BYTES_DESCRIPTION,
      unit: "By",
   });
   free.addCallback((result) => {
      if (!observed) return;
      for (const directory of ["root", "publisher_data"] as const) {
         result.observe(observed.freeBytes(directory), { directory });
      }
   });
   const setAside = meter.createObservableGauge("publisher_store_set_aside", {
      description: SET_ASIDE_DESCRIPTION,
   });
   setAside.addCallback((result) => {
      if (observed) result.observe(observed.storesSetAside());
   });
   return { free, setAside };
});

/**
 * `publisher_root_free_bytes` and `publisher_store_set_aside`: reads the
 * server root's disk asynchronously on its own unref'd timer and keeps the
 * answers, so a scrape only reads memory and a slow or hung disk delays
 * neither it nor the main thread. It creates nothing under the root.
 *
 * The reads go one after the other, never two at once: a disk that hangs (a
 * network mount whose server is gone) holds one thread of the runtime's I/O
 * pool, which has four under Node. The price is that a hang in one directory
 * leaves every gauge unknown until it answers.
 */
export class RootDiskSampler {
   private readonly free: Record<FreeSpaceDirectory, DiskReading>;
   private readonly setAside: DiskReading;
   private readonly now: () => number;
   private inFlight: { reading: DiskReading; since: number } | null = null;
   private timer: ReturnType<typeof setInterval> | null = null;

   /** `storeDirectory` is where publisher.db is (`store.directory`): the root unless set. */
   constructor(
      root: string,
      probes: RootDiskProbes = {},
      storeDirectory: string = root,
   ) {
      const statfs = probes.statfs ?? ((p) => fs.promises.statfs(p));
      const readdir =
         probes.readdir ??
         ((p) => fs.promises.readdir(p, { withFileTypes: true }));
      const stat = probes.stat ?? ((p) => fs.promises.stat(p));
      const now = (this.now = probes.now ?? (() => performance.now()));
      const data = path.join(root, PUBLISHER_DATA_DIR);
      const unusable = path.join(storeDirectory, UNUSABLE_DIR);
      this.free = {
         root: new DiskReading(
            "publisher_root_free_bytes",
            root,
            async () => freeBytes(await statfs(root)),
            now,
         ),
         publisher_data: new DiskReading(
            "publisher_root_free_bytes",
            data,
            // Until it exists, the root's filesystem is where it would be made.
            async () =>
               freeBytes(
                  (await statfs(data).catch(undefinedIfMissing)) ??
                     (await statfs(root)),
               ),
            now,
         ),
      };
      this.setAside = new DiskReading(
         "publisher_store_set_aside",
         unusable,
         async () => {
            const entries = await readdir(unusable).catch(undefinedIfMissing);
            // The journal of a move is a file beside the stores.
            if (entries) return entries.filter((e) => e.isDirectory()).length;
            // No folder is no store set aside, unless its directory is gone too.
            if (!(await stat(storeDirectory))) throw new Error(MISSING);
            return 0;
         },
         now,
      );
      observeRootDisk(this);
   }

   freeBytes(directory: FreeSpaceDirectory): number {
      return this.free[directory].current();
   }

   storesSetAside(): number {
      return this.setAside.current();
   }

   /** Reads each once, in turn, unless a round is still out; never rejects. */
   async sample(): Promise<void> {
      if (this.inFlight) {
         const waited = this.now() - this.inFlight.since;
         if (waited >= STALE_AFTER_MS) this.inFlight.reading.stalled(waited);
         return;
      }
      for (const reading of [
         this.free.root,
         this.free.publisher_data,
         this.setAside,
      ]) {
         this.inFlight = { reading, since: this.now() };
         await reading.refresh();
      }
      this.inFlight = null;
   }

   start(): void {
      if (this.timer) return;
      void this.sample();
      this.timer = setInterval(() => void this.sample(), SAMPLE_INTERVAL_MS);
      // Never keeps the process alive.
      this.timer.unref?.();
   }

   stop(): void {
      if (!this.timer) return;
      clearInterval(this.timer);
      this.timer = null;
   }
}

const MISSING = "the path does not exist";

/** For `.catch`: a missing path is `undefined`, as Bun on Windows can answer it; any other failure stands. */
function undefinedIfMissing(error: unknown): undefined {
   if ((error as { code?: unknown }).code !== "ENOENT") throw error;
   return undefined;
}

function observeRootDisk(sampler: RootDiskSampler): void {
   observed = sampler;
   diskGauges();
}

function freeBytes(stats: FilesystemStats | undefined): number {
   if (!stats) throw new Error(MISSING);
   // A filesystem that cannot say answers zeros, which would read as full.
   if (!(stats.blocks > 0)) throw new Error("the filesystem reports no size");
   // The counts are in fragments, which some mounts size apart from a block.
   return stats.bavail * (stats.frsize || stats.bsize);
}
