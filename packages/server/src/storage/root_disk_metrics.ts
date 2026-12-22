// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import fs from "fs";
import path from "path";
import { logger } from "../logger";
import { lazyInstrument, publisherMeter } from "../telemetry";
import { UNUSABLE_DIR } from "./unusable_store";

/** How often the disk is read, whatever the scrape rate. */
export const SAMPLE_INTERVAL_MS = 15_000;

/** A reading older than this no longer stands for the disk, so it is not reported. */
export const STALE_AFTER_MS = 60_000;

/** docs/configuration.md quotes both descriptions. */
export const ROOT_FREE_BYTES_DESCRIPTION =
   "Bytes the server can still write on the filesystem that holds the server root (`publisher.db`, `publisher_data/`), as that filesystem reports them. Read every 15s, not at the scrape. 0 means full. `NaN` while it is unknown: the root is missing, the filesystem reports no size, or it has not answered for 60s. An alert on a low value does not fire on `NaN`, so alert on that too.";
export const SET_ASIDE_DESCRIPTION =
   "Stores set aside under `.unusable/` in the server root (`store.onUnusable=recreate`), each a whole copy of a store that takes disk space until it is deleted. Normally 0 or 1: a new one replaces the older ones, so more means a removal failed. Read every 15s. `NaN` while it is unknown: the root is missing, or the folder cannot be read or has not answered for 60s.";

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

/**
 * The last answer of one asynchronous disk read. At most one read is in
 * flight: a disk that hangs (a network mount whose server is gone) holds one
 * thread of the runtime's I/O pool, not one more per tick.
 */
class DiskReading {
   private last: { value: number; at: number } | null = null;
   private startedAt: number | null = null;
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
      if (this.startedAt !== null) {
         const waited = this.now() - this.startedAt;
         if (waited >= STALE_AFTER_MS) {
            this.warnOnce(`no answer in ${Math.round(waited / 1000)}s`);
         }
         return;
      }
      this.startedAt = this.now();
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
               error instanceof Error ? error.message : String(error),
            );
         }
      } finally {
         this.startedAt = null;
      }
   }

   private warnOnce(error: string): void {
      if (this.warned) return;
      this.warned = true;
      logger.warn(
         `${this.metric} is unknown and reads NaN: its disk read fails`,
         {
            path: this.path,
            error,
         },
      );
   }
}

let observed: RootDiskSampler | null = null;
const diskGauges = lazyInstrument(() => {
   const meter = publisherMeter();
   const free = meter.createObservableGauge("publisher_root_free_bytes", {
      description: ROOT_FREE_BYTES_DESCRIPTION,
   });
   free.addCallback((result) => {
      if (observed) result.observe(observed.freeBytes());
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
 */
export class RootDiskSampler {
   private readonly free: DiskReading;
   private readonly setAside: DiskReading;
   private timer: ReturnType<typeof setInterval> | null = null;

   constructor(root: string, probes: RootDiskProbes = {}) {
      const statfs = probes.statfs ?? ((p) => fs.promises.statfs(p));
      const readdir =
         probes.readdir ??
         ((p) => fs.promises.readdir(p, { withFileTypes: true }));
      const stat = probes.stat ?? ((p) => fs.promises.stat(p));
      const now = probes.now ?? (() => performance.now());
      const unusable = path.join(root, UNUSABLE_DIR);
      this.free = new DiskReading(
         "publisher_root_free_bytes",
         root,
         async () => freeBytes(await statfs(root)),
         now,
      );
      this.setAside = new DiskReading(
         "publisher_store_set_aside",
         unusable,
         async () => {
            try {
               // The journal of a move is a file beside the stores.
               return (await readdir(unusable)).filter((entry) =>
                  entry.isDirectory(),
               ).length;
            } catch (error) {
               if ((error as { code?: unknown }).code !== "ENOENT") throw error;
               // No folder is no store set aside, unless the root is gone too.
               if (!(await stat(root))) throw error;
               return 0;
            }
         },
         now,
      );
      observeRootDisk(this);
   }

   freeBytes(): number {
      return this.free.current();
   }

   storesSetAside(): number {
      return this.setAside.current();
   }

   /** Reads both once; never rejects. */
   async sample(): Promise<void> {
      await Promise.all([this.free.refresh(), this.setAside.refresh()]);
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

function observeRootDisk(sampler: RootDiskSampler): void {
   observed = sampler;
   diskGauges();
}

function freeBytes(stats: FilesystemStats | undefined): number {
   if (!stats) throw new Error("the path does not exist");
   // A filesystem that cannot say answers zeros, which would read as full.
   if (!(stats.blocks > 0)) throw new Error("the filesystem reports no size");
   // The counts are in fragments, which some mounts size apart from a block.
   return stats.bavail * (stats.frsize || stats.bsize);
}
