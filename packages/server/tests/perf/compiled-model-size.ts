// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// How large a package's compiled result is once encoded, and what compressing
// it saves and costs: M0 of the 0.30.0 plan, for the saved compiled model
// (part 2.7). Run it over package directories:
//
//   bun tests/perf/compiled-model-size.ts [--repeats 5] [--json FILE] DIR…
//
// It loads each package through the load pool as publishing one does, and
// encodes the whole outcome with the structured clone algorithm, which keeps
// shared references as the save must. The 0.30.0 codec does not exist yet, so
// its own overhead is not in these figures.

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import { heapStats } from "bun:jsc";
import {
   closeSync,
   fsyncSync,
   mkdtempSync,
   openSync,
   rmSync,
   writeFileSync,
   writeSync,
} from "fs";
import os from "os";
import path from "path";
import { deserialize, serialize } from "v8";
import * as zlib from "zlib";
import { PackageLoadPool } from "../../src/service/package/load/package_load_pool";

const CODECS: Record<
   string,
   {
      pack: (b: Uint8Array) => Uint8Array;
      unpack: (b: Uint8Array) => Uint8Array;
   }
> = {
   "gzip-1": {
      pack: (b) => zlib.gzipSync(b, { level: 1 }),
      unpack: (b) => zlib.gunzipSync(b),
   },
   "gzip-6": {
      pack: (b) => zlib.gzipSync(b, { level: 6 }),
      unpack: (b) => zlib.gunzipSync(b),
   },
   "zstd-1": {
      pack: (b) => Bun.zstdCompressSync(b, { level: 1 }),
      unpack: (b) => Bun.zstdDecompressSync(b),
   },
   "zstd-3": {
      pack: (b) => Bun.zstdCompressSync(b, { level: 3 }),
      unpack: (b) => Bun.zstdDecompressSync(b),
   },
   "zstd-9": {
      pack: (b) => Bun.zstdCompressSync(b, { level: 9 }),
      unpack: (b) => Bun.zstdDecompressSync(b),
   },
};

/** Milliseconds: the median and the range over the repeats. */
interface Timing {
   median: number;
   min: number;
   max: number;
}

function timed<T>(repeats: number, run: () => T): { value: T; ms: Timing } {
   const ms: number[] = [];
   let value!: T;
   // The first run warms the code up and is not counted.
   for (let i = 0; i <= repeats; i++) {
      const start = performance.now();
      value = run();
      if (i > 0) ms.push(performance.now() - start);
   }
   ms.sort((a, b) => a - b);
   return {
      value,
      ms: {
         median: ms[Math.floor(ms.length / 2)]!,
         min: ms[0]!,
         max: ms.at(-1)!,
      },
   };
}

async function retainedHeap(): Promise<number> {
   for (let i = 0; i < 2; i++) {
      Bun.gc(true);
      await Bun.sleep(50);
   }
   return heapStats().heapSize;
}

async function measure(dir: string, repeats: number, tmp: string) {
   const duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
   const malloyConfig = new MalloyConfig({ connections: {} });
   const connections = new FixedConnectionMap(
      new Map([["duckdb", duckdb]]),
      "duckdb",
   );
   malloyConfig.wrapConnections(() => connections);
   const pool = new PackageLoadPool(1);
   try {
      const sizes: number[] = [];
      const loadMs: number[] = [];
      let outcome: unknown;
      // Three compiles: the size of one package's result should not vary.
      for (let i = 0; i < 3; i++) {
         const start = performance.now();
         outcome = await pool.loadPackage({
            packagePath: dir,
            packageName: "pkg",
            environmentName: "m0",
            malloyConfig,
            defaultConnectionName: "duckdb",
            computeBuildPlan: true,
            refuseInvalidAnnotations: true,
            withEntities: true,
            publishedVersion: true,
         });
         loadMs.push(performance.now() - start);
         sizes.push(serialize(outcome).length);
      }
      // A model that did not compile is saved small, which would read as good news.
      const failed = (
         outcome as {
            models?: { modelPath: string; compilationError?: unknown }[];
         }
      ).models?.filter((m) => m.compilationError);
      if (failed?.length) {
         throw new Error(
            `${dir}: ${failed.map((m) => m.modelPath).join(", ")} did not compile`,
         );
      }
      const encoded = timed(repeats, () => serialize(outcome));
      const bytes = encoded.value;
      const decoded = timed(repeats, () => deserialize(bytes) as unknown);
      const before = await retainedHeap();
      const copies = Array.from(
         { length: 4 },
         () => deserialize(bytes) as unknown,
      );
      const heapPerCopy = ((await retainedHeap()) - before) / copies.length;
      const target = path.join(tmp, "saved");
      const written = (b: Uint8Array) =>
         timed(repeats, () => {
            const fd = openSync(target, "w");
            writeSync(fd, b);
            fsyncSync(fd);
            closeSync(fd);
         }).ms;
      const codecs = Object.fromEntries(
         Object.entries(CODECS).map(([name, c]) => {
            const packed = timed(repeats, () => c.pack(bytes));
            return [
               name,
               {
                  bytes: packed.value.length,
                  packMs: packed.ms,
                  unpackMs: timed(repeats, () => c.unpack(packed.value)).ms,
                  writeMs: written(packed.value),
               },
            ];
         }),
      );
      const parts = Object.entries(outcome as Record<string, unknown>)
         .map(([key, value]) => {
            try {
               return [key, serialize(value).length] as const;
            } catch {
               return [key, 0] as const;
            }
         })
         .sort((a, b) => b[1] - a[1])
         .slice(0, 8);
      return {
         dir,
         bytes: bytes.length,
         sizes,
         loadMs,
         // What losing the shared references would cost.
         jsonBytes: (() => {
            try {
               return JSON.stringify(outcome).length;
            } catch (error) {
               return String(error);
            }
         })(),
         encodeMs: encoded.ms,
         decodeMs: decoded.ms,
         writeMs: written(bytes),
         heapPerCopy,
         kept: copies.length,
         codecs,
         parts: Object.fromEntries(parts),
      };
   } finally {
      await pool.shutdown();
      await duckdb.close();
   }
}

const args = process.argv.slice(2);
const option = (name: string): string | undefined => {
   const at = args.indexOf(name);
   return at < 0 ? undefined : args.splice(at, 2)[1];
};
const repeats = Number(option("--repeats") ?? 5);
const json = option("--json");
const tmp = mkdtempSync(path.join(os.tmpdir(), "compiled-size-"));
try {
   const results = [];
   for (const dir of args) {
      const r = await measure(path.resolve(dir), repeats, tmp);
      results.push(r);
      console.log(JSON.stringify(r));
   }
   if (json) writeFileSync(json, JSON.stringify(results, null, 2));
} finally {
   rmSync(tmp, { recursive: true, force: true });
}
process.exit(0);
