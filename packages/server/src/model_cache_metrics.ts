// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Telemetry for the compiled models held in memory (`service/model/model_cache.ts`):
 * what they take beside their limit, and how often one had to be read from disk.
 */

import { lazyCounter, lazyInstrument, publisherMeter } from "./telemetry";

interface ModelCacheSize {
   values: number;
   bytes: number;
   maxBytes: number;
}

const reads = lazyCounter(
   "publisher_model_cache_reads_total",
   "Uses of a compiled model or of what search builds from one. Label: from, where it was when it was asked for ('memory', being read included | 'disk'). Many from 'disk' while publisher_model_cache_bytes is at its limit say that packageLoad.modelCacheMaxBytes is too small.",
);

export function recordModelCacheRead(from: "memory" | "disk"): void {
   reads().add(1, { from });
}

let observed: (() => ModelCacheSize) | null = null;

const gauges = lazyInstrument(() => {
   const meter = publisherMeter();
   const bytes = meter.createObservableGauge("publisher_model_cache_bytes", {
      description:
         "Memory the cached compiled models take, estimated from the size of their saves, with the query models and copies that queries made of them. What a version works out about a model, and what the server keeps by model beside it, is not counted. It is over publisher_model_cache_max_bytes only while the models in use do not fit: one in use never leaves.",
      unit: "By",
   });
   const maxBytes = meter.createObservableGauge(
      "publisher_model_cache_max_bytes",
      {
         description:
            "The limit of publisher_model_cache_bytes (packageLoad.modelCacheMaxBytes).",
         unit: "By",
      },
   );
   const entries = meter.createObservableGauge(
      "publisher_model_cache_entries",
      {
         description:
            "Compiled models, and what search builds from them, in memory now. One that several package versions use counts once.",
      },
   );
   meter.addBatchObservableCallback(
      (result) => {
         if (!observed) return;
         const size = observed();
         result.observe(bytes, size.bytes);
         result.observe(maxBytes, size.maxBytes);
         result.observe(entries, size.values);
      },
      [bytes, maxBytes, entries],
   );
   return bytes;
});

/** The gauges, from `read` at each scrape. */
export function observeModelCache(read: () => ModelCacheSize): void {
   observed = read;
   gauges();
}
