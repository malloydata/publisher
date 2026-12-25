// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Meter, MeterProvider, Observable } from "@opentelemetry/api";

const HEAP_SPACE_METRICS = "v8js.memory.heap.";

interface MetricsInstrumentation {
   instrumentationName: string;
   setMeterProvider(provider: MeterProvider): void;
}

/**
 * Keeps OpenTelemetry's runtime-node instrumentation from reading the heap
 * spaces, and leaves its other metrics as they are.
 *
 * Under Bun its `v8.getHeapSpaceStatistics()` counts every live object on the
 * main thread, about 0.9 s at a 1.3 GiB heap, and it calls it at each scrape.
 * The instrumentation has no option for it, and a metric view that drops the
 * series still runs the callback, so the callback is not registered.
 */
export function withoutHeapSpaceMetrics<T extends MetricsInstrumentation>(
   instrumentations: T[],
): T[] {
   for (const instrumentation of instrumentations) {
      if (
         instrumentation.instrumentationName !==
         "@opentelemetry/instrumentation-runtime-node"
      ) {
         continue;
      }
      const setMeterProvider =
         instrumentation.setMeterProvider.bind(instrumentation);
      instrumentation.setMeterProvider = (provider) =>
         setMeterProvider({
            getMeter: (...args) =>
               withoutHeapSpaces(provider.getMeter(...args)),
         });
   }
   return instrumentations;
}

/** `meter`, except that it registers no callback for a heap space metric. */
function withoutHeapSpaces(meter: Meter): Meter {
   const heapSpaces = new Set<Observable>();
   const noted = <I extends Observable>(name: string, instrument: I): I => {
      if (name.startsWith(HEAP_SPACE_METRICS)) heapSpaces.add(instrument);
      return instrument;
   };
   return {
      createGauge: (...args) => meter.createGauge(...args),
      createHistogram: (...args) => meter.createHistogram(...args),
      createCounter: (...args) => meter.createCounter(...args),
      createUpDownCounter: (...args) => meter.createUpDownCounter(...args),
      createObservableGauge: (name, options) =>
         noted(name, meter.createObservableGauge(name, options)),
      createObservableCounter: (name, options) =>
         noted(name, meter.createObservableCounter(name, options)),
      createObservableUpDownCounter: (name, options) =>
         noted(name, meter.createObservableUpDownCounter(name, options)),
      addBatchObservableCallback: (callback, observables) => {
         if (observables.some((o) => heapSpaces.has(o))) return;
         meter.addBatchObservableCallback(callback, observables);
      },
      removeBatchObservableCallback: (callback, observables) =>
         meter.removeBatchObservableCallback(callback, observables),
   };
}
