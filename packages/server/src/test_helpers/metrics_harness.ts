// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test helper: spin up an in-memory OpenTelemetry MeterProvider so
 * unit tests can assert that the new guardrails (admission gate,
 * query timeout, query concurrency, heap check) emit the expected
 * counters and gauges.
 *
 * Usage:
 *
 *   const harness = await startMetricsHarness();
 *   // ... exercise production code ...
 *   const sums = await harness.collectCounter("publisher_query_timeout_total");
 *   expect(sums).toBe(1);
 *   await harness.shutdown();
 *
 * The OTel metrics API has no proxy meter: an instrument created before
 * this provider is registered is a no-op forever. Production modules
 * create theirs lazily (`lazyCounter` and friends in `telemetry.ts`), so
 * call `resetInstrumentsForTesting()` after starting a harness to make
 * them rebind to it.
 *
 * The harness drains all of the provider's metrics via
 * `MetricReader.collect()` and reads the cumulative data points
 * directly, bypassing the exporter pipeline so test code doesn't
 * have to thread async callbacks.
 */

import { metrics } from "@opentelemetry/api";
import {
   DataPointType,
   MeterProvider,
   MetricReader,
} from "@opentelemetry/sdk-metrics";

/**
 * The simplest possible MetricReader implementation: a no-op that
 * exists only so the `MeterProvider` has a reader to satisfy its
 * collection invariants. Tests call `collect()` directly via the
 * harness; the reader never pushes anywhere.
 */
class CollectingMetricReader extends MetricReader {
   protected override async onForceFlush(): Promise<void> {
      // no-op; tests pull via `collect()` on demand
   }
   protected override async onShutdown(): Promise<void> {
      // no-op
   }
}

export interface MetricsHarness {
   readonly provider: MeterProvider;
   /**
    * Force a collection cycle and return the cumulative sum of all
    * data points for the named counter. Returns 0 when the counter
    * has not been emitted yet.
    *
    * `attributeFilter` lets a test scope the sum to a single label
    * set (e.g. only the `environment: "test-env"` data point).
    */
   collectCounter(
      name: string,
      attributeFilter?: Record<string, string | number | boolean>,
   ): Promise<number>;
   /**
    * Force a collection cycle and return the most-recently observed
    * value of the named gauge, or `undefined` if no callback has
    * fired for this gauge yet.
    */
   collectGauge(name: string): Promise<number | undefined>;
   /** Force a collection cycle and return each data point of the named gauge with its attributes. */
   collectGaugePoints(
      name: string,
   ): Promise<{ attributes: Record<string, unknown>; value: number }[]>;
   /**
    * Force a collection cycle and return the aggregate `count`/`sum` across all
    * data points for the named histogram (optionally scoped to one label set).
    * `count` is 0 when the histogram has not been emitted yet.
    */
   collectHistogram(
      name: string,
      attributeFilter?: Record<string, string | number | boolean>,
   ): Promise<{ count: number; sum: number; boundaries: number[] }>;
   /** The attribute set of every data point recorded for the named metric. */
   collectAttributes(name: string): Promise<Record<string, unknown>[]>;
   /** The help text (OTel description) of the named metric, once it has recorded a point. */
   collectDescription(name: string): Promise<string | undefined>;
   /**
    * Every counter's sum and every histogram's count recorded so far, by
    * `<name>{<attributes as JSON>}`: a snapshot of the whole registry, for a
    * spec that asserts some work recorded nothing at all.
    */
   collectAll(): Promise<Record<string, number>>;
   shutdown(): Promise<void>;
}

export async function startMetricsHarness(): Promise<MetricsHarness> {
   const reader = new CollectingMetricReader();
   const provider = new MeterProvider({ readers: [reader] });
   // OTel JS's `setGlobalMeterProvider` silently refuses to
   // overwrite an existing global (`registerGlobal` returns false).
   // Tests that run back-to-back would otherwise route their
   // metrics into a dead provider from the previous test. Disable
   // first to clear the slot.
   metrics.disable();
   metrics.setGlobalMeterProvider(provider);

   return {
      provider,
      async collectCounter(
         name: string,
         attributeFilter?: Record<string, string | number | boolean>,
      ): Promise<number> {
         const result = await reader.collect();
         let total = 0;
         for (const rm of result.resourceMetrics.scopeMetrics) {
            for (const metric of rm.metrics) {
               if (metric.descriptor.name !== name) continue;
               for (const dp of metric.dataPoints) {
                  if (attributeFilter) {
                     const allMatch = Object.entries(attributeFilter).every(
                        ([k, v]) => dp.attributes?.[k] === v,
                     );
                     if (!allMatch) continue;
                  }
                  total += dp.value as number;
               }
            }
         }
         return total;
      },
      async collectHistogram(
         name: string,
         attributeFilter?: Record<string, string | number | boolean>,
      ): Promise<{ count: number; sum: number; boundaries: number[] }> {
         const result = await reader.collect();
         let count = 0;
         let sum = 0;
         let boundaries: number[] = [];
         for (const rm of result.resourceMetrics.scopeMetrics) {
            for (const metric of rm.metrics) {
               if (metric.descriptor.name !== name) continue;
               for (const dp of metric.dataPoints) {
                  if (attributeFilter) {
                     const allMatch = Object.entries(attributeFilter).every(
                        ([k, v]) => dp.attributes?.[k] === v,
                     );
                     if (!allMatch) continue;
                  }
                  const point = dp.value as {
                     count: number;
                     sum?: number;
                     buckets?: { boundaries: number[] };
                  };
                  count += point.count;
                  sum += point.sum ?? 0;
                  if (point.buckets) boundaries = point.buckets.boundaries;
               }
            }
         }
         return { count, sum, boundaries };
      },
      async collectAttributes(name: string) {
         const result = await reader.collect();
         return result.resourceMetrics.scopeMetrics.flatMap((scope) =>
            scope.metrics
               .filter((metric) => metric.descriptor.name === name)
               .flatMap((metric) =>
                  metric.dataPoints.map(
                     (dp) => (dp.attributes ?? {}) as Record<string, unknown>,
                  ),
               ),
         );
      },
      async collectDescription(name: string) {
         const result = await reader.collect();
         for (const scope of result.resourceMetrics.scopeMetrics) {
            for (const metric of scope.metrics) {
               if (metric.descriptor.name === name) {
                  return metric.descriptor.description;
               }
            }
         }
         return undefined;
      },
      async collectAll(): Promise<Record<string, number>> {
         const result = await reader.collect();
         const out: Record<string, number> = {};
         for (const scope of result.resourceMetrics.scopeMetrics) {
            for (const metric of scope.metrics) {
               // A gauge is observed, not recorded: left out.
               if (metric.dataPointType === DataPointType.GAUGE) continue;
               for (const dp of metric.dataPoints) {
                  const value =
                     typeof dp.value === "number"
                        ? dp.value
                        : (dp.value as { count?: number }).count;
                  if (typeof value !== "number") continue;
                  const key = `${metric.descriptor.name}${JSON.stringify(dp.attributes ?? {})}`;
                  out[key] = (out[key] ?? 0) + value;
               }
            }
         }
         return out;
      },
      async collectGauge(name: string): Promise<number | undefined> {
         const result = await reader.collect();
         for (const rm of result.resourceMetrics.scopeMetrics) {
            for (const metric of rm.metrics) {
               if (metric.descriptor.name !== name) continue;
               // Observable gauges yield one data point per
               // attribute set per collection. Return the last
               // observed value across all data points so unlabeled
               // gauges (the common case in this code base) just
               // work without attribute plumbing.
               const last = metric.dataPoints[metric.dataPoints.length - 1];
               return last?.value as number | undefined;
            }
         }
         return undefined;
      },
      async collectGaugePoints(name: string) {
         const result = await reader.collect();
         return result.resourceMetrics.scopeMetrics.flatMap((scope) =>
            scope.metrics
               .filter((metric) => metric.descriptor.name === name)
               .flatMap((metric) =>
                  metric.dataPoints.map((dp) => ({
                     attributes: (dp.attributes ?? {}) as Record<
                        string,
                        unknown
                     >,
                     value: dp.value as number,
                  })),
               ),
         );
      },
      async shutdown(): Promise<void> {
         await reader.shutdown();
         // Clear the global so the next harness's
         // `setGlobalMeterProvider` is accepted.
         metrics.disable();
      },
   };
}
