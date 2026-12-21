// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { externalEnv } from "../settings";
import { monitorEventLoopDelay } from "node:perf_hooks";
import { getNodeAutoInstrumentations } from "@opentelemetry/auto-instrumentations-node";
import { OTLPLogExporter } from "@opentelemetry/exporter-logs-otlp-proto";
import { PrometheusExporter } from "@opentelemetry/exporter-prometheus";
import { OTLPTraceExporter } from "@opentelemetry/exporter-trace-otlp-proto";
import { ExpressLayerType } from "@opentelemetry/instrumentation-express";
import { resourceFromAttributes } from "@opentelemetry/resources";
import { BatchLogRecordProcessor } from "@opentelemetry/sdk-logs";
import { NodeSDK } from "@opentelemetry/sdk-node";
import {
   BatchSpanProcessor,
   type SpanProcessor,
} from "@opentelemetry/sdk-trace-base";
import {
   ATTR_SERVICE_NAME,
   ATTR_SERVICE_VERSION,
} from "@opentelemetry/semantic-conventions";
import type { Request, Response } from "express";
import { logger } from "../logger";
import {
   httpSpanAttributes,
   undiciSpanAttributes,
} from "../otel_url_redaction";
import { LOCATION_FIELDS } from "../redaction";
import { logStoreExporter } from "../service/logs/log_store_exporter";
import { publisherMeter } from "../telemetry";
import { SERVER_VERSION } from "../version";

/**
 * The process's one SDK and its Prometheus exporter. Kept on `globalThis`
 * because the server ships as two bundles that both hold this module
 * (`--preload instrumentation.mjs` with `server.mjs`): without it each would
 * start an SDK, and the second's providers would never be registered.
 */
interface Instrumented {
   sdk: NodeSDK | null;
   prometheusExporter: PrometheusExporter;
}
const SDK_SLOT = Symbol.for("publisher.otel.sdk");
const slot = globalThis as { [SDK_SLOT]?: Instrumented };

export function getPrometheusMetricsHandler() {
   const prometheusExporter = slot[SDK_SLOT]?.prometheusExporter;
   if (!prometheusExporter) {
      throw new Error("Prometheus exporter not initialized");
   }
   return (req: Request, res: Response) => {
      prometheusExporter.getMetricsRequestHandler(req, res);
   };
}

/** Flushes the queued spans and event records (the logs store's included), then stops the SDK. */
export async function shutdownSDK(): Promise<void> {
   const instrumented = slot[SDK_SLOT];
   if (instrumented?.sdk) {
      const sdk = instrumented.sdk;
      instrumented.sdk = null;
      await sdk.shutdown();
   }
}

/** A span processor that keeps nothing: spans get ids for the event records to carry, and go nowhere. */
const DISCARD_SPANS: SpanProcessor = {
   onStart: () => {},
   onEnd: () => {},
   forceFlush: () => Promise.resolve(),
   shutdown: () => Promise.resolve(),
};

/** The query parameters the http instrumentation redacts on an incoming span by default; naming a list replaces it, so it is kept. */
const INSTRUMENTATION_REDACTED_QUERY_PARAMS = [
   "sig",
   "Signature",
   "AWSAccessKeyId",
   "X-Goog-Signature",
   "X-Amz-Signature",
   "X-Amz-Credential",
   "X-Amz-Security-Token",
];

/**
 * SEAM, awaiting a decision: the runtime-node instrumentation, enabled as the
 * auto set enables it. Its `v8js_memory_heap_*` callback calls
 * `v8.getHeapSpaceStatistics()` at every scrape, which under Bun counts every
 * live object on the main thread and stalls every request for the length of
 * the call (about 0.7 s at a 1.3 GiB heap; about 0.1 ms under Node). Turning
 * it off under Bun ends that stall, and also drops every `v8js_*` and
 * `nodejs_*` series it exports, so it is left on here until that is decided.
 */
export const RUNTIME_NODE_INSTRUMENTATION = { enabled: true };

/** The instrumentations the SDK registers: the auto set (which already includes Express; a second instance would patch it twice), with a download's signed URL kept out of its spans. */
export function autoInstrumentations() {
   return [
      getNodeAutoInstrumentations({
         "@opentelemetry/instrumentation-runtime-node":
            RUNTIME_NODE_INSTRUMENTATION,
         "@opentelemetry/instrumentation-express": {
            ignoreLayersType: [ExpressLayerType.MIDDLEWARE],
            ignoreLayers: [/\/health/, /\/metrics/],
         },
         // A download by location can carry a signed URL: its query is not exported.
         "@opentelemetry/instrumentation-undici": {
            startSpanHook: undiciSpanAttributes,
         },
         "@opentelemetry/instrumentation-http": {
            startOutgoingSpanHook: httpSpanAttributes,
            // The instrumentation's own list, and a location a request's query names (a reload's `contractLocation`).
            redactedQueryParamsServer: [
               ...INSTRUMENTATION_REDACTED_QUERY_PARAMS,
               ...LOCATION_FIELDS,
            ],
         },
      }),
   ];
}

function instrument() {
   if (slot[SDK_SLOT]) return;
   const otelCollectorUrl = externalEnv("OTEL_EXPORTER_OTLP_ENDPOINT");

   const prometheusExporter = new PrometheusExporter({
      preventServerStart: true,
   });

   const instrumentations = autoInstrumentations();

   // Both lists are always passed, empty or not: given none, the SDK builds
   // its own OTLP exporters, aimed at localhost:4318. The span list is never
   // empty, because the SDK registers a tracer only when it is not, and
   // without one an event record carries no trace or span id.
   const spanProcessors: SpanProcessor[] = otelCollectorUrl
      ? [
           new BatchSpanProcessor(
              new OTLPTraceExporter({
                 url: `${otelCollectorUrl}/v1/traces`,
              }),
           ),
        ]
      : [DISCARD_SPANS];
   const logRecordProcessors = [
      ...(otelCollectorUrl
         ? [
              new BatchLogRecordProcessor({
                 exporter: new OTLPLogExporter({
                    url: `${otelCollectorUrl}/v1/logs`,
                 }),
              }),
           ]
         : []),
      // Always registered: this preload runs before the server installs its
      // settings (a `--logs-enabled` flag is not read yet), so the server
      // decides later, by giving the exporter a store or telling it none
      // will open (builtin_environment.ts).
      new BatchLogRecordProcessor({
         exporter: logStoreExporter(),
         scheduledDelayMillis: 2000,
         maxQueueSize: 10_000,
         maxExportBatchSize: 1000,
      }),
   ];

   const sdk = new NodeSDK({
      resource: resourceFromAttributes({
         [ATTR_SERVICE_NAME]: "publisher",
         [ATTR_SERVICE_VERSION]: SERVER_VERSION,
      }),
      autoDetectResources: true,
      metricReader: prometheusExporter,
      instrumentations,
      spanProcessors,
      logRecordProcessors,
   });

   sdk.start();
   slot[SDK_SLOT] = { sdk, prometheusExporter };

   if (otelCollectorUrl) {
      logger.info(
         `OpenTelemetry SDK initialized with OTLP collector at ${otelCollectorUrl}`,
      );
   } else {
      logger.info("OpenTelemetry SDK initialized with Prometheus metrics only");
   }
}

instrument();

const meter = publisherMeter();

// A stalled loop stops the liveness probe answering (a lost publisher.db store also fails it), so
// p50/p99/max let an operator correlate liveness restarts with loop pressure.
// Not registered where the runtime lacks `monitorEventLoopDelay` (some Bun
// builds).
const eventLoopHistogram = (() => {
   try {
      const histogram = monitorEventLoopDelay({ resolution: 20 });
      histogram.enable();
      return histogram;
   } catch {
      return null;
   }
})();

const eventLoopLagP50 = meter.createObservableGauge(
   "publisher_event_loop_lag_p50_ms",
   {
      description:
         "Event loop delay p50 since the last scrape, in milliseconds",
      unit: "ms",
   },
);
const eventLoopLagP99 = meter.createObservableGauge(
   "publisher_event_loop_lag_p99_ms",
   {
      description:
         "Event loop delay p99 since the last scrape, in milliseconds",
      unit: "ms",
   },
);
const eventLoopLagMax = meter.createObservableGauge(
   "publisher_event_loop_lag_max_ms",
   {
      description:
         "Event loop delay max since the last scrape, in milliseconds",
      unit: "ms",
   },
);

// One batch, so the histogram reset cannot race the reads.
if (eventLoopHistogram) {
   const histogram = eventLoopHistogram;
   meter.addBatchObservableCallback(
      (observableResult) => {
         observableResult.observe(
            eventLoopLagP50,
            histogram.percentile(50) / 1e6,
         );
         observableResult.observe(
            eventLoopLagP99,
            histogram.percentile(99) / 1e6,
         );
         observableResult.observe(eventLoopLagMax, histogram.max / 1e6);
         histogram.reset();
      },
      [eventLoopLagP50, eventLoopLagP99, eventLoopLagMax],
   );
}
