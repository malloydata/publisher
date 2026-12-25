// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { AsyncLocalStorage } from "async_hooks";
import {
   metrics,
   SpanStatusCode,
   trace,
   type Attributes,
   type Counter,
   type Span,
   type Tracer,
   type Histogram,
   type Meter,
} from "@opentelemetry/api";
import { redactSecrets } from "./redaction";
import { assertTestSeam } from "./test_seam";

/**
 * Single source of truth for the OpenTelemetry meter name. Every
 * publisher-emitted metric registers under this name so a typo can't
 * silently split a metric onto a second meter and drop it from the
 * Prometheus scrape.
 */
export const METER_NAME = "publisher";

/**
 * The publisher meter from the global MeterProvider registered right now.
 * `@opentelemetry/api` has no proxy for metrics: called before a provider is
 * registered, this returns a no-op meter, and every instrument created from it
 * stays a no-op for good. Create instruments through {@link lazyCounter},
 * {@link lazyHistogram} or {@link lazyInstrument} rather than at import time.
 */
export function publisherMeter(): Meter {
   return metrics.getMeter(METER_NAME);
}

/** Histogram buckets for a request duration; the OTel default stops at 10s. */
export const REQUEST_DURATION_BUCKETS_MS = [
   5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 60000,
];

const instrumentResets: (() => void)[] = [];

/**
 * `create` run on first use and memoized, so an instrument declared at import
 * time binds to whichever provider is registered when it is first recorded to,
 * not to the no-op meter that preceded the SDK. Tests swap providers and call
 * {@link resetInstrumentsForTesting}.
 */
export function lazyInstrument<T>(create: () => T): () => T {
   let instrument: T | null = null;
   instrumentResets.push(() => (instrument = null));
   return () => (instrument ??= create());
}

/**
 * Set inside work whose metrics would describe something that does not
 * exist: simulated materialization's build and bind, over tables never
 * created ({@link withoutMetrics}).
 */
const metricsSuppressed = new AsyncLocalStorage<true>();

/**
 * Run `fn` with every counter and histogram from this module recording
 * nothing, through everything it awaits. For simulated materialization
 * (`simulateBuild`, `Environment.bindSimulation`), whose builds, refusals,
 * binds and served-copy outcomes are of tables that do not exist. (A model
 * compile is counted all the same, `recordModelCompile`.) Anything
 * long-lived made inside it that delivers later work in its constructor's
 * context (a Worker, on Node) is made through {@link withMetrics}.
 */
export function withoutMetrics<T>(fn: () => Promise<T>): Promise<T> {
   return metricsSuppressed.run(true, fn);
}

/**
 * Run `fn` outside any {@link withoutMetrics} scope, and return what it
 * returns. For a long-lived thing that may first be made inside one: a
 * Worker, whose every later message Node delivers in the async context it
 * was constructed in (Bun delivers none), so one constructed in a suppressed
 * scope would leave every later job it serves unmetered.
 *
 * For synchronous construction only: an async body would run, with
 * everything it awaits, unsuppressed, so a `fn` that may return a promise
 * (a union with one included) is a type error.
 */
export function withMetrics<T>(
   // Non-distributive, and over any member: a union holding a promise
   // (`number | Promise<number>`) is refused too.
   fn: () => T &
      ([Extract<T, PromiseLike<unknown>>] extends [never] ? unknown : never),
): T {
   return metricsSuppressed.exit(fn);
}

/** Whether the current async context records no metrics. */
export function metricsAreSuppressed(): boolean {
   return metricsSuppressed.getStore() === true;
}

/** A counter that records nothing under {@link withoutMetrics}. */
export function suppressibleCounter(inner: Counter): Counter {
   return {
      add: (value, attributes, context) => {
         if (!metricsAreSuppressed()) inner.add(value, attributes, context);
      },
   };
}

function suppressibleHistogram(inner: Histogram): Histogram {
   return {
      record: (value, attributes, context) => {
         if (!metricsAreSuppressed()) inner.record(value, attributes, context);
      },
   };
}

export function lazyCounter(
   name: string,
   description: string,
   unit?: string,
): () => Counter {
   return lazyInstrument(() =>
      suppressibleCounter(
         publisherMeter().createCounter(name, {
            description,
            ...(unit ? { unit } : {}),
         }),
      ),
   );
}

export function lazyHistogram(
   name: string,
   description: string,
   { unit = "ms", buckets }: { unit?: string; buckets?: number[] } = {},
): () => Histogram {
   return lazyInstrument(() =>
      suppressibleHistogram(
         publisherMeter().createHistogram(name, {
            description,
            // "" means a dimensionless histogram (a count), created with no unit.
            ...(unit ? { unit } : {}),
            ...(buckets
               ? { advice: { explicitBucketBoundaries: buckets } }
               : {}),
         }),
      ),
   );
}

/** Drop every lazily created instrument so the next use binds to the current provider. */
export function resetInstrumentsForTesting(): void {
   assertTestSeam("resetInstrumentsForTesting");
   for (const reset of instrumentResets) reset();
}

const tracer = () => trace.getTracer(METER_NAME);

/**
 * Run `fn` inside a span that is active for everything it awaits, so spans the
 * SDK's auto-instrumentation makes (HTTP, database drivers) nest under it. A
 * throw marks the span as an error and is rethrown unchanged; the message and
 * stack the span records are masked as a log line's are. Before a tracer
 * provider is registered the tracer is a no-op.
 */
export async function withSpan<T>(
   name: string,
   attributes: Attributes,
   fn: (span: Span) => Promise<T>,
   spanTracer: Tracer = tracer(),
): Promise<T> {
   return spanTracer.startActiveSpan(name, { attributes }, async (span) => {
      try {
         return await fn(span);
      } catch (error) {
         // The span records the error masked, as the logger does; the caller
         // gets the original. An Error-like object keeps its code, which the
         // SDK records as exception.type.
         const thrown =
            typeof error === "object" && error !== null
               ? (error as {
                    name?: unknown;
                    message?: unknown;
                    stack?: unknown;
                    code?: unknown;
                 })
               : undefined;
         const message = redactSecrets(
            typeof thrown?.message === "string"
               ? thrown.message
               : String(error),
            "operator",
         );
         span.recordException(
            thrown
               ? {
                    name:
                       typeof thrown.name === "string"
                          ? thrown.name
                          : undefined,
                    message,
                    stack:
                       typeof thrown.stack === "string"
                          ? redactSecrets(thrown.stack, "operator")
                          : undefined,
                    code:
                       typeof thrown.code === "string" ||
                       typeof thrown.code === "number"
                          ? thrown.code
                          : undefined,
                 }
               : message,
         );
         span.setStatus({ code: SpanStatusCode.ERROR, message });
         throw error;
      } finally {
         span.end();
      }
   });
}
