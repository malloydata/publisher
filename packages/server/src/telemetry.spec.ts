// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, afterEach, describe, expect, it } from "bun:test";
import { metrics, SpanStatusCode } from "@opentelemetry/api";
import {
   BasicTracerProvider,
   InMemorySpanExporter,
   SimpleSpanProcessor,
} from "@opentelemetry/sdk-trace-node";
import {
   lazyCounter,
   lazyHistogram,
   publisherMeter,
   resetInstrumentsForTesting,
   withSpan,
} from "./telemetry";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "./test_helpers/metrics_harness";

describe("withSpan", () => {
   const exporter = new InMemorySpanExporter();
   const provider = new BasicTracerProvider({
      spanProcessors: [new SimpleSpanProcessor(exporter)],
   });

   // The provider's own tracer, not the global one: another spec may have
   // registered a global provider first, and a second registration is ignored.
   const tracer = provider.getTracer("test");
   afterAll(async () => {
      await provider.shutdown();
   });

   it("ends a span with the attributes and returns the value", async () => {
      exporter.reset();
      const value = await withSpan(
         "publisher.test",
         { "malloy.package": "pkg" },
         async (span) => {
            span.setAttribute("extra", 1);
            return 42;
         },
         tracer,
      );
      expect(value).toBe(42);
      const [span] = exporter.getFinishedSpans();
      expect(span.name).toBe("publisher.test");
      expect(span.attributes).toEqual({ "malloy.package": "pkg", extra: 1 });
      expect(span.status.code).toBe(SpanStatusCode.UNSET);
   });

   it("marks a throw as an error, records it, and rethrows", async () => {
      exporter.reset();
      await expect(
         withSpan(
            "publisher.test",
            {},
            async () => {
               throw new Error("boom");
            },
            tracer,
         ),
      ).rejects.toThrow("boom");
      const [span] = exporter.getFinishedSpans();
      expect(span.status).toEqual({
         code: SpanStatusCode.ERROR,
         message: "boom",
      });
      expect(span.events.map((event) => event.name)).toEqual(["exception"]);
   });

   it("masks credentials in the recorded error, as logs do, and rethrows the original", async () => {
      exporter.reset();
      const message =
         "connection to postgres://svc:Hunter2Secret@db.internal:5432/prod failed; password=Hunter2Secret";
      const original = new Error(message);
      let thrown: unknown;
      try {
         await withSpan(
            "publisher.test",
            {},
            async () => {
               throw original;
            },
            tracer,
         );
      } catch (error) {
         thrown = error;
      }
      // The caller still gets the error it threw, untouched.
      expect(thrown).toBe(original);
      expect(original.message).toBe(message);

      const [span] = exporter.getFinishedSpans();
      expect(span.status.code).toBe(SpanStatusCode.ERROR);
      const [event] = span.events;
      expect(event.name).toBe("exception");
      const recorded = [
         span.status.message,
         event.attributes?.["exception.message"],
         event.attributes?.["exception.stacktrace"],
      ];
      for (const text of recorded) {
         expect(typeof text).toBe("string");
         expect(text).not.toContain("Hunter2Secret");
      }
      // Everything but the credential survives.
      expect(span.status.message).toContain("db.internal:5432/prod");
      expect(event.attributes?.["exception.type"]).toBe("Error");
   });

   it("keeps an error's code as the exception type", async () => {
      exporter.reset();
      const error = Object.assign(new Error("password=Hunter2Secret"), {
         code: "28P01",
      });
      await expect(
         withSpan(
            "publisher.test",
            {},
            async () => {
               throw error;
            },
            tracer,
         ),
      ).rejects.toBe(error);
      const attributes = exporter.getFinishedSpans()[0].events[0].attributes;
      expect(attributes?.["exception.type"]).toBe("28P01");
      expect(String(attributes?.["exception.message"])).not.toContain(
         "Hunter2Secret",
      );
   });

   it("masks an Error-like object a driver throws", async () => {
      exporter.reset();
      const thrown = {
         code: "ECONNREFUSED",
         message: "password=Hunter2Secret",
      };
      await expect(
         withSpan(
            "publisher.test",
            {},
            async () => {
               throw thrown;
            },
            tracer,
         ),
      ).rejects.toBe(thrown);
      const [span] = exporter.getFinishedSpans();
      expect(span.status.message).not.toContain("Hunter2Secret");
      expect(span.events[0].attributes?.["exception.type"]).toBe(
         "ECONNREFUSED",
      );
      expect(
         String(span.events[0].attributes?.["exception.message"]),
      ).not.toContain("Hunter2Secret");
   });

   it("records a non-Error throw as its masked text", async () => {
      exporter.reset();
      await expect(
         withSpan(
            "publisher.test",
            {},
            async () => {
               throw "password=Hunter2Secret";
            },
            tracer,
         ),
      ).rejects.toBe("password=Hunter2Secret");
      const [span] = exporter.getFinishedSpans();
      expect(span.status.message).not.toContain("Hunter2Secret");
      expect(
         String(span.events[0].attributes?.["exception.message"]),
      ).not.toContain("Hunter2Secret");
   });
});

describe("lazy instruments", () => {
   let harness: MetricsHarness | undefined;
   afterEach(async () => {
      await harness?.shutdown();
      harness = undefined;
      resetInstrumentsForTesting();
   });

   it("export to a provider registered after they were declared", async () => {
      metrics.disable();
      const eager = publisherMeter().createCounter(
         "telemetry_spec_eager_total",
      );
      const lazy = lazyCounter("telemetry_spec_lazy_total", "lazy");
      const latency = lazyHistogram("telemetry_spec_lazy_ms", "lazy");

      harness = await startMetricsHarness();
      eager.add(1);
      lazy().add(1);
      latency().record(12);

      // The eager one bound to the no-op meter that preceded the provider.
      expect(await harness.collectCounter("telemetry_spec_eager_total")).toBe(
         0,
      );
      expect(await harness.collectCounter("telemetry_spec_lazy_total")).toBe(1);
      expect(
         await harness.collectHistogram("telemetry_spec_lazy_ms"),
      ).toMatchObject({ count: 1, sum: 12 });
   });
});
