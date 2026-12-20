// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { autoInstrumentations } from "./instrumentation";
import {
   httpSpanAttributes,
   undiciSpanAttributes,
} from "../otel_url_redaction";

/**
 * The span hooks keep a download's signed URL out of exported spans only if
 * the SDK's instrumentations are built with them. The hooks themselves are
 * tested in otel_url_redaction.spec.ts; this holds the wiring, which a Bun
 * test cannot exercise with a real request (Bun does not patch node:https).
 */
describe("the SDK's instrumentations", () => {
   const configured = () =>
      autoInstrumentations()
         .flat()
         .map((instrumentation) => ({
            name: instrumentation.instrumentationName,
            config: instrumentation.getConfig() as Record<string, unknown>,
         }));

   it("hand undici's spans the redacting hook", () => {
      const undici = configured().find(
         ({ name }) => name === "@opentelemetry/instrumentation-undici",
      );
      expect(undici?.config.startSpanHook).toBe(undiciSpanAttributes);
   });

   it("hand http's outgoing spans the redacting hook", () => {
      const http = configured().find(
         ({ name }) => name === "@opentelemetry/instrumentation-http",
      );
      expect(http?.config.startOutgoingSpanHook).toBe(httpSpanAttributes);
   });

   it("redact a location an incoming request's query names, with the instrumentation's own list kept", async () => {
      const http = configured().find(
         ({ name }) => name === "@opentelemetry/instrumentation-http",
      );
      const redacted = http?.config.redactedQueryParamsServer as string[];
      for (const name of ["contractLocation", "manifestLocation", "location"]) {
         expect(redacted).toContain(name);
      }
      // The package's own list, which naming one replaces.
      const { DEFAULT_QUERY_STRINGS_TO_REDACT } = await import(
         "@opentelemetry/instrumentation-http/build/src/internal-types"
      );
      expect(redacted).toEqual(
         expect.arrayContaining([...DEFAULT_QUERY_STRINGS_TO_REDACT]),
      );
   });
});
