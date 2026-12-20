// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Context } from "@opentelemetry/api";
import type {
   ReadableSpan,
   Span,
   SpanProcessor,
} from "@opentelemetry/sdk-trace-base";
import { redactSecrets } from "./redaction";

/**
 * Where a database client instrumentation puts the statement it ran: the
 * current semantic convention, and the one before it, which an instrumentation
 * still emits under `OTEL_SEMCONV_STABILITY_OPT_IN`.
 */
const STATEMENT_ATTRIBUTES = ["db.query.text", "db.statement"];

/** A query's bound parameter values: `db.query.parameter.<key>`, and pg's `enhancedDatabaseReporting` list. Never exported. */
const PARAMETER_ATTRIBUTE_PREFIX = "db.query.parameter.";
const PARAMETER_ATTRIBUTES = ["db.postgresql.values"];

/** The exception event's attributes that hold a driver's text. */
const EXCEPTION_TEXT_ATTRIBUTES = ["exception.message", "exception.stacktrace"];

/**
 * Whether `tracing.sqlStatementsEnabled` is on, as the server installed it. A
 * `globalThis` slot, because the SDK and its processors are built by the
 * `--preload instrumentation.mjs` bundle before the server bundle has read its
 * flags, and the two bundles hold separate copies of the settings module.
 */
const SQL_STATEMENTS_SLOT = Symbol.for("publisher.otel.sqlStatementsEnabled");
const slot = globalThis as { [SQL_STATEMENTS_SLOT]?: boolean };

/** Called by the server once its settings are installed. Until then, statements are dropped. */
export function setSqlStatementsOnSpans(enabled: boolean): void {
   slot[SQL_STATEMENTS_SLOT] = enabled;
}

function sqlStatementsOnSpans(): boolean {
   return slot[SQL_STATEMENTS_SLOT] === true;
}

function mask(value: unknown): unknown {
   return typeof value === "string" ? redactSecrets(value, "operator") : value;
}

/**
 * `span` as it may leave the process: with no statement text unless
 * `keepStatements`, and then masked; with no parameter values; and with any
 * error text the span recorded (its status message, an exception event's
 * message and stack) masked as a log line's is. The span itself is not
 * changed: the result is a view over it, and is `span` when nothing differs.
 */
export function spanForExport(
   span: ReadableSpan,
   keepStatements: boolean,
): ReadableSpan {
   let attributes: ReadableSpan["attributes"] | undefined;
   for (const [key, value] of Object.entries(span.attributes)) {
      const parameter =
         PARAMETER_ATTRIBUTES.includes(key) ||
         key.startsWith(PARAMETER_ATTRIBUTE_PREFIX);
      const statement = STATEMENT_ATTRIBUTES.includes(key);
      if (!parameter && !statement) continue;
      attributes ??= { ...span.attributes };
      if (parameter || !keepStatements) delete attributes[key];
      else attributes[key] = mask(value) as typeof value;
   }

   const statusMessage =
      span.status.message === undefined
         ? undefined
         : redactSecrets(span.status.message, "operator");
   const status =
      statusMessage !== span.status.message
         ? { ...span.status, message: statusMessage }
         : undefined;

   let eventsChanged = false;
   const events = span.events.map((event) => {
      if (event.name !== "exception" || !event.attributes) return event;
      let eventAttributes: typeof event.attributes | undefined;
      for (const key of EXCEPTION_TEXT_ATTRIBUTES) {
         const value = event.attributes[key];
         const masked = mask(value);
         if (masked === value) continue;
         eventAttributes ??= { ...event.attributes };
         eventAttributes[key] = masked as typeof value;
      }
      if (!eventAttributes) return event;
      eventsChanged = true;
      return { ...event, attributes: eventAttributes };
   });

   if (!attributes && !status && !eventsChanged) return span;
   // A view, not a copy: methods such as spanContext() and every field not
   // named here read through to the span.
   const overrides: PropertyDescriptorMap = {};
   if (attributes) overrides.attributes = { value: attributes };
   if (status) overrides.status = { value: status };
   if (eventsChanged) overrides.events = { value: events };
   return Object.create(span, overrides) as ReadableSpan;
}

/**
 * Hands `inner` each ended span through {@link spanForExport}, so no exporter
 * behind it sees a database statement (unless `tracing.sqlStatementsEnabled`
 * is on) or unmasked error text. Wraps every span processor that exports.
 */
export class RedactingSpanProcessor implements SpanProcessor {
   constructor(
      private readonly inner: SpanProcessor,
      private readonly keepStatements: () => boolean = sqlStatementsOnSpans,
   ) {}

   onStart(span: Span, parentContext: Context): void {
      this.inner.onStart(span, parentContext);
   }

   onEnd(span: ReadableSpan): void {
      this.inner.onEnd(spanForExport(span, this.keepStatements()));
   }

   forceFlush(): Promise<void> {
      return this.inner.forceFlush();
   }

   shutdown(): Promise<void> {
      return this.inner.shutdown();
   }
}
