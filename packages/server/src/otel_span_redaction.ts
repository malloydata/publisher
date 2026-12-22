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

/**
 * A query's bound parameter values: `db.query.parameter.<key>`, oracledb's
 * `db.operation.parameter.<key>`, and the lists pg and mysql record under
 * `enhancedDatabaseReporting`. Never exported.
 */
const PARAMETER_ATTRIBUTE_PREFIXES = [
   "db.query.parameter.",
   "db.operation.parameter.",
];
const PARAMETER_ATTRIBUTES = ["db.postgresql.values", "db.mysql.values"];

/** The attributes that mark a span as a database client's. */
const DB_SYSTEM_ATTRIBUTES = ["db.system.name", "db.system"];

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
 * What a database span's error reads as while statements are dropped: a
 * driver's message can quote the statement and its values (`invalid input
 * syntax for type integer: "abc"`, `Key (email)=(…) already exists`), so only
 * its code is kept.
 */
function databaseErrorText(span: ReadableSpan): string {
   // pg, on its promise path, sets neither attribute: it records the
   // exception as its own sanitized text, `PostgreSQL error of type '<name>'
   // occurred (code: <SQLSTATE>)`, which is where its code is. An exception
   // recorded from an Error with a `code` carries it as the type. The first
   // source present decides; a value not of its source's shape is dropped.
   const exception = span.events.find(
      (event) => event.name === "exception",
   )?.attributes;
   const sources: [unknown, RegExp][] = [
      [span.attributes["db.response.status_code"], STATUS_CODE_SHAPE],
      [span.attributes["error.type"], ERROR_TYPE_SHAPE],
      [exception?.["exception.type"], ERROR_TYPE_SHAPE],
      [sanitizedPgCode(exception?.["exception.message"]), SQLSTATE_SHAPE],
   ];
   const [value, shape] = sources.find(([v]) => v !== undefined) ?? [];
   const code =
      shape !== undefined && ofShape(value, shape) ? String(value) : undefined;
   return code === undefined
      ? "database error"
      : `database error (code: ${code})`;
}

/** A Postgres SQLSTATE. */
const SQLSTATE_SHAPE = /^[0-9A-Z]{5}$/;
/** `db.response.status_code`: a numeric status or a short upper-case code (`245`, `08P01`, `ORA-17002`). */
const STATUS_CODE_SHAPE = /^(?:[0-9]{1,6}|[0-9A-Z][0-9A-Z_-]{0,15})$/;
/** `error.type`, `exception.type`: a numeric status or a short identifier (`ER_DUP_ENTRY`, `ECONNRESET`). */
const ERROR_TYPE_SHAPE = /^(?:[0-9]{1,6}|[A-Za-z_][A-Za-z0-9_]{0,31})$/;

/** The code attributes a database span may carry, each with its shape. */
const CODE_ATTRIBUTE_SHAPES: Record<string, RegExp> = {
   "db.response.status_code": STATUS_CODE_SHAPE,
   "error.type": ERROR_TYPE_SHAPE,
};

function ofShape(value: unknown, shape: RegExp): boolean {
   return (
      (typeof value === "string" || typeof value === "number") &&
      shape.test(String(value))
   );
}

/** The code in instrumentation-pg's sanitized exception message, and nothing else of it. */
function sanitizedPgCode(message: unknown): string | undefined {
   if (typeof message !== "string") return undefined;
   // A message of pg's form whose code is not a SQLSTATE still decides,
   // and fails the shape check.
   const match =
      /^PostgreSQL error of type '[^'\n]{0,64}' occurred \(code: ([^)\n]{0,64})\)$/.exec(
         message,
      );
   return match ? match[1] : undefined;
}

/** The SQL operation a database span is named for, cut at the first whitespace (some instrumentations cut only at a space). */
function databaseSpanName(name: string): string {
   const cut = name.search(/\s/);
   if (cut === -1) return name;
   // pg names a span `pg.query:<OPERATION> <database>`: keep the database.
   // This relies on no instrumentation naming a span from statement text as
   // `<op> <one token>`; mysql/mysql2 cut at the first space, tedious uses
   // the operation and its target. Revisit if one does.
   const rest = name.slice(cut);
   return /^ \S+$/.test(rest) ? name : name.slice(0, cut);
}

/**
 * `span` as it may leave the process: with no statement text unless
 * `keepStatements`, and then masked; with no parameter values; and with any
 * error text the span recorded (its status message, an exception event's
 * message and stack) masked as a log line's is. A database span without
 * statements also has its error text reduced to the error's code, and its
 * name cut to the operation. The span itself is not
 * changed: the result is a view over it, and is `span` when nothing differs.
 */
export function spanForExport(
   span: ReadableSpan,
   keepStatements: boolean,
): ReadableSpan {
   // A database span, with statements dropped, also loses the error text its
   // driver wrote, and any statement text in its name.
   const dropText =
      !keepStatements &&
      DB_SYSTEM_ATTRIBUTES.some((key) => span.attributes[key] !== undefined);
   const errorText = dropText ? databaseErrorText(span) : undefined;
   const name = dropText ? databaseSpanName(span.name) : span.name;

   let attributes: ReadableSpan["attributes"] | undefined;
   for (const [key, value] of Object.entries(span.attributes)) {
      const parameter =
         PARAMETER_ATTRIBUTES.includes(key) ||
         PARAMETER_ATTRIBUTE_PREFIXES.some((prefix) => key.startsWith(prefix));
      const statement = STATEMENT_ATTRIBUTES.includes(key);
      // While statements are dropped, a code attribute is kept only in its shape.
      const badCode =
         dropText && key in CODE_ATTRIBUTE_SHAPES
            ? !ofShape(value, CODE_ATTRIBUTE_SHAPES[key])
            : false;
      if (!parameter && !statement && !badCode) continue;
      attributes ??= { ...span.attributes };
      if (parameter || badCode || !keepStatements) delete attributes[key];
      else attributes[key] = mask(value) as typeof value;
   }

   const statusMessage =
      span.status.message === undefined
         ? undefined
         : (errorText ?? redactSecrets(span.status.message, "operator"));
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
         if (value === undefined) continue;
         if (errorText !== undefined) {
            eventAttributes ??= { ...event.attributes };
            if (key === "exception.message") eventAttributes[key] = errorText;
            else delete eventAttributes[key];
            continue;
         }
         const masked = mask(value);
         if (masked === value) continue;
         eventAttributes ??= { ...event.attributes };
         eventAttributes[key] = masked as typeof value;
      }
      const type = event.attributes["exception.type"];
      if (
         errorText !== undefined &&
         type !== undefined &&
         !ofShape(type, ERROR_TYPE_SHAPE)
      ) {
         eventAttributes ??= { ...event.attributes };
         delete eventAttributes["exception.type"];
      }
      if (!eventAttributes) return event;
      eventsChanged = true;
      return { ...event, attributes: eventAttributes };
   });

   const renamed = name !== span.name;
   if (!attributes && !status && !eventsChanged && !renamed) return span;
   // A view, not a copy: methods such as spanContext() and every field not
   // named here read through to the span.
   const overrides: PropertyDescriptorMap = {};
   if (attributes) overrides.attributes = { value: attributes };
   if (status) overrides.status = { value: status };
   if (eventsChanged) overrides.events = { value: events };
   if (renamed) overrides.name = { value: name };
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
