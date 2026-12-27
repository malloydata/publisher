// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterAll,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import * as net from "node:net";
import { SpanStatusCode } from "@opentelemetry/api";
import {
   BasicTracerProvider,
   InMemorySpanExporter,
   type ReadableSpan,
   SimpleSpanProcessor,
} from "@opentelemetry/sdk-trace-base";
import { Client } from "pg";
import { autoInstrumentations } from "./boot/instrumentation";
import {
   RedactingSpanProcessor,
   setSqlStatementsOnSpans,
   spanForExport,
} from "./otel_span_redaction";

/**
 * A Postgres server that speaks just enough of the wire protocol for one
 * client: trust authentication, and a simple query that completes, or fails
 * with an error whose message echoes a credential (as a driver error can).
 */
const DRIVER_ERROR = "could not connect: password=hunter2-in-a-driver-error";

function message(type: string, body: Buffer): Buffer {
   const header = Buffer.alloc(5);
   header.write(type, 0);
   header.writeInt32BE(body.length + 4, 1);
   return Buffer.concat([header, body]);
}
const cstr = (s: string) => Buffer.from(`${s}\0`);
const authOk = message("R", Buffer.from([0, 0, 0, 0]));
const ready = message("Z", Buffer.from("I"));

function fakePostgres(): Promise<net.Server> {
   const server = net.createServer((socket) => {
      let started = false;
      let pending = Buffer.alloc(0);
      socket.on("data", (chunk) => {
         pending = Buffer.concat([pending, chunk]);
         for (;;) {
            if (!started) {
               if (pending.length < 4) return;
               const length = pending.readInt32BE(0);
               if (pending.length < length) return;
               pending = pending.subarray(length);
               started = true;
               socket.write(Buffer.concat([authOk, ready]));
               continue;
            }
            if (pending.length < 5) return;
            const type = String.fromCharCode(pending[0]);
            const length = pending.readInt32BE(1);
            if (pending.length < length + 1) return;
            const body = pending.subarray(5, length + 1).toString();
            pending = pending.subarray(length + 1);
            if (type === "X") return void socket.end();
            if (type !== "Q") continue;
            socket.write(
               body.includes("fail")
                  ? Buffer.concat([
                       message(
                          "E",
                          Buffer.concat([
                             cstr("SERROR"),
                             cstr("C28P01"),
                             cstr(`M${DRIVER_ERROR}`),
                             Buffer.from([0]),
                          ]),
                       ),
                       ready,
                    ])
                  : Buffer.concat([message("C", cstr("SELECT 1")), ready]),
            );
         }
      });
   });
   return new Promise((resolve) =>
      server.listen(0, "127.0.0.1", () => resolve(server)),
   );
}

const LITERAL = "a-literal-the-query-names";
const STATEMENT = `SELECT '${LITERAL}' AS v`;
const FAILING = `SELECT 'fail' AS v, '${LITERAL}' AS w`;
/** No space before its literal: pg names a span up to the first space only. */
const NEWLINES = `SELECT\n'${LITERAL}'\nAS v`;

/** Every string a span would export: attributes, status, event attributes. */
function exportedText(span: ReadableSpan): string {
   return JSON.stringify({
      name: span.name,
      attributes: span.attributes,
      status: span.status,
      events: span.events.map((e) => ({ name: e.name, attrs: e.attributes })),
   });
}

describe("database client spans, through the SDK's pg instrumentation", () => {
   const exporter = new InMemorySpanExporter();
   const provider = new BasicTracerProvider({
      spanProcessors: [
         new RedactingSpanProcessor(new SimpleSpanProcessor(exporter)),
      ],
   });
   const pg = autoInstrumentations()
      .flat()
      .find(
         (instrumentation) =>
            instrumentation.instrumentationName ===
            "@opentelemetry/instrumentation-pg",
      ) as unknown as {
      setTracerProvider(p: BasicTracerProvider): void;
      _patchPgClient(c: typeof Client): void;
      _unpatchPgClient(c: typeof Client): void;
   };
   let server: net.Server;

   beforeAll(async () => {
      server = await fakePostgres();
      pg.setTracerProvider(provider);
      pg._patchPgClient(Client);
   });
   afterAll(async () => {
      pg._unpatchPgClient(Client);
      setSqlStatementsOnSpans(false);
      await provider.shutdown();
      await new Promise((resolve) => server.close(resolve));
   });
   beforeEach(() => exporter.reset());

   async function runQueries(): Promise<ReadableSpan[]> {
      const { port } = server.address() as net.AddressInfo;
      const client = new Client({
         host: "127.0.0.1",
         port,
         user: "u",
         database: "d",
      });
      await client.connect();
      await client.query(STATEMENT);
      await expect(client.query(FAILING)).rejects.toThrow(DRIVER_ERROR);
      await client.query(NEWLINES);
      await client.end();
      return exporter
         .getFinishedSpans()
         .filter((span) => span.name.startsWith("pg.query"));
   }

   it("carry no statement text, literal or driver credential by default", async () => {
      setSqlStatementsOnSpans(false);
      const spans = await runQueries();
      expect(spans).toHaveLength(3);
      for (const span of spans) {
         const text = exportedText(span);
         expect(text).not.toContain(LITERAL);
         expect(text).not.toContain("SELECT '");
         expect(text).not.toContain("hunter2");
         expect(span.attributes["db.query.text"]).toBeUndefined();
         expect(span.attributes["db.statement"]).toBeUndefined();
      }
      // The failure is still reported, without the driver's text, which can
      // quote the statement's values.
      const failed = spans.find(
         (span) => span.status.code === SpanStatusCode.ERROR,
      );
      expect(failed?.status.message).toBe("database error (code: 28P01)");
      expect(spans.map((span) => span.name)).toEqual([
         "pg.query:SELECT d",
         "pg.query:SELECT d",
         "pg.query:SELECT",
      ]);
   });

   it("keep the statement when tracing.sqlStatementsEnabled is on, the driver error still masked", async () => {
      setSqlStatementsOnSpans(true);
      const spans = await runQueries();
      const statements = spans.map((span) => span.attributes["db.query.text"]);
      expect(statements).toEqual([STATEMENT, FAILING, NEWLINES]);
      for (const span of spans) {
         expect(exportedText(span)).not.toContain("hunter2");
      }
      // The driver's message is kept, masked.
      const failed = spans.find(
         (span) => span.status.code === SpanStatusCode.ERROR,
      );
      expect(failed?.status.message).toContain("could not connect");
   });
});

describe("spanForExport", () => {
   const exporter = new InMemorySpanExporter();
   const provider = new BasicTracerProvider({
      spanProcessors: [new SimpleSpanProcessor(exporter)],
   });
   const tracer = provider.getTracer("test");

   function ended(build: (span: ReturnType<typeof tracer.startSpan>) => void) {
      exporter.reset();
      const span = tracer.startSpan("db");
      build(span);
      span.end();
      return exporter.getFinishedSpans()[0];
   }

   it("drops the older db.statement, and every parameter value, whatever the setting", () => {
      const span = ended((s) =>
         s.setAttributes({
            "db.statement": "select 1",
            "db.postgresql.values": ["secret-value"],
            "db.mysql.values": ["secret-value"],
            "db.query.parameter.0": "secret-value",
            "db.operation.parameter.0": "secret-value",
            "db.system.name": "postgresql",
         }),
      );
      const off = spanForExport(span, false);
      expect(off.attributes).toEqual({ "db.system.name": "postgresql" });
      const on = spanForExport(span, true);
      expect(on.attributes).toEqual({
         "db.statement": "select 1",
         "db.system.name": "postgresql",
      });
      // A view: the span's context reads through, and the span is unchanged.
      expect(on.spanContext()).toEqual(span.spanContext());
      expect(span.attributes["db.statement"]).toBe("select 1");
   });

   it("masks a kept statement's credentials", () => {
      const span = ended((s) =>
         s.setAttribute(
            "db.query.text",
            "CREATE USER x WITH PASSWORD 'pw'; -- postgres://u:hunter2@h/db",
         ),
      );
      expect(
         String(spanForExport(span, true).attributes["db.query.text"]),
      ).not.toContain("hunter2");
   });

   it("reduces a database span's error to its code while statements are dropped", () => {
      const span = ended((s) => {
         s.setAttributes({
            "db.system.name": "microsoft.sql_server",
            "db.response.status_code": "245",
         });
         s.recordException({ name: "Error", message: "bad value 'abc'" });
         s.setStatus({
            code: SpanStatusCode.ERROR,
            message: "bad value 'abc'",
         });
      });
      const off = spanForExport(span, false);
      expect(off.status.message).toBe("database error (code: 245)");
      expect(exportedText(off)).not.toContain("abc");
      expect(spanForExport(span, true).status.message).toBe("bad value 'abc'");
   });

   it("takes a database error's code from the exception when no attribute has it", () => {
      const span = ended((s) => {
         s.setAttribute("db.system", "mysql");
         s.recordException({
            code: "ER_DUP_ENTRY",
            message: "Duplicate 'abc'",
         });
         s.setStatus({
            code: SpanStatusCode.ERROR,
            message: "Duplicate 'abc'",
         });
      });
      const off = spanForExport(span, false);
      expect(off.status.message).toBe("database error (code: ER_DUP_ENTRY)");
      expect(exportedText(off)).not.toContain("abc");
   });

   describe("a database error code not of its source's shape reads as plain database error", () => {
      const values: Record<string, string> = {
         credentials: "postgres://u:hunter2@h/db",
         "SQL text": "SELECT 'abc' FROM t",
         newlines: "08P01\nSELECT 'abc'",
         "5000 characters": "A".repeat(5000),
         "a look-alike code": "x (code: 08P01)",
      };
      const sources: Record<
         string,
         (s: ReturnType<typeof tracer.startSpan>, value: string) => void
      > = {
         "db.response.status_code": (s, value) =>
            s.setAttribute("db.response.status_code", value),
         "error.type": (s, value) => s.setAttribute("error.type", value),
         "exception.type": (s, value) =>
            s.recordException({ code: value, message: "m" }),
         "pg's sanitized message": (s, value) =>
            s.recordException(
               `PostgreSQL error of type 'error' occurred (code: ${value})`,
            ),
      };
      for (const [source, set] of Object.entries(sources)) {
         for (const [kind, value] of Object.entries(values)) {
            it(`${source}: ${kind}`, () => {
               const span = ended((s) => {
                  s.setAttribute("db.system.name", "postgresql");
                  set(s, value);
                  s.setStatus({ code: SpanStatusCode.ERROR, message: value });
               });
               const off = spanForExport(span, false);
               expect(off.status.message).toBe("database error");
               const text = exportedText(off);
               expect(text).not.toContain("hunter2");
               expect(text).not.toContain("abc");
               expect(text).not.toContain("AAAAAAAAAA");
               expect(text).not.toContain("(code:");
            });
         }
      }
   });

   it("keeps a pg SQLSTATE from its sanitized message", () => {
      const span = ended((s) => {
         s.setAttribute("db.system.name", "postgresql");
         s.recordException(
            "PostgreSQL error of type 'error' occurred (code: 23505)",
         );
         s.setStatus({ code: SpanStatusCode.ERROR, message: "dup 'abc'" });
      });
      expect(spanForExport(span, false).status.message).toBe(
         "database error (code: 23505)",
      );
   });

   it("masks a recorded exception's message and stack", () => {
      const span = ended((s) => {
         s.recordException({
            name: "Error",
            message: DRIVER_ERROR,
            stack: `Error: ${DRIVER_ERROR}\n    at somewhere`,
         });
         s.setStatus({ code: SpanStatusCode.ERROR, message: DRIVER_ERROR });
      });
      const text = exportedText(spanForExport(span, false));
      expect(text).not.toContain("hunter2");
      expect(text).toContain("could not connect");
   });

   it("returns the span itself when nothing changes", () => {
      const span = ended((s) => s.setAttribute("http.route", "/x"));
      expect(spanForExport(span, false)).toBe(span);
   });
});
