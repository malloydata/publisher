// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import { parse } from "yaml";
import {
   CHILD_CODE,
   CHILD_MESSAGES,
   CHILD_PROTOCOL,
   CODE_VERSION,
   HOST_MESSAGES,
   secretVariables,
   ChildProtocolViolation,
   FramingViolation,
   MAX_DETAIL_CHARS,
   PlanViolation,
   EVENT_TYPES,
   mapChildCode,
   parseRunEvent,
   type RunEvent,
   type RunInputStream,
} from "./child_protocol";

const STREAMS: RunInputStream[] = [
   {
      name: "orders",
      type: [
         { name: "id", type: "number" },
         { name: "updated_at", type: "timestamp" },
      ],
      cursorType: null,
      boundary: null,
   },
];

const line = (event: Record<string, unknown>) => JSON.stringify(event);
const parseOne = (event: Record<string, unknown>) =>
   parseRunEvent(line(event), STREAMS);
const CODE_VERSION_OF_THE_RUN = "ab".repeat(32);
const planned = (
   extra: Record<string, unknown> = {},
): Record<string, unknown> => ({
   type: "planned",
   stream: "orders",
   codeVersion: CODE_VERSION_OF_THE_RUN,
   mode: "merge",
   cursor: "updated_at",
   key: ["id"],
   ranges: [{ range: 0, from: "2024-01-01T00:00:00Z", to: 1_704_153_600 }],
   ...extra,
});

describe("parseRunEvent", () => {
   it("reads each event and drops fields it does not know", () => {
      expect(parseOne({ type: "started", version: 3, build: "x" })).toEqual({
         type: "started",
         version: 3,
      });
      expect(parseOne(planned({ surprise: true }))).toEqual(
         planned() as RunEvent,
      );
      expect(
         parseOne({
            type: "range_complete",
            stream: "orders",
            range: 0,
            from: 0,
            to: 10,
            objects: [{ path: "/s/a.parquet", rows: 3, bytes: 9, etag: "q" }],
         }),
      ).toEqual({
         type: "range_complete",
         stream: "orders",
         range: 0,
         from: 0,
         to: 10,
         objects: [{ path: "/s/a.parquet", rows: 3, bytes: 9 }],
      });
      expect(
         parseOne({ type: "finished", outcome: "done", surprise: 1 }),
      ).toEqual({ type: "finished", outcome: "done" });
      expect(parseOne({ type: "finished", outcome: "cancelled" })).toEqual({
         type: "finished",
         outcome: "cancelled",
      });
      // The shared lifecycle's own types are known, and the dlt child sends no fields of them the host reads.
      expect(parseOne({ type: "progress", done: 1 })).toEqual({
         type: "progress",
      });
      expect(parseOne({ type: "node", name: "x" })).toEqual({ type: "node" });
   });

   it("refuses an event whose bound or path holds a secret value anywhere in it, and never rewrites one", () => {
      const secrets = ["7041536"];
      const withBound = (from: number) =>
         line(planned({ ranges: [{ range: 0, from, to: 5 }] }));
      // The grammar accepts this bound, so only the secret check can refuse it.
      expect(parseRunEvent(withBound(7_041_536), STREAMS)).toBeTruthy();
      expect(() =>
         parseRunEvent(withBound(7_041_536), STREAMS, secrets),
      ).toThrow(PlanViolation);
      expect(() =>
         parseRunEvent(
            line({
               type: "range_complete",
               stream: "orders",
               range: 0,
               from: 0,
               to: 1,
               objects: [
                  { path: "/s/hunter2-token.parquet", rows: 1, bytes: 1 },
               ],
            }),
            STREAMS,
            ["hunter2-token"],
         ),
      ).toThrow(ChildProtocolViolation);
   });

   it("refuses a secret of any length, even a short one, held anywhere in a bound or a path", () => {
      for (const secrets of [["pw12"], ["x"]]) {
         expect(() =>
            parseRunEvent(
               line({
                  type: "range_complete",
                  stream: "orders",
                  range: 0,
                  from: 0,
                  to: 1,
                  objects: [
                     { path: `/s/a_${secrets[0]}.parquet`, rows: 1, bytes: 1 },
                  ],
               }),
               STREAMS,
               secrets,
            ),
         ).toThrow(ChildProtocolViolation);
      }
   });

   it("validates a bound by its cursor's type, so it can hold no text", () => {
      const typed = (cursorType: RunInputStream["cursorType"]) => [
         { ...STREAMS[0], cursorType },
      ];
      const plan = (
         from: unknown,
         to: unknown,
         cursorType: RunInputStream["cursorType"],
      ) =>
         parseRunEvent(
            line(planned({ ranges: [{ range: 0, from, to }] })),
            typed(cursorType),
         );
      const instant = "2024-01-01T00:00:00Z";
      expect(
         plan(instant, "2024-01-02T00:00:00.5+01:00", "timestamp"),
      ).toBeTruthy();
      expect(plan(instant, instant, "timestamptz")).toBeTruthy();
      expect(plan(instant, "2024-01-02", "date")).toBeTruthy();
      expect(plan(instant, instant, "date")).toBeTruthy();
      expect(plan(1, 2, "number")).toBeTruthy();
      expect(plan(1, instant, null as never)).toBeTruthy();
      for (const [from, to, type] of [
         [instant, "hello world", "timestamp"],
         [instant, "2024-01-02", "timestamp"],
         [instant, 5, "timestamp"],
         [instant, "2024-13-45T00:00:00Z", "timestamp"],
         ["2024-1-2", instant, "date"],
         ["1", 2, "number"],
         [1.5, 2, "number"],
         [1, "free text", "number"],
         ["free text", 1, null],
         [{}, 1, null],
      ] as const) {
         expect(() => plan(from, to, type as never)).toThrow(PlanViolation);
         expect(() =>
            parseRunEvent(
               line({
                  type: "range_complete",
                  stream: "orders",
                  range: 0,
                  from,
                  to,
                  objects: [],
               }),
               typed(type as never),
            ),
         ).toThrow(ChildProtocolViolation);
      }
   });

   it("passes an ordinary bound and path through byte for byte, a secret or not", () => {
      const secrets = ["hunter2-token"];
      const event = parseRunEvent(
         line(
            planned({
               ranges: [
                  {
                     range: 0,
                     from: "2024-01-01T00:00:00Z",
                     to: 1_704_153_600,
                  },
               ],
            }),
         ),
         STREAMS,
         secrets,
      );
      expect(event).toEqual(
         planned({
            ranges: [
               { range: 0, from: "2024-01-01T00:00:00Z", to: 1_704_153_600 },
            ],
         }) as RunEvent,
      );
   });

   it("masks every secret out of a detail, longest first and across overlaps, so no part of a longer secret is left", () => {
      const details: string[] = [];
      const send = (detail: string, secrets: string[]) =>
         parseRunEvent(
            line({
               type: "stream_failed",
               stream: "orders",
               range: null,
               code: "source-error",
               detail,
            }),
            STREAMS,
            secrets,
            (d) => details.push(d),
         );
      send("a xxabcyy b", ["abc", "xxabcyy"]);
      send("a xxabcyy b", ["xxabcyy", "abc"]);
      send("abcdef", ["abcd", "cdef"]);
      send("boom: hunter2-token", ["hunter2-token"]);
      expect(details).toEqual(["a *** b", "a *** b", "***", "boom: ***"]);
   });

   it("refuses an event that carries a message, whatever its type, and keeps detail out of the event", () => {
      for (const event of [
         { type: "started", version: 3, message: "hi" },
         { type: "progress", message: "50%" },
         { type: "node", message: "model.x" },
         { type: "finished", outcome: "done", message: "ok" },
         {
            type: "finished",
            outcome: "failed",
            code: "source-error",
            message: "alice@example.com",
         },
         {
            type: "stream_failed",
            stream: "orders",
            range: null,
            code: "source-error",
            message: "row 1",
         },
         {
            type: "range_complete",
            stream: "orders",
            range: 0,
            from: 0,
            to: 1,
            objects: [],
            message: "x",
         },
      ]) {
         expect(() => parseOne(event)).toThrow(ChildProtocolViolation);
      }
      expect(() => parseOne(planned({ message: "x" }))).toThrow(PlanViolation);
      expect(() => parseOne(planned({ detail: 7 }))).toThrow(PlanViolation);
      expect(() =>
         parseOne(planned({ detail: "x".repeat(MAX_DETAIL_CHARS + 1) })),
      ).toThrow(PlanViolation);
      const details: string[] = [];
      const failed = parseRunEvent(
         line({
            type: "stream_failed",
            stream: "orders",
            range: null,
            code: "source-error",
            detail: "boom: hunter2-token",
         }),
         STREAMS,
         ["hunter2-token"],
         (detail) => details.push(detail),
      );
      expect(failed).not.toHaveProperty("detail");
      expect(details).toEqual(["boom: ***"]);
      expect(() =>
         parseOne({
            type: "finished",
            outcome: "failed",
            code: "source-error",
            detail: "x".repeat(MAX_DETAIL_CHARS + 1),
         }),
      ).toThrow(ChildProtocolViolation);
   });

   it("fails every unknown type as a framing violation, whatever else the line carries", () => {
      for (const extra of [
         {},
         { message: "free text" },
         { detail: "x" },
         { stream: "orders" },
      ]) {
         expect(() => parseOne({ type: "bogus", ...extra })).toThrow(
            FramingViolation,
         );
      }
   });

   it("refuses a number that is a secret, or holds one, but not a declared name a secret is a substring of", () => {
      const secrets = ["1234567890"];
      expect(() =>
         parseRunEvent(
            line({
               type: "range_complete",
               stream: "orders",
               range: 0,
               from: 0,
               to: 1234567890,
               objects: [],
            }),
            STREAMS,
            secrets,
         ),
      ).toThrow(ChildProtocolViolation);
      // `stream`, `cursor` and `key` are names the host already matched against its input.
      expect(
         parseRunEvent(line(planned()), STREAMS, ["orders", "updated_at"]),
      ).toMatchObject({ stream: "orders", cursor: "updated_at" });
   });

   it("fails a line that is not one JSON object with a known type as a framing violation, and any other breach as a plain one", () => {
      for (const text of [
         line({ event: "done" }),
         line({ type: "heartbeat" }),
         line({ type: 7 }),
         "{nope",
         "[]",
         "null",
         '"done"',
      ]) {
         expect(() => parseRunEvent(text, STREAMS)).toThrow(FramingViolation);
      }
      for (const bad of [
         { type: "finished", outcome: "paused" },
         { type: "finished" },
         { type: "finished", outcome: "failed", code: "no spaces" },
      ]) {
         const thrown = (() => {
            try {
               parseOne(bad);
            } catch (error) {
               return error;
            }
         })();
         expect(thrown).toBeInstanceOf(ChildProtocolViolation);
         expect(thrown).not.toBeInstanceOf(FramingViolation);
      }
   });

   it("refuses a stream the input did not name, a bad range, and malformed objects", () => {
      for (const event of [
         planned({ stream: "customers" }),
         planned({ ranges: [{ range: -1, from: 0, to: 1 }] }),
         planned({ ranges: [{ range: 0, from: {}, to: 1 }] }),
         planned({ mode: "upsert" }),
         {
            type: "range_complete",
            stream: "orders",
            range: 0,
            from: 0,
            to: 1,
            objects: [{ path: "", rows: 1, bytes: 1 }],
         },
         {
            type: "range_complete",
            stream: "orders",
            range: 0,
            from: 0,
            to: 1,
            objects: [{ path: "/s/a", rows: -1, bytes: 1 }],
         },
      ]) {
         expect(() => parseOne(event)).toThrow(ChildProtocolViolation);
      }
   });

   it("accepts planned.cursor and planned.key only when they name declared columns", () => {
      const replace = { mode: "replace", cursor: null };
      expect(parseOne(planned({ ...replace, key: null }))).toMatchObject({
         cursor: null,
         key: null,
      });
      // An empty key is no key.
      expect(parseOne(planned({ ...replace, key: [] }))).toMatchObject({
         key: null,
      });
      for (const bad of [
         planned({ cursor: "created_at" }),
         planned({ cursor: 7 }),
         planned({ key: ["id", "tenant"] }),
         planned({ key: "id" }),
         planned({ key: [1] }),
      ]) {
         expect(() => parseOne(bad)).toThrow(ChildProtocolViolation);
      }
   });

   it("refuses a merge without a key and a cursor, and a replace of other than one range", () => {
      for (const bad of [
         planned({ key: null }),
         planned({ key: [] }),
         planned({ cursor: null }),
         planned({ mode: "replace", cursor: null, ranges: [] }),
         planned({
            mode: "replace",
            cursor: null,
            ranges: [
               { range: 0, from: 1, to: 2 },
               { range: 1, from: 2, to: 3 },
            ],
         }),
      ]) {
         expect(() => parseOne(bad)).toThrow(ChildProtocolViolation);
      }
      expect(
         parseOne(planned({ mode: "replace", cursor: null, key: ["id"] })),
      ).toMatchObject({ mode: "replace", key: ["id"] });
   });

   it("passes a planned's codeVersion through, and refuses a planned without one or with anything but the digest", () => {
      expect(parseOne(planned())).toMatchObject({
         type: "planned",
         codeVersion: CODE_VERSION_OF_THE_RUN,
      });
      for (const bad of [
         planned({ codeVersion: undefined }),
         planned({ codeVersion: null }),
         planned({ codeVersion: 7 }),
         planned({ codeVersion: "" }),
         planned({ codeVersion: "AB".repeat(32) }),
         planned({ codeVersion: "ab".repeat(31) }),
         planned({ codeVersion: "a row of the source's data" }),
      ]) {
         expect(() => parseOne(bad)).toThrow(PlanViolation);
      }
      expect(() =>
         parseRunEvent(line(planned()), STREAMS, [CODE_VERSION_OF_THE_RUN]),
      ).toThrow(PlanViolation);
   });

   it("accepts a child code only in the grammar, and never reads its text", () => {
      for (const code of [
         "credential-rejected",
         "a",
         "type-mismatch",
         "x".repeat(64),
      ]) {
         expect(
            parseOne({
               type: "finished",
               outcome: "failed",
               code,
               detail: "alice@example.com",
            }),
         ).toMatchObject({ type: "finished", outcome: "failed" });
      }
      for (const code of [
         "",
         "SOURCE_ERROR",
         "CREDENTIAL_REJECTED",
         "TYPE_MISMATCH",
         "STAGING_FULL",
         "source_error",
         "Source-Error",
         "1abc",
         "_abc",
         "-abc",
         "has space",
         "semi;colon",
         "x".repeat(65),
         "new\nline",
         "unicodé",
         7,
         null,
      ]) {
         expect(() =>
            parseOne({
               type: "finished",
               outcome: "failed",
               code,
               detail: "x",
            }),
         ).toThrow(ChildProtocolViolation);
         expect(() =>
            parseOne({
               type: "stream_failed",
               stream: "orders",
               range: 0,
               code,
               detail: "x",
            }),
         ).toThrow(ChildProtocolViolation);
      }
      const failed = parseOne({
         type: "stream_failed",
         stream: "orders",
         range: null,
         code: "credential-rejected",
         detail: "row 7: alice@example.com",
      });
      expect(failed).toEqual({
         type: "stream_failed",
         stream: "orders",
         range: null,
         code: "ingest-credential-rejected",
         message: CHILD_MESSAGES["ingest-credential-rejected"],
      });
      expect(JSON.stringify(failed)).not.toContain("alice");
   });
});

describe("mapChildCode", () => {
   it("maps the open set onto the build-failure codes, and an unknown code onto ingest-source-error", () => {
      expect(mapChildCode("credential-rejected")).toBe(
         "ingest-credential-rejected",
      );
      expect(mapChildCode("source-error")).toBe("ingest-source-error");
      expect(mapChildCode("stream-unknown")).toBe("ingest-stream-unknown");
      expect(mapChildCode("type-mismatch")).toBe("ingest-type-mismatch");
      expect(mapChildCode("staging-full")).toBe("ingest-staging-full");
      expect(mapChildCode("stream-too-large")).toBe("ingest-stream-too-large");
      expect(mapChildCode("config-rejected")).toBe("ingest-config-rejected");
      expect(mapChildCode("source-unavailable")).toBe(
         "ingest-source-unavailable",
      );
      // A child cannot claim a code only the host decides.
      for (const hostOnly of [
         "ingest-plan-rejected",
         "ingest-source-unavailable",
         "ingest-staging-full",
         "ingest-type-mismatch",
         "ingest-config-rejected",
         "ingest-path-outside-staging",
      ]) {
         expect(mapChildCode(hostOnly)).toBe("ingest-source-error");
      }
      expect(mapChildCode("SOMETHING_NEW")).toBe("ingest-source-error");
      // Names every object has are not codes.
      for (const inherited of ["constructor", "__proto__", "toString"]) {
         expect(mapChildCode(inherited)).toBe("ingest-source-error");
      }
   });

   it("lands a child's finished config-rejected as ingest-config-rejected, with the host's own message", () => {
      expect(
         parseOne({
            type: "finished",
            outcome: "failed",
            code: "config-rejected",
            detail: "missing key: account_sid",
         }),
      ).toEqual({
         type: "finished",
         outcome: "failed",
         code: "ingest-config-rejected",
         message: "The sync's settings are missing or malformed.",
      });
   });

   it("lands a child's source-unavailable as ingest-source-unavailable, with the host's own message, whether the stream or the run fails", () => {
      const message = "The runner cannot provide the source.";
      expect(CHILD_MESSAGES["ingest-source-unavailable"]).toBe(message);
      expect(
         parseOne({
            type: "finished",
            outcome: "failed",
            code: "source-unavailable",
         }),
      ).toEqual({
         type: "finished",
         outcome: "failed",
         code: "ingest-source-unavailable",
         message,
      });
      expect(
         parseOne({
            type: "stream_failed",
            stream: "orders",
            range: null,
            code: "source-unavailable",
         }),
      ).toMatchObject({ code: "ingest-source-unavailable", message });
   });

   it("has a fixed message for every code it can return", () => {
      for (const code of [
         "ingest-config-rejected",
         "ingest-credential-rejected",
         "ingest-source-error",
         "ingest-source-unavailable",
         "ingest-staging-full",
         "ingest-stream-too-large",
         "ingest-stream-unknown",
         "ingest-type-mismatch",
      ] as const) {
         expect(CHILD_MESSAGES[code]).toMatch(/^[A-Z].*\.$/);
      }
   });
});

describe("docs/dlt-child-protocol.yaml", () => {
   const doc = parse(
      fs.readFileSync(
         path.join(__dirname, "../../../../../docs/dlt-child-protocol.yaml"),
         "utf8",
      ),
   );

   it("is an OpenAPI 3.1 document at protocol 3", () => {
      expect(doc.openapi).toMatch(/^3\.1/);
      expect(doc.info.version).toBe(String(CHILD_PROTOCOL));
      expect(doc.components.schemas.RunInput.properties.protocol.const).toBe(
         CHILD_PROTOCOL,
      );
   });

   it("names each secret by a variable the schema's pattern accepts, and carries no value", () => {
      const { env, names } = secretVariables({ b: "two", a: "one" });
      expect(names).toEqual({
         a: "DLT_SECRET_0",
         b: "DLT_SECRET_1",
      });
      expect(env).toEqual({
         DLT_SECRET_0: "one",
         DLT_SECRET_1: "two",
      });
      const pattern = new RegExp(
         doc.components.schemas.RunInput.properties.secrets.additionalProperties.pattern,
      );
      expect(Object.values(names).every((n) => pattern.test(n))).toBe(true);
   });

   it("lists the host's own verdicts the protocol never reads from a child, all of HOST_MESSAGES", () => {
      const listed = (text: string) =>
         [...text.matchAll(/ingest-[a-z-]+/g)].map((m) => m[0]).sort();
      const raw = fs.readFileSync(
         path.join(__dirname, "../../../../../docs/dlt-child-protocol.yaml"),
         "utf8",
      );
      const lists = [
         ...raw.matchAll(/host's own verdicts\s*\(([^)]*)\)/g),
         ...raw.matchAll(/Codes the host decides itself\s*\(([^)]*)\)/g),
      ].map((m) => listed(m[1]));
      expect(lists).toHaveLength(2);
      for (const list of lists)
         expect(list).toEqual(Object.keys(HOST_MESSAGES).sort());
   });

   it("states the code grammar the host accepts", () => {
      expect(doc.components.schemas.ChildCode.pattern).toBe(CHILD_CODE.source);
   });

   it("requires the planned codeVersion in the digest's grammar", () => {
      const planned = doc.components.schemas.PlannedEvent;
      expect(planned.required).toContain("codeVersion");
      expect(planned.properties.codeVersion.pattern).toBe(CODE_VERSION.source);
   });

   it("requires staging.maxBytes", () => {
      expect(
         doc.components.schemas.RunInput.properties.staging.required,
      ).toEqual(["dir", "maxBytes"]);
   });

   it("declares RunInput's fields and one schema per event the host reads", () => {
      expect(
         Object.keys(doc.components.schemas.RunInput.properties).sort(),
      ).toEqual(
         [
            "asOf",
            "network",
            "planOnly",
            "protocol",
            "runId",
            "secrets",
            "settings",
            "source",
            "staging",
            "streams",
         ].sort(),
      );
      const events = doc.components.schemas.RunEvent.oneOf.map(
         (ref: { $ref: string }) =>
            doc.components.schemas[ref.$ref.split("/").pop()!].properties.type
               .const,
      );
      expect(events.sort()).toEqual([...EVENT_TYPES].sort());
   });
});
