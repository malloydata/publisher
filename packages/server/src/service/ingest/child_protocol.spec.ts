// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import { parse } from "yaml";
import {
   CHILD_CODE,
   CHILD_CODES,
   CHILD_PROTOCOL,
   INGEST_FAILURES,
   secretVariables,
   ChildProtocolViolation,
   FramingViolation,
   MAX_DETAIL_CHARS,
   PlanViolation,
   EVENT_TYPES,
   mapChildCode,
   parseRunEvent,
   RunProgress,
   type RunEvent,
   type RunInputStream,
} from "./child_protocol";

const doc = parse(
   fs.readFileSync(
      path.join(__dirname, "../../../../../docs/dlt-child-protocol.yaml"),
      "utf8",
   ),
);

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

const ASKED = { streams: STREAMS };

const line = (event: Record<string, unknown>) => JSON.stringify(event);
const parseOne = (event: Record<string, unknown>) =>
   parseRunEvent(line(event), ASKED);
const planned = (
   extra: Record<string, unknown> = {},
): Record<string, unknown> => ({
   type: "planned",
   stream: "orders",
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
         omitted: [],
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
      expect(parseRunEvent(withBound(7_041_536), ASKED)).toBeTruthy();
      expect(() =>
         parseRunEvent(withBound(7_041_536), ASKED, { secrets }),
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
            ASKED,
            { secrets: ["hunter2-token"] },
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
               ASKED,
               { secrets },
            ),
         ).toThrow(ChildProtocolViolation);
      }
   });

   it("looks for a secret in a staged path only past the run's own directory, and never in a field of fixed values", () => {
      const out = "/srv/publisher/staging/run-1/out";
      const complete = (path: string) =>
         line({
            type: "range_complete",
            stream: "orders",
            range: 0,
            from: 0,
            to: 1,
            objects: [{ path, rows: 7, bytes: 7 }],
         });
      const hidden = {
         secrets: ["publisher", "complete", "finished", "failed", "merge"],
         out,
      };
      for (const text of [
         complete(`${out}/a.parquet`),
         line(planned()),
         line({ type: "finished", outcome: "done" }),
         line({ type: "finished", outcome: "failed", code: "source-error" }),
      ]) {
         expect(parseRunEvent(text, ASKED, hidden)).toBeTruthy();
      }
      for (const path of [
         `${out}/publisher.parquet`,
         `${out}2/publisher.parquet`,
         `/elsewhere/publisher/a.parquet`,
      ]) {
         expect(() => parseRunEvent(complete(path), ASKED, hidden)).toThrow(
            "holds a secret",
         );
      }
   });

   it("refuses an instant with a fraction or an offset: the wire's bounds are whole seconds in UTC", () => {
      for (const to of [
         "2024-01-02T00:00:00.5Z",
         "2024-01-02T00:00:00+00:00",
      ]) {
         expect(() =>
            parseOne(planned({ ranges: [{ range: 0, from: null, to }] })),
         ).toThrow(PlanViolation);
      }
   });

   it("validates a bound by its cursor's type, so it can hold no text", () => {
      const typed = (cursorType: RunInputStream["cursorType"]) => ({
         streams: [{ ...STREAMS[0], cursorType }],
      });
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
      expect(plan(instant, "2024-01-02T00:00:00Z", "timestamp")).toBeTruthy();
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
         [instant, 1, "number"],
         ["2024-01-01", 1, "number"],
         ["2024-01-01", instant, "timestamptz"],
         [1, instant, "date"],
         [instant, "2024-99-99", "date"],
         [instant, "2024-02-30", "date"],
         [instant, "2024-02-30T00:00:00Z", "timestamp"],
         [true, 1, null],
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

   it("reads a null `from` as no lower bound, and refuses a null `to`", () => {
      const at = "2024-01-01T00:00:00Z";
      const complete = (from: unknown, to: unknown) => ({
         type: "range_complete",
         stream: "orders",
         range: 0,
         from,
         to,
         objects: [],
      });
      const plan = (from: unknown, to: unknown) =>
         planned({ ranges: [{ range: 0, from, to }] });
      expect(parseOne(plan(null, at))).toMatchObject({
         ranges: [{ range: 0, from: null, to: at }],
      });
      expect(parseOne(complete(null, at))).toMatchObject({ from: null });
      for (const missing of [null, undefined]) {
         expect(() => parseOne(plan(at, missing))).toThrow(PlanViolation);
         expect(() => parseOne(complete(at, missing))).toThrow(
            ChildProtocolViolation,
         );
      }
      expect(() => parseOne(plan(undefined, at))).toThrow(PlanViolation);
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
         ASKED,
         { secrets },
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
            ASKED,
            { secrets },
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
         ASKED,
         { secrets: ["hunter2-token"] },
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
            ASKED,
            { secrets },
         ),
      ).toThrow(ChildProtocolViolation);
      // `stream`, `cursor` and `key` are names the host already matched against its input.
      expect(
         parseRunEvent(line(planned()), ASKED, {
            secrets: ["orders", "updated_at"],
         }),
      ).toMatchObject({ stream: "orders", cursor: "updated_at" });
   });

   it("fails a line that is not one JSON object with a known type as a framing violation, and any other breach as a plain one", () => {
      for (const text of [
         line({ event: "done" }),
         line({ type: "heartbeat" }),
         line({ type: "constructor" }),
         line({}),
         "3",
         line({ type: 7 }),
         "{nope",
         "[]",
         "null",
         '"done"',
      ]) {
         expect(() => parseRunEvent(text, ASKED)).toThrow(FramingViolation);
      }
      for (const bad of [
         { type: "finished", outcome: "paused" },
         { type: "finished" },
         { type: "finished", outcome: "failed", code: "no spaces" },
         { type: "finished", outcome: "failed" },
         { type: "finished", outcome: "failed", code: "x", detail: 3 },
         { type: "started" },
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
         { type: "stream_failed", stream: "customers", code: "source-error" },
         {
            type: "range_complete",
            stream: "customers",
            range: 0,
            from: 0,
            to: 1,
            objects: [],
         },
         {
            type: "range_complete",
            stream: "orders",
            range: 0,
            from: 0,
            to: 1,
            objects: {},
         },
         {
            type: "range_complete",
            stream: "orders",
            range: 0,
            from: 0,
            to: 1,
            objects: [{ path: "/s/a", rows: 1.5, bytes: 1 }],
         },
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
         planned({ key: Array(STREAMS[0].type.length + 1).fill("id") }),
         planned({ key: [1] }),
      ]) {
         expect(() => parseOne(bad)).toThrow(ChildProtocolViolation);
      }
   });

   it("refuses a merge without a key and a cursor, and a replace of other than one range", () => {
      for (const bad of [
         planned({ mode: "append" }),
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

   it("lets a preview's plan name a key and a cursor its type lacks, as text all the same", () => {
      const preview = { ...ASKED, preview: true } as const;
      const asked = (event: Record<string, unknown>) =>
         parseRunEvent(line(event), preview);
      const named = planned({ cursor: "created_at", key: ["id", "tenant"] });
      expect(() => parseOne(named)).toThrow(PlanViolation);
      expect(asked(named)).toEqual(named as RunEvent);
      for (const bad of [{ cursor: 7 }, { key: [3] }, { key: [""] }]) {
         expect(() => asked(planned(bad))).toThrow(PlanViolation);
      }
      // A name the type lacks is the child's own text; a declared one is the host's.
      const hidden = { secrets: ["hunter2-token", "updated_at", "id"] };
      for (const holding of [
         { cursor: "x_hunter2-token" },
         { key: ["id", "x_hunter2-token"] },
      ]) {
         expect(() =>
            parseRunEvent(line(planned(holding)), preview, hidden),
         ).toThrow(PlanViolation);
      }
      expect(parseRunEvent(line(planned()), preview, hidden)).toEqual(
         planned() as RunEvent,
      );
   });

   it("reads the fields a preview left out, and refuses one that is not a name or holds a secret, or any in a pull", () => {
      const complete = (omitted: unknown) => ({
         type: "range_complete",
         stream: "orders",
         range: 0,
         from: null,
         to: 10,
         objects: [],
         omitted,
      });
      const preview = { ...ASKED, preview: true } as const;
      const asked = (omitted: unknown) =>
         parseRunEvent(line(complete(omitted)), preview);
      expect(asked(["api_token"])).toMatchObject({ omitted: ["api_token"] });
      for (const bad of [[3], [""], "api_token", {}]) {
         expect(() => asked(bad)).toThrow(ChildProtocolViolation);
      }
      // A pull that leaves out a declared field would load it as missing.
      expect(() => parseOne(complete(["api_token"]))).toThrow(
         ChildProtocolViolation,
      );
      expect(() =>
         parseRunEvent(line(complete(["x_hunter2-token"])), preview, {
            secrets: ["hunter2-token"],
         }),
      ).toThrow(ChildProtocolViolation);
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
         message: INGEST_FAILURES["ingest-credential-rejected"].message,
      });
      expect(JSON.stringify(failed)).not.toContain("alice");
   });

   it("keeps the HTTP status a failure names, and drops what is not one", () => {
      const lines = [
         { type: "stream_failed", stream: "orders", code: "source-error" },
         { type: "finished", outcome: "failed", code: "source-error" },
      ];
      const { message } = INGEST_FAILURES["ingest-source-error"];
      for (const line of lines) {
         for (const status of [100, 400, 599]) {
            expect(parseOne({ ...line, status })).toMatchObject({
               message: `${message} The source answered ${status}.`,
            });
         }
         for (const status of [
            99,
            600,
            400.5,
            -400,
            "400",
            "Bad Request",
            true,
            null,
            [400],
            { status: 400 },
         ]) {
            expect(parseOne({ ...line, status })).toEqual(parseOne(line));
         }
      }
      expect(
         parseOne({
            type: "finished",
            outcome: "done",
            status: 400,
         }),
      ).toEqual({ type: "finished", outcome: "done" });
   });
});

describe("INGEST_FAILURES", () => {
   it("says of each code whether a retry can change it", () => {
      expect(
         Object.fromEntries(
            Object.entries(INGEST_FAILURES).map(([code, { retryable }]) => [
               code,
               retryable,
            ]),
         ),
      ).toEqual({
         "ingest-credential-host-refused": false,
         "ingest-credential-rejected": false,
         "ingest-secret-in-rows": false,
         "ingest-source-address-refused": false,
         "ingest-source-error": true,
         "ingest-source-inaccessible": false,
         "ingest-staging-full": true,
         "ingest-stream-too-large": false,
         "ingest-stream-unknown": false,
         "ingest-type-mismatch": false,
         "ingest-child-lost": true,
         "ingest-child-protocol-mismatch": true,
         "ingest-child-unavailable": false,
         "ingest-path-outside-staging": false,
         "ingest-plan-rejected": false,
         "ingest-staging-unreadable": true,
         "pipeline-protocol-error": true,
      });
   });

   it("has a sentence for each code, which an author reads", () => {
      for (const { message } of Object.values(INGEST_FAILURES)) {
         expect(message).toMatch(/^[A-Z].+\.$/);
      }
   });
});

describe("mapChildCode", () => {
   it("maps each code the contract lists onto the ingest- code of its name, and an unknown one onto ingest-source-error", () => {
      const listed = [
         ...doc.components.schemas.ChildCode.description.matchAll(
            /`([a-z]+(?:-[a-z]+)+)`/g,
         ),
      ]
         .map((m: RegExpMatchArray) => m[1])
         .filter((name) => !name.startsWith("ingest-"));
      expect(new Set(listed)).toEqual(new Set(CHILD_CODES));
      for (const name of listed) {
         expect(mapChildCode(name) as string).toBe(`ingest-${name}`);
      }
      // A child cannot claim a code only the host decides.
      for (const hostOnly of [
         "ingest-plan-rejected",
         "ingest-staging-full",
         "ingest-type-mismatch",
         "ingest-path-outside-staging",
         "ingest-staging-unreadable",
         "child-lost",
         "plan-rejected",
         "path-outside-staging",
      ]) {
         expect(mapChildCode(hostOnly)).toBe("ingest-source-error");
      }
      expect(mapChildCode("SOMETHING_NEW")).toBe("ingest-source-error");
      // Names every object has are not codes.
      for (const inherited of ["constructor", "__proto__", "toString"]) {
         expect(mapChildCode(inherited)).toBe("ingest-source-error");
      }
   });
});

describe("docs/dlt-child-protocol.yaml", () => {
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

   it("lists the host's own verdicts the protocol never reads from a child, alike in both places", () => {
      const listed = (text: string) =>
         [...text.matchAll(/ingest-[a-z-]+/g)].map((m) => m[0]).sort();
      const raw = fs.readFileSync(
         path.join(__dirname, "../../../../../docs/dlt-child-protocol.yaml"),
         "utf8",
      );
      const lists = [
         ...raw.matchAll(/host's own verdicts\s*\(([^)]*)\)/g),
         ...raw.matchAll(/Codes\s+the host decides itself\s*\(([^)]*)\)/g),
      ].map((m) => listed(m[1]));
      expect(lists).toHaveLength(2);
      for (const list of lists)
         expect(list).toEqual([
            "ingest-path-outside-staging",
            "ingest-plan-rejected",
            "ingest-staging-unreadable",
         ]);
   });

   it("states the code grammar the host accepts", () => {
      expect(doc.components.schemas.ChildCode.pattern).toBe(CHILD_CODE.source);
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
            "credential",
            "network",
            "preview",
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

describe("RunProgress", () => {
   const progress = (boundary: RunInputStream["boundary"]) =>
      new RunProgress({
         asOf: "2024-06-01T00:00:00Z",
         streams: [{ ...STREAMS[0], boundary }],
      });
   const plan = (from: string | number | null, mode = "merge") =>
      ({
         type: "planned",
         stream: "orders",
         mode,
         cursor: "updated_at",
         key: ["id"],
         ranges: [{ range: 0, from, to: "2024-06-01T00:00:00Z" }],
      }) as RunEvent;

   it("refuses a merge that starts past the table's boundary, whose rows between no later run asks for", () => {
      for (const from of ["2024-05-20T00:00:00Z", 1_716_163_200]) {
         expect(() =>
            progress("2024-05-01T00:00:00Z").take(plan(from)),
         ).toThrow(PlanViolation);
      }
      for (const from of [
         null,
         "2024-04-30T23:00:00Z",
         "2024-05-01T00:00:00Z",
      ]) {
         progress("2024-05-01T00:00:00Z").take(plan(from));
      }
      progress("2024-05-01").take(plan("2024-05-01T00:00:00Z"));
      progress(1_714_521_600).take(plan(1_714_518_000));
   });

   it("refuses a merge with a lower bound when the table has no boundary, and a replace with one whatever the boundary", () => {
      expect(() => progress(null).take(plan("2000-01-01T00:00:00Z"))).toThrow(
         PlanViolation,
      );
      progress(null).take(plan(null));
      for (const boundary of [null, "2024-05-01T00:00:00Z"]) {
         for (const from of ["2024-05-20T00:00:00Z", "2024-05-01T00:00:00Z"]) {
            expect(() =>
               progress(boundary).take(plan(from, "replace")),
            ).toThrow(PlanViolation);
         }
         progress(boundary).take(plan(null, "replace"));
      }
   });

   it("holds a plan's last range to asOf in whole seconds, in every mode and form of bound", () => {
      const at = "2024-06-01T00:00:00.987Z";
      const seconds = Date.parse("2024-06-01T00:00:00Z") / 1000;
      for (const [mode, asOf, to, sound] of [
         ["merge", at, "2024-06-01T00:00:00Z", true],
         ["merge", at, seconds, true],
         ["merge", "2024-06-01T00:00:00Z", "2024-06-01", true],
         ["replace", at, "2024-06-01T00:00:00Z", true],
         ["merge", at, "2024-05-31T23:59:59Z", false],
         ["merge", at, "2024-06-01T00:00:01Z", false],
         ["merge", at, seconds - 1, false],
         ["replace", at, "2024-05-31T23:59:59Z", false],
      ] as const) {
         const take = () =>
            new RunProgress({ asOf, streams: [STREAMS[0]] }).take({
               ...plan(null, mode),
               ranges: [{ range: 0, from: null, to }],
            } as RunEvent);
         if (sound) take();
         else expect(take).toThrow(PlanViolation);
      }
   });

   it("lets only a preview's merge start past the boundary: its one range is the 7 days up to asOf", () => {
      const from = "2024-05-25T00:00:00Z";
      for (const boundary of ["2024-05-01T00:00:00Z", null]) {
         const preview = (asOf: string) =>
            new RunProgress({
               asOf,
               streams: [{ ...STREAMS[0], boundary }],
               preview: true,
            });
         preview("2024-06-01T00:00:00.987Z").take(plan(from));
         for (const refused of [
            () => preview("2024-06-01T00:00:01Z").take(plan(from)),
            () => preview("2024-06-01T00:00:00Z").take(plan(from, "replace")),
         ]) {
            expect(refused).toThrow(PlanViolation);
         }
      }
   });
});
