// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { redactSecrets } from "../../redaction";
import { isNameOnly } from "../pipelines/credential_auth";

// The dlt child's wire contract, protocol 3 (docs/dlt-child-protocol.yaml): one RunInput line to the child, RunEvent lines back, each a JSON object with a `type` (docs/external-pipelines.md §2: `started`, `progress`, `node` and `finished` are shared; `planned`, `range_complete` and `stream_failed` are dlt's own).

/** Bumped when a child that speaks the last version would misread a request. */
export const CHILD_PROTOCOL = 3;

/** The environment variables the host sets a run's secrets in, numbered: the one place a child reads a secret's value from. */
const SECRET_ENV_PREFIX = "DLT_SECRET_";

/** The longest `detail` the host reads from a child, in characters. */
export const MAX_DETAIL_CHARS = 1024;

/** The longest line the host reads from a child, in bytes. */
export const MAX_LINE_BYTES = 1024 * 1024;

/** A column's type, in Malloy's names. */
export type ColumnType =
   | "number"
   | "string"
   | "boolean"
   | "date"
   | "timestamp"
   | "timestamptz";

/** What fixes the form of a cursor's bounds. */
export type CursorType = "number" | "date" | "timestamp" | "timestamptz";

/** A range bound: RFC 3339 UTC in whole seconds, or integer unix seconds, by the cursor's type. */
type Bound = string | number;

export interface RunInputStream {
   name: string;
   /** The stream's top-level fields, which the child hints and stages. */
   type: Array<{ name: string; type: ColumnType }>;
   cursorType: CursorType | null;
   /** The table's `max(cursor)`, or null. */
   boundary: Bound | null;
}

/** Which hosts a run's secrets may go to, and how they are sent. */
interface RunCredential {
   /** Exact hosts, as `api.example.com` (port 443) or `api.example.com:8443`. */
   hosts: string[];
   auth?: {
      /** `bearer` when absent. */
      type?:
         | "bearer"
         | "api_key"
         | "http_basic"
         | "oauth2_client_credentials"
         | "url";
      name?: string;
      location?: "header" | "query";
      accessTokenUrl?: string;
      accessTokenRequestData?: Record<string, string>;
   };
}

export interface RunInput {
   runId: string;
   /** The host's clock at run start; no interval ends after it. */
   asOf: string;
   protocol: typeof CHILD_PROTOCOL;
   /** `public` where the child must refuse non-public addresses, else `any`; a runner's host sends `public`. */
   network: "public" | "any";
   /** `builtin:<name>`, one of the child's own sources; opaque to the host. */
   source: string;
   settings: Record<string, unknown>;
   /** Absent when the run has no secrets: the child refuses a secret with no credential. */
   credential?: RunCredential;
   /** Each secret's name and the environment variable of the child that holds its value, `DLT_SECRET_<n>`: never a value. */
   secrets: Record<string, string>;
   /** Absolute; one for each table a run pulls. `maxBytes` is the most the child may stage before it fails the stream `staging-full`. */
   staging: { dir: string; maxBytes: number };
   streams: RunInputStream[];
   /** Asks for a sample with nothing to load: a type may lack columns, the key and the cursor among them, though a value no pull could take still fails. */
   preview?: true;
}

/** A run as the host holds it: `secrets` are values, which go in the child's environment and never on the wire ({@link secretVariables}); `protocol` and `staging.dir` are `runChild`'s to set. */
export type RunRequest = Omit<RunInput, "protocol" | "secrets" | "staging"> & {
   secrets: Record<string, string>;
   staging: Omit<RunInput["staging"], "dir">;
};

/** The environment each secret's value is set in, and the names the request carries in their place; numbered by secret name, so a run's request is stable. */
export function secretVariables(secrets: Readonly<Record<string, string>>): {
   env: Record<string, string>;
   names: Record<string, string>;
} {
   const env: Record<string, string> = {};
   const names: Record<string, string> = {};
   for (const [i, name] of Object.keys(secrets).sort().entries()) {
      names[name] = `${SECRET_ENV_PREFIX}${i}`;
      env[names[name]] = secrets[name];
   }
   return { env, names };
}

/** The values of a run's secrets, which no event may hold: {@link isNameOnly} says which are only names. */
export function secretValues(
   secrets: Readonly<Record<string, string>>,
): string[] {
   return Object.entries(secrets)
      .filter(([key, value]) => value !== "" && !isNameOnly(key, secrets))
      .map(([, value]) => value);
}

/** The codes a child may send that the host knows; another in the grammar reads as `source-error`. */
export const CHILD_CODES = [
   "credential-host-refused",
   "credential-rejected",
   "secret-in-rows",
   "source-address-refused",
   "source-error",
   "source-inaccessible",
   "staging-full",
   "stream-too-large",
   "stream-unknown",
   "type-mismatch",
] as const;

/** The `ingest-*` build-failure codes a child's own codes map onto. */
type MappedChildCode = `ingest-${(typeof CHILD_CODES)[number]}`;

/** Every code a pull fails with: the child's own, then the host's verdicts on the child. */
export type IngestFailure =
   | MappedChildCode
   | "ingest-child-lost"
   | "ingest-child-protocol-mismatch"
   | "ingest-child-unavailable"
   | "ingest-path-outside-staging"
   | "ingest-plan-rejected"
   | "ingest-staging-unreadable"
   | "pipeline-protocol-error";

/** What the host says for each code, never the child's own text, which can quote a row or a secret; `retryable` is whether the same pull may go through later (docs/ingest-design.md, Appendix G). */
export const INGEST_FAILURES: Record<
   IngestFailure,
   { message: string; retryable: boolean }
> = {
   "ingest-credential-host-refused": {
      message: "A request to a host the pipeline may not reach was refused.",
      retryable: false,
   },
   "ingest-credential-rejected": {
      message: "The source rejected the pipeline's credentials.",
      retryable: false,
   },
   "ingest-secret-in-rows": {
      message: "The source sent a row that holds the pipeline's secret.",
      retryable: false,
   },
   "ingest-source-address-refused": {
      message: "The source's address is not public.",
      retryable: false,
   },
   "ingest-source-error": {
      message: "The source could not be read.",
      retryable: true,
   },
   "ingest-source-inaccessible": {
      message: "The source refused the request, or what it names is not there.",
      retryable: false,
   },
   "ingest-staging-full": {
      message: "The run's staging directory is full.",
      retryable: true,
   },
   "ingest-stream-too-large": {
      message: "The stream is too large for one run.",
      retryable: false,
   },
   "ingest-stream-unknown": {
      message: "The source has no such stream.",
      retryable: false,
   },
   "ingest-type-mismatch": {
      message: "The staged data does not match the declared type.",
      retryable: false,
   },
   "ingest-child-lost": {
      message: "The dlt child ended before it finished.",
      retryable: true,
   },
   "ingest-child-protocol-mismatch": {
      message:
         "The dlt child speaks another version of the protocol: use the one shipped with this Publisher.",
      retryable: true,
   },
   "ingest-child-unavailable": {
      message: "The dlt child did not start: check that `dlt.command` runs it.",
      retryable: false,
   },
   "ingest-path-outside-staging": {
      message: "The dlt child named a file outside its staging directory.",
      retryable: false,
   },
   "ingest-plan-rejected": {
      message: "The dlt child planned ranges that cannot be loaded.",
      retryable: false,
   },
   "ingest-staging-unreadable": {
      message: "What the dlt child staged could not be read.",
      retryable: true,
   },
   "pipeline-protocol-error": {
      message: "The dlt child broke the protocol.",
      retryable: true,
   },
};

interface PlannedRange {
   range: number;
   /** Null is no lower bound. */
   from: Bound | null;
   to: Bound;
}

interface StagedObject {
   path: string;
   rows: number;
   bytes: number;
}

/** What the host reads: codes are already mapped and messages are the host's own. */
export type RunEvent =
   // The dlt child's own handshake: the version rides on its `started` line.
   | { type: "started"; version: number }
   // The shared lifecycle's other lines: known, and carrying nothing the host reads from a dlt child.
   | { type: "progress" }
   | { type: "node" }
   | {
        type: "planned";
        stream: string;
        mode: "merge" | "replace";
        cursor: string | null;
        key: string[] | null;
        ranges: PlannedRange[];
     }
   | {
        type: "range_complete";
        stream: string;
        range: number;
        from: Bound | null;
        to: Bound;
        /** In `onEvent`, each `path` is the host's own copy, claimed from the child's staging. */
        objects: StagedObject[];
        /** The fields a preview left out because they hold a secret; empty in a pull. */
        omitted: string[];
     }
   | {
        type: "stream_failed";
        stream: string;
        range: number | null;
        code: MappedChildCode;
        status?: number;
        message: string;
     }
   // How the run ended: the last line of a child that went through, one that could not go on, or one a cancel reached.
   | { type: "finished"; outcome: "done" }
   | {
        type: "finished";
        outcome: "failed";
        code: MappedChildCode;
        status?: number;
        message: string;
     }
   | { type: "finished"; outcome: "cancelled" };

export const EVENT_TYPES = [
   "started",
   "progress",
   "node",
   "finished",
   "planned",
   "range_complete",
   "stream_failed",
] as const satisfies ReadonlyArray<RunEvent["type"]>;

/** What a run says of a failure: the host's text for its code, and the HTTP status of the answer that caused it. */
export const failureText = (code: IngestFailure, status?: number) =>
   `${INGEST_FAILURES[code].message}${status === undefined ? "" : ` The source answered ${status}.`}`;

/** The HTTP status a child's failure names; anything else is dropped, as an unknown field is. */
const answeredStatus = (status: unknown): { status?: number } =>
   Number.isInteger(status) &&
   (status as number) >= 100 &&
   (status as number) <= 599
      ? { status: status as number }
      : {};

/** The grammar of a code a child may send. */
export const CHILD_CODE = /^[a-z][a-z0-9-]{0,63}$/;

/** The build-failure code for a child's code; an unknown one is `ingest-source-error`. */
export function mapChildCode(code: string): MappedChildCode {
   const known = CHILD_CODES.find((candidate) => candidate === code);
   return `ingest-${known ?? "source-error"}`;
}

/** A line the child sent that breaks the contract; its message never carries the child's text. */
export class ChildProtocolViolation extends Error {}

/** A line that is not one JSON object with a known `type`: the run fails `pipeline-protocol-error`, a breach the child cannot have meant as a field's value. */
export class FramingViolation extends ChildProtocolViolation {}

/** A `planned` that breaks the contract: the same source repeats it (`ingest-plan-rejected`, which no retry changes). `stream` is the declared stream it names, absent when it names none. */
export class PlanViolation extends ChildProtocolViolation {
   constructor(
      message: string,
      readonly stream?: string,
   ) {
      super(message);
   }
}

function violation(what: string): never {
   throw new ChildProtocolViolation(`The child's ${what} breaks the protocol`);
}

type Fields = Record<string, unknown>;

/** The part of a request its events are read against. */
type Asked = Pick<RunInput, "streams" | "preview">;

function isFields(value: unknown): value is Fields {
   return typeof value === "object" && value !== null && !Array.isArray(value);
}

function count(value: unknown, what: string): number {
   if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
      violation(what);
   }
   return value;
}

const INSTANT = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/;
const ISO_DATE = /^\d{4}-\d{2}-\d{2}$/;

/** A range bound by its cursor's type, so it holds no text; with no cursor type (a full generation) any of the three shapes. */
function bound(
   value: unknown,
   what: string,
   cursorType: CursorType | null,
): Bound {
   // A parse rolls 30 February over into March.
   const real = (text: string) => {
      const at = Date.parse(text);
      return (
         !Number.isNaN(at) &&
         new Date(at).toISOString().startsWith(text.slice(0, 10))
      );
   };
   const integer = typeof value === "number" && Number.isSafeInteger(value);
   const instant =
      typeof value === "string" && INSTANT.test(value) && real(value);
   const date =
      typeof value === "string" && ISO_DATE.test(value) && real(value);
   const ok =
      cursorType === "number"
         ? integer
         : cursorType === "timestamp" || cursorType === "timestamptz"
           ? instant
           : cursorType === "date"
             ? instant || date
             : integer || instant || date;
   if (!ok) violation(what);
   return value as Bound;
}

/** A range's lower bound: null is none. */
function lowerBound(
   value: unknown,
   cursorType: CursorType | null,
): Bound | null {
   return value === null ? null : bound(value, "range bound", cursorType);
}

function text(value: unknown, what: string): string {
   if (typeof value !== "string" || value.length === 0) violation(what);
   return value;
}

function code(value: unknown): MappedChildCode {
   if (typeof value !== "string" || !CHILD_CODE.test(value)) {
      violation("code");
   }
   return mapChildCode(value);
}

/** A column the stream's type declares; a preview's type may lack the key or the cursor, which its author is still writing, and such a name is the child's own text, so it may hold no secret. */
function planColumn(
   stream: RunInputStream,
   value: unknown,
   preview: true | undefined,
   hidden: Hidden,
): string {
   const name = text(value, "column name");
   if (!stream.type.some((column) => column.name === name)) {
      if (!preview) violation("column name");
      assertNoSecrets(name, hidden);
   }
   return name;
}

function declaredStream(
   streams: readonly RunInputStream[],
   value: unknown,
): RunInputStream {
   const stream = streams.find((candidate) => candidate.name === value);
   if (!stream) violation("stream name");
   return stream;
}

/** Whether `text` holds a secret value the host set, at any length: a credential refuses a secret too short to tell from the data it guards. */
function holdsSecret(text: string, secrets: readonly string[]): boolean {
   return secrets.some((secret) => secret !== "" && text.includes(secret));
}

/** Fields that hold the host's own text, a value of a fixed list, or a name already matched against the input (or checked by `planColumn`), so a child cannot put text in them. */
const HOST_FIELDS: ReadonlySet<string> = new Set([
   "type",
   "mode",
   "outcome",
   "code",
   "message",
   "stream",
   "cursor",
   "key",
]);

/** What no event may hold: `secrets`, looked for in a staged path only past `out`, the run's own directory that the host named. */
interface Hidden {
   secrets: readonly string[];
   out?: string;
}

/** The part of a staged path the child chose. */
const chosen = (path: unknown, out: string | undefined): unknown =>
   typeof path === "string" && out !== undefined && path.startsWith(`${out}/`)
      ? path.slice(out.length)
      : path;

/** Refuses an event holding a secret in any field the host keeps (a number's digits included), rather than rewrite a field it stores. */
function assertNoSecrets(value: unknown, hidden: Hidden): void {
   if (typeof value === "string" || typeof value === "number") {
      if (holdsSecret(String(value), hidden.secrets)) {
         violation("field that holds a secret");
      }
   } else if (Array.isArray(value)) {
      for (const item of value) assertNoSecrets(item, hidden);
   } else if (isFields(value)) {
      for (const [key, item] of Object.entries(value)) {
         if (HOST_FIELDS.has(key)) continue;
         assertNoSecrets(
            key === "path" ? chosen(item, hidden.out) : item,
            hidden,
         );
      }
   }
}

function planned(
   fields: Fields,
   { streams, preview }: Asked,
   hidden: Hidden,
): RunEvent {
   const stream = declaredStream(streams, fields.stream);
   if (fields.mode !== "merge" && fields.mode !== "replace") violation("mode");
   const cursor =
      fields.cursor === null || fields.cursor === undefined
         ? null
         : planColumn(stream, fields.cursor, preview, hidden);
   let key: string[] | null = null;
   if (fields.key !== null && fields.key !== undefined) {
      // Before each is looked up: a line has room for enough repeats to hold the event loop.
      if (!Array.isArray(fields.key) || fields.key.length > stream.type.length)
         violation("key");
      key = fields.key.map((column) =>
         planColumn(stream, column, preview, hidden),
      );
      if (key.length === 0) key = null;
   }
   if (!Array.isArray(fields.ranges)) violation("ranges");
   const ranges = fields.ranges.map((entry: unknown): PlannedRange => {
      if (!isFields(entry)) violation("range");
      return {
         range: count(entry.range, "range index"),
         from: lowerBound(entry.from, stream.cursorType),
         to: bound(entry.to, "range bound", stream.cursorType),
      };
   });
   // A merge is keyed and has a cursor; a replace is one range. So a plan of several ranges is keyed, which the host's partial-range rule rests on.
   if (fields.mode === "merge" && (key === null || cursor === null)) {
      violation("plan");
   }
   if (fields.mode === "replace" && ranges.length !== 1) violation("plan");
   return {
      type: "planned",
      stream: stream.name,
      mode: fields.mode,
      cursor,
      key,
      ranges,
   };
}

function rangeComplete(fields: Fields, { streams, preview }: Asked): RunEvent {
   const stream = declaredStream(streams, fields.stream);
   if (!Array.isArray(fields.objects)) violation("objects");
   const objects = fields.objects.map((entry: unknown): StagedObject => {
      if (!isFields(entry)) violation("object");
      return {
         path: text(entry.path, "object path"),
         rows: count(entry.rows, "object rows"),
         bytes: count(entry.bytes, "object bytes"),
      };
   });
   const omitted = fields.omitted ?? [];
   if (!Array.isArray(omitted) || (!preview && omitted.length > 0)) {
      violation("omitted fields");
   }
   return {
      type: "range_complete",
      stream: stream.name,
      range: count(fields.range, "range index"),
      from: lowerBound(fields.from, stream.cursorType),
      to: bound(fields.to, "range bound", stream.cursorType),
      objects,
      omitted: omitted.map((name) => text(name, "omitted field")),
   };
}

/** `text` with every occurrence of each secret masked, overlapping ones as one run, so no part of a longer secret is left beside a shorter one. For text that is only displayed, never one an id is read from. */
function maskSecrets(text: string, secrets: readonly string[]): string {
   const spans: Array<[number, number]> = [];
   for (const secret of secrets) {
      if (secret === "") continue;
      for (
         let at = text.indexOf(secret);
         at >= 0;
         at = text.indexOf(secret, at + 1)
      ) {
         spans.push([at, at + secret.length]);
      }
   }
   spans.sort((a, b) => a[0] - b[0] || b[1] - a[1]);
   let out = "";
   let last = 0;
   let end = -1;
   for (const [from, to] of spans) {
      if (from > end) {
         out += text.slice(last, from);
         out += "***";
         last = to;
         end = to;
      } else if (to > end) {
         last = to;
         end = to;
      }
   }
   return out + text.slice(last);
}

/** An event is a code, a subject and fields: free text is refused, and a tool's own message rides in `detail`. */
function noFreeText(fields: Fields): void {
   if (fields.message !== undefined) violation("message");
}

/** The tool's own text, for the operator: bounded, and never part of an event. */
function detailOf(fields: Fields): string | undefined {
   if (fields.detail === undefined) return undefined;
   if (
      typeof fields.detail !== "string" ||
      fields.detail.length > MAX_DETAIL_CHARS
   ) {
      violation("detail");
   }
   return fields.detail;
}

/** One child line as an event, unknown fields dropped and `code` mapped to the host's own message; an event holding a secret or a `message` is refused, and its `detail` goes, masked, only to `onDetail`. Throws ChildProtocolViolation. */
export function parseRunEvent(
   line: string,
   asked: Asked,
   hidden: Hidden = { secrets: [] },
   onDetail?: (detail: string) => void,
): RunEvent {
   let fields: unknown;
   try {
      fields = JSON.parse(line);
   } catch {
      throw new FramingViolation("The child's line breaks the protocol");
   }
   if (
      !isFields(fields) ||
      !(EVENT_TYPES as readonly unknown[]).includes(fields.type)
   ) {
      throw new FramingViolation("The child's line breaks the protocol");
   }
   const event = eventOf(fields, asked, hidden);
   assertNoSecrets(event, hidden);
   const detail = detailOfEvent(fields, asked.streams);
   // Only the displayed detail is masked: every other field is kept as it is or the event is refused.
   if (detail !== undefined)
      onDetail?.(redactSecrets(maskSecrets(detail, hidden.secrets)));
   return event;
}

/** A `planned` line whose `detail` breaks the protocol is a broken plan, as any other field of it is. */
function detailOfEvent(
   fields: Fields,
   streams: readonly RunInputStream[],
): string | undefined {
   try {
      return detailOf(fields);
   } catch (error) {
      if (
         fields.type === "planned" &&
         error instanceof ChildProtocolViolation
      ) {
         throw planViolation(error, fields, streams);
      }
      throw error;
   }
}

function planViolation(
   error: ChildProtocolViolation,
   fields: Fields,
   streams: readonly RunInputStream[],
): PlanViolation {
   return new PlanViolation(
      error.message,
      streams.find((s) => s.name === fields.stream)?.name,
   );
}

function eventOf(fields: Fields, asked: Asked, hidden: Hidden): RunEvent {
   const { streams } = asked;
   if (fields.type !== "planned") noFreeText(fields);
   switch (fields.type) {
      case "started":
         return {
            type: "started",
            version: count(fields.version, "protocol version"),
         };
      case "progress":
         return { type: "progress" };
      case "node":
         return { type: "node" };
      case "planned":
         try {
            noFreeText(fields);
            const event = planned(fields, asked, hidden);
            assertNoSecrets(event, hidden);
            return event;
         } catch (error) {
            if (error instanceof ChildProtocolViolation) {
               throw planViolation(error, fields, streams);
            }
            throw error;
         }
      case "range_complete":
         return rangeComplete(fields, asked);
      case "stream_failed": {
         const mapped = code(fields.code);
         const failedStatus = answeredStatus(fields.status);
         return {
            type: "stream_failed",
            stream: declaredStream(streams, fields.stream).name,
            range:
               fields.range === null || fields.range === undefined
                  ? null
                  : count(fields.range, "range index"),
            code: mapped,
            ...failedStatus,
            message: failureText(mapped, failedStatus.status),
         };
      }
      case "finished": {
         if (fields.outcome === "done" || fields.outcome === "cancelled") {
            return { type: "finished", outcome: fields.outcome };
         }
         if (fields.outcome !== "failed") return violation("outcome");
         const mapped = code(fields.code);
         const failedStatus = answeredStatus(fields.status);
         return {
            type: "finished",
            outcome: "failed",
            code: mapped,
            ...failedStatus,
            message: failureText(mapped, failedStatus.status),
         };
      }
      default:
         throw new FramingViolation("The child's line breaks the protocol");
   }
}

/** A bound as milliseconds, to compare two; a number is unix seconds. */
const moment = (bound: Bound) =>
   typeof bound === "number" ? bound * 1000 : Date.parse(bound);

/** What a run's child has planned and not yet completed. A range skipped is rows no later run asks for, so each stream completes its ranges in order, each once. */
export class RunProgress {
   /** Each stream's ranges and the index of the next to complete; no ranges once it failed. Absent until it is planned or failed. */
   readonly #plans = new Map<
      string,
      { readonly ranges: readonly PlannedRange[]; next: number }
   >();
   readonly #failed = new Set<string>();
   readonly #boundaries: ReadonlyMap<string, Bound | null>;
   readonly #preview: boolean;
   readonly #asOf: number;

   constructor({
      streams,
      asOf,
      preview,
   }: Pick<RunInput, "streams" | "asOf" | "preview">) {
      this.#boundaries = new Map(
         streams.map((stream) => [stream.name, stream.boundary]),
      );
      this.#asOf = Math.floor(moment(asOf) / 1000) * 1000;
      this.#preview = preview === true;
   }

   /** Takes the child's next event; throws PlanViolation on a plan that cannot stand, and ChildProtocolViolation on an event the plan does not allow, a `done` with work left included. False for a failure of a stream that failed before: the first one stands. */
   take(event: RunEvent): boolean {
      switch (event.type) {
         case "planned":
            if (this.#plans.has(event.stream) || !this.#sound(event)) {
               throw new PlanViolation(
                  "The child's plan breaks the protocol",
                  event.stream,
               );
            }
            this.#plans.set(event.stream, { ranges: event.ranges, next: 0 });
            return true;
         case "range_complete": {
            const plan = this.#plans.get(event.stream);
            const next = plan?.ranges[plan.next];
            if (
               plan === undefined ||
               next?.range !== event.range ||
               next.from !== event.from ||
               next.to !== event.to
            ) {
               violation("completed range");
            }
            plan.next += 1;
            return true;
         }
         case "stream_failed":
            if (this.#failed.has(event.stream)) return false;
            this.#failed.add(event.stream);
            this.#plans.set(event.stream, { ranges: [], next: 0 });
            return true;
         case "finished":
            if (
               event.outcome === "done" &&
               [...this.#boundaries.keys()].some((name) => {
                  const plan = this.#plans.get(name);
                  return plan === undefined || plan.next < plan.ranges.length;
               })
            ) {
               violation("done");
            }
      }
      return true;
   }

   /** Whether the ranges cover the pull: numbered from 0, with no gap, none ending before it starts, the last ending at `asOf` in whole seconds, and the first with no lower bound, or for a merge one at or before the table's boundary: rows left out are rows no later run asks for. A plan with no ranges has nothing to pull. A preview loads nothing, so its merge may start after the boundary. */
   #sound({
      stream,
      mode,
      ranges,
   }: Extract<RunEvent, { type: "planned" }>): boolean {
      const last = ranges.at(-1);
      if (last === undefined) return true;
      const { from } = ranges[0];
      const boundary = this.#boundaries.get(stream) ?? null;
      if (
         moment(last.to) !== this.#asOf ||
         (from !== null &&
            (mode === "replace" ||
               (!this.#preview &&
                  (boundary === null || moment(from) > moment(boundary)))))
      ) {
         return false;
      }
      return ranges.every(
         ({ range, from, to }, i) =>
            range === i &&
            (i === 0 || from === ranges[i - 1].to) &&
            (from === null || moment(from) <= moment(to)),
      );
   }
}
