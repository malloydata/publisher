// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A Trino extract's own session on the coordinator's REST protocol
 * (`POST /v1/statement`, then each `nextUri`), for the describe and the
 * build's read. It reaches the coordinator exactly as the connection's
 * driver does: its settings are the connection's core entry
 * (`trino.ts`, the one `@malloydata/db-trino` is built from), sent
 * as `@trinodb/trino-js-client` sends them:
 *
 *  - the server URL with the port merged in when it names none;
 *  - `X-Trino-User`, and basic authentication with the user and the
 *    password (empty when none: the core entry carries a password only over
 *    https);
 *  - `X-Trino-Catalog` and `X-Trino-Schema`, the catalog and schema the
 *    extract's identity hashes;
 *  - `X-Trino-Extra-Credential` (a Peaka key).
 *
 * Those are the only authentication modes a Publisher Trino connection
 * configures; none sets TLS options, session properties or extra headers,
 * so a core entry that carries any is refused rather than half applied.
 * TLS is verified as Node verifies it, as the driver's default agent does.
 *
 * What the driver's client cannot do, and this session does:
 *
 *  - **The session time zone** is pinned, `X-Trino-Time-Zone: UTC`, so no
 *    value read depends on the coordinator's own zone.
 *  - **Full time precision.** `X-Trino-Client-Capabilities:
 *    PARAMETRIC_DATETIME`: without it Trino writes every `timestamp(p)` and
 *    `time(p)` to the millisecond, as it does to the driver's client.
 *  - **A prepared statement per request.** `PREPARE` answers the statement
 *    the coordinator parsed in `X-Trino-Added-Prepare`, and the next request
 *    sends it back in `X-Trino-Prepared-Statement`. Trino keeps a prepared
 *    statement in the client's session, not the server's: the driver's
 *    client resends every statement it ever prepared on every later request,
 *    so a describe through it would grow the connection's headers without
 *    bound. This session sends one only where it is used, and deallocates it.
 *  - **Rows as they arrive,** never held, each request bounded by the
 *    caller's signal; a statement abandoned mid-way is cancelled (`DELETE`
 *    on its `nextUri`).
 *
 * The REST protocol takes exactly one statement per request: text that
 * smuggles a second statement after a `;` fails to parse and runs nothing.
 * It writes `bigint` as a JSON number, which reads exactly only to 2^53, so
 * the build's read renders every value it cannot trust to JSON as text at
 * the origin (trino_origin_read.ts).
 */

import type { Connection } from "@malloydata/malloy";
import type { components } from "../../../api";
import { connectionConfigOf } from "../connection_type";
import { TRINO } from "./trino";

type ApiConnection = components["schemas"]["Connection"];

/** The headers and base URL every request of one session sends. */
export interface TrinoSession {
   readonly base: URL;
   readonly headers: Readonly<Record<string, string>>;
}

/** The core entry keys this session applies; any other is refused. */
const APPLIED = new Set([
   "is",
   "server",
   "port",
   "catalog",
   "schema",
   "user",
   "password",
   "extraCredential",
]);

/**
 * A Trino server URL's path prefix (a gateway routing by prefix), its
 * trailing slashes dropped: `""` for none. The one reading of it, for both
 * the session's requests and the extract's address
 * (extract_connection_identity.ts), so two servers with one address reach
 * one route.
 */
export function trinoPathPrefix(url: URL): string {
   return url.pathname.replace(/\/+$/, "");
}

/**
 * The session `config` (a `trino` connection) reaches its coordinator with,
 * from its core entry; throws for a setting this session cannot apply.
 */
export function trinoSessionOf(config: ApiConnection): TrinoSession {
   const entry = TRINO.coreEntry(
      { ...config, name: config.name ?? "trino" },
      "",
   );
   const unapplied = Object.keys(entry).filter(
      (k) => !APPLIED.has(k) && entry[k] !== undefined,
   );
   if (unapplied.length > 0) {
      throw new Error(
         `an extract cannot apply this Trino connection's ${unapplied.join(", ")}`,
      );
   }
   const str = (k: string) =>
      typeof entry[k] === "string" ? (entry[k] as string) : undefined;
   let base: URL;
   try {
      base = new URL(str("server") ?? "");
   } catch {
      throw new Error(
         'Invalid Trino connection: expected "http://server:port" or "https://server:port".',
      );
   }
   if (base.username !== "" || base.password !== "") {
      throw new Error(
         "an extract reads a Trino server whose URL carries a user and password; set user and password instead",
      );
   }
   if (!base.port && typeof entry.port === "number") {
      base.port = String(entry.port);
   }
   // A path (a gateway routing to the coordinator by prefix) is kept, as the
   // driver keeps it: `v1/statement` resolves beneath it, never beside it.
   // Its trailing slashes are read as the address reads them.
   base.pathname = `${trinoPathPrefix(base)}/`;
   const user = str("user");
   const headers: Record<string, string> = {
      "X-Trino-Source": "malloy-publisher-extract",
      "X-Trino-Time-Zone": "UTC",
      // Without it Trino writes every timestamp and time to the millisecond.
      "X-Trino-Client-Capabilities": "PARAMETRIC_DATETIME",
      Authorization: `Basic ${Buffer.from(`${user ?? ""}:${str("password") ?? ""}`).toString("base64")}`,
   };
   if (user !== undefined) headers["X-Trino-User"] = user;
   const catalog = str("catalog");
   const schema = str("schema");
   if (catalog !== undefined) headers["X-Trino-Catalog"] = catalog;
   if (schema !== undefined) headers["X-Trino-Schema"] = schema;
   const credential = entry.extraCredential as
      | Record<string, string>
      | undefined;
   const extra = credential !== undefined && Object.keys(credential).length > 0;
   if (extra && base.protocol !== "https:") {
      throw new Error(
         "an extract sends a Trino extra credential only over https: set an https server",
      );
   }
   if (extra) {
      headers["X-Trino-Extra-Credential"] = Object.entries(credential)
         .map(([k, v]) => `${k}=${v}`)
         .join(",");
   }
   return { base, headers };
}

/** The session a Trino connection's extract reads through, from the configuration it was resolved from. */
export function trinoSessionOfConnection(connection: Connection): TrinoSession {
   const config = connectionConfigOf(connection) as ApiConnection | undefined;
   if (config?.type !== "trino") {
      throw new Error(`${connection.name} has no Trino configuration`);
   }
   return trinoSessionOf(config);
}

/** One page of a statement's results: its columns, once known, and rows. */
/**
 * A type as the protocol describes a column's (`typeSignature`): a row's
 * field names held as data, never read back out of the type's text, which
 * writes a name with a space or a comma unquoted.
 */
export interface TrinoTypeSignature {
   readonly rawType: string;
   readonly arguments?: readonly {
      readonly kind: string;
      readonly value: unknown;
   }[];
}

/** A result column as the protocol describes it. */
export interface TrinoColumn {
   readonly name: string;
   readonly type: string;
   readonly typeSignature?: TrinoTypeSignature;
}

export interface TrinoPage {
   readonly columns?: readonly TrinoColumn[];
   readonly rows: readonly (readonly unknown[])[];
   /** `X-Trino-Added-Prepare`, when the statement was a `PREPARE`. */
   readonly addedPrepare?: string;
}

interface StatementResponse {
   readonly nextUri?: string;
   readonly columns?: readonly TrinoColumn[];
   readonly data?: readonly (readonly unknown[])[];
   readonly error?: { readonly message?: string; readonly errorName?: string };
   readonly stats?: { readonly state?: string };
}

/** The longest wait before a next page is asked again, Retry-After included. */
const MAX_RETRY_WAIT_MS = 5_000;

/** A Retry-After header's wait in ms (its seconds form), or undefined. */
function retryAfterMs(header: string | null): number | undefined {
   if (header === null || !/^\d+$/.test(header.trim())) return undefined;
   return Number(header.trim()) * 1000;
}

/** How many times a next page answered 429, 502, 503 or 504 is asked again. */
const NEXT_PAGE_RETRIES = 3;

/** The wait before the `attempt`th retry of a next page: 100, 200, 400 ms. */
const retryWait = (attempt: number) => 100 * 2 ** attempt;

/** Resolves after `ms`, or rejects when `signal` aborts first. */
function sleep(ms: number, signal?: AbortSignal): Promise<void> {
   return new Promise((resolve, reject) => {
      if (signal?.aborted) return reject(signal.reason);
      const timer = setTimeout(() => {
         signal?.removeEventListener("abort", onAbort);
         resolve();
      }, ms);
      const onAbort = () => {
         clearTimeout(timer);
         reject(signal?.reason);
      };
      signal?.addEventListener("abort", onAbort, { once: true });
   });
}

/**
 * `text` parsed with every number kept as its source text (`bigint` past
 * 2^53, a `double`'s shortest digits), which DuckDB reads back exactly into
 * the described type. Throws on a runtime whose `JSON.parse` does not hand
 * a reviver the source text (Node before 21), rather than reading a number
 * as a double.
 */
export function exactJson(text: string): unknown {
   return JSON.parse(
      text,
      function (_key, value: unknown, context?: { source?: string }) {
         if (typeof value !== "number") return value;
         if (context?.source === undefined) {
            throw new Error(
               "this runtime cannot read Trino's numbers exactly (JSON.parse source text needs Node 21 or Bun)",
            );
         }
         return context.source;
      },
   );
}

/**
 * The HTTP statuses that say the coordinator was not reached (a gateway in
 * front of it with no answer from it) or is not taking statements yet.
 */
const UNREACHABLE_STATUSES: ReadonlySet<number> = new Set([502, 503, 504]);

/**
 * Trino's own errors that say the coordinator cannot take a statement now,
 * not that the statement is wrong.
 */
const UNAVAILABLE_ERRORS: ReadonlySet<string> = new Set([
   "SERVER_STARTING_UP",
   "SERVER_SHUTTING_DOWN",
   "NO_NODES_AVAILABLE",
]);

/** Bun's fetch failure codes, as the socket codes Node's would carry. */
const SOCKET_CODES: Readonly<Record<string, string>> = {
   ConnectionRefused: "ECONNREFUSED",
   FailedToOpenSocket: "ECONNREFUSED",
   ConnectionClosed: "ECONNRESET",
   ConnectionReset: "ECONNRESET",
   Timeout: "ETIMEDOUT",
   TimeoutError: "ETIMEDOUT",
};

/**
 * A statement whose request never reached the coordinator, or that a gateway
 * answered for it: `code` is the socket code a driver's error carries, so it
 * reads as unreachable (`transient_database_errors.ts`), never as the
 * coordinator's answer to the query.
 */
export class TrinoUnreachableError extends Error {
   /** The HTTP status a gateway answered with, when one answered. */
   readonly status?: number;
   /** The wait its Retry-After asked for, in ms. */
   readonly retryAfter?: number;

   constructor(
      message: string,
      readonly code: string,
      options?: { cause?: unknown; status?: number; retryAfter?: number },
   ) {
      super(message, { cause: options?.cause });
      if (options?.status !== undefined) this.status = options.status;
      if (options?.retryAfter !== undefined) {
         this.retryAfter = options.retryAfter;
      }
   }

   /** A fetch's rejection, its socket code kept or mapped from Bun's. */
   static of(error: unknown): TrinoUnreachableError {
      const codeOf = (e: unknown) =>
         (e as { code?: unknown } | null)?.code ?? undefined;
      const raw =
         codeOf(error) ?? codeOf((error as { cause?: unknown })?.cause);
      // Bun's socket codes read as Node's; any other code (a certificate
      // the session refused, a name that does not resolve) is kept as the
      // failure it is, and a failure with no code reads as a lost connection.
      const code =
         typeof raw !== "string" ? "ECONNRESET" : (SOCKET_CODES[raw] ?? raw);
      const message = error instanceof Error ? error.message : String(error);
      return new TrinoUnreachableError(
         `Trino could not be reached: ${message}`,
         code,
         { cause: error },
      );
   }
}

/**
 * Run `sql` as one statement, yielding its result pages as they arrive.
 * `prepared` is an `X-Trino-Prepared-Statement` value; `signal` bounds every
 * request. A statement left before its last page is cancelled. `fetchImpl`
 * is a test seam.
 */
export async function* trinoPages(
   session: TrinoSession,
   sql: string,
   options: {
      prepared?: string;
      signal?: AbortSignal;
      fetchImpl?: typeof fetch;
   } = {},
): AsyncGenerator<TrinoPage> {
   const fetchImpl = options.fetchImpl ?? fetch;
   const headers = {
      ...session.headers,
      ...(options.prepared !== undefined
         ? { "X-Trino-Prepared-Statement": options.prepared }
         : {}),
   };
   const send = async (url: string, method: string, body?: string) => {
      let response: Response;
      try {
         response = await fetchImpl(url, {
            method,
            headers,
            redirect: "error",
            ...(body !== undefined ? { body } : {}),
            ...(options.signal ? { signal: options.signal } : {}),
         });
      } catch (error) {
         if (options.signal?.aborted) throw error;
         throw TrinoUnreachableError.of(error);
      }
      if (
         UNREACHABLE_STATUSES.has(response.status) ||
         response.status === 429
      ) {
         await response.body?.cancel().catch(() => undefined);
         throw new TrinoUnreachableError(
            `Trino answered ${response.status}`,
            "ECONNRESET",
            {
               status: response.status,
               retryAfter: retryAfterMs(response.headers.get("retry-after")),
            },
         );
      }
      return response;
   };
   // Trino's protocol asks a client to retry a next page answered 429, 502,
   // 503 or 504, after a short wait (429's Retry-After): the page is still
   // there.
   const nextPage = async (url: string): Promise<Response> => {
      for (let attempt = 0; ; attempt++) {
         try {
            return await send(url, "GET");
         } catch (error) {
            if (
               !(error instanceof TrinoUnreachableError) ||
               error.status === undefined ||
               attempt >= NEXT_PAGE_RETRIES
            ) {
               throw error;
            }
            await sleep(
               Math.min(
                  error.retryAfter ?? retryWait(attempt),
                  MAX_RETRY_WAIT_MS,
               ),
               options.signal,
            );
         }
      }
   };
   let next: string | undefined;
   let finished = false;
   try {
      // An abort that lands while this POST is in flight leaves nothing to
      // cancel by: the statement's id arrives only with its answer, which the
      // abort discards. Trino abandons a statement no client polls
      // (`query.client.timeout`, 5 minutes by default).
      let response = await send(
         new URL("v1/statement", session.base).href,
         "POST",
         sql,
      );
      for (;;) {
         if (!response.ok) {
            await response.body?.cancel().catch(() => undefined);
            throw new Error(`Trino answered ${response.status}`);
         }
         const addedPrepare =
            response.headers.get("x-trino-added-prepare") ?? undefined;
         const body = exactJson(await response.text()) as StatementResponse;
         if (body.error) {
            const message =
               body.error.message ?? body.error.errorName ?? "Trino failed";
            if (UNAVAILABLE_ERRORS.has(body.error.errorName ?? "")) {
               throw new TrinoUnreachableError(message, "ECONNRESET");
            }
            throw new Error(message);
         }
         next = body.nextUri;
         // A next page over plain HTTP from an HTTPS session would send its
         // credentials in the clear, and one on another origin, or outside
         // the server URL's path (a gateway's route to another cluster), would
         // send the session's headers and statement state where the
         // connection never pointed: all refused, and the statement left to Trino's own
         // timeout rather than cancelled there.
         if (next !== undefined) {
            const url = new URL(next, session.base);
            const refusal =
               session.base.protocol === "https:" && url.protocol !== "https:"
                  ? "over plain HTTP from an HTTPS session"
                  : url.origin !== session.base.origin
                    ? `on another origin (${url.origin})`
                    : !url.pathname.startsWith(session.base.pathname)
                      ? `outside the server's path (${session.base.pathname})`
                      : undefined;
            if (refusal !== undefined) {
               next = undefined;
               throw new Error(
                  `Trino answered a next page ${refusal}; its credentials are never sent there`,
               );
            }
         }
         yield {
            ...(body.columns ? { columns: body.columns } : {}),
            rows: body.data ?? [],
            ...(addedPrepare !== undefined ? { addedPrepare } : {}),
         };
         if (next === undefined) {
            // The last page ends the statement only once Trino says it
            // finished: a read that ends any other way fails, never as
            // whole (staged_origin_read.ts counts no Trino read).
            const state = body.stats?.state;
            if (state !== "FINISHED") {
               throw new Error(
                  `Trino ended the statement ${state ?? "with no state"}, not FINISHED`,
               );
            }
            break;
         }
         response = await nextPage(new URL(next, session.base).href);
      }
      finished = true;
   } finally {
      if (!finished && next !== undefined) {
         // Best effort, unbounded by the caller's signal, which may have fired.
         void fetchImpl(new URL(next, session.base).href, {
            method: "DELETE",
            headers: session.headers,
            redirect: "error",
         })
            .then((response) => response.body?.cancel())
            .catch(() => undefined);
      }
   }
}

/** What one statement answered, whole: for statements whose answer is small. */
export interface TrinoResult {
   readonly columns: readonly string[];
   readonly rows: readonly (readonly unknown[])[];
   readonly addedPrepare?: string;
}

/** {@link trinoPages}, collected. */
export async function trinoQuery(
   session: TrinoSession,
   sql: string,
   options: Parameters<typeof trinoPages>[2] = {},
): Promise<TrinoResult> {
   const columns: string[] = [];
   const rows: (readonly unknown[])[] = [];
   let addedPrepare: string | undefined;
   for await (const page of trinoPages(session, sql, options)) {
      if (columns.length === 0 && page.columns) {
         columns.push(...page.columns.map((c) => c.name));
      }
      rows.push(...page.rows);
      addedPrepare = page.addedPrepare ?? addedPrepare;
   }
   return {
      columns,
      rows,
      ...(addedPrepare !== undefined ? { addedPrepare } : {}),
   };
}
