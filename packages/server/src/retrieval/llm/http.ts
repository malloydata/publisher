// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   HttpRequestError,
   isRetryableStatus,
   parseRetryAfterMs,
} from "../../service/http_retry";
import type { LlmFailureReason } from "../../llm_metrics";
import type { FetchFn } from "./types";

interface PostJsonArgs {
   fetchFn: FetchFn;
   url: string;
   headers: Record<string, string>;
   body: unknown;
   signal: AbortSignal;
   /** For the timeout message only; the timeout itself is on `signal`. */
   timeoutMs: number;
   /**
    * Headers from a credential file, sent after the client's own. One that
    * names a header the client sets, or `Authorization`, is dropped, so it
    * can never replace the client's key. Every value at least
    * {@link MIN_SCRUBBED_HEADER_CHARS} long is scrubbed from error text as a
    * secret.
    */
   extraHeaders?: Record<string, string>;
   /** Secrets to scrub from any error text. Never logged or echoed. */
   secrets: (string | undefined)[];
   /** Names the setting to check when the vendor says 401/403. */
   authHint: string;
   /** "Chat request" or "Embedding request". */
   what: string;
   /**
    * Whether the vendor's own error text may be shown to a caller. A vendor
    * whose messages name the account's resources (Vertex AI puts the project
    * and location in the text) sets this false: the caller then sees the
    * status and a fixed sentence, and the server log keeps the full text.
    */
   showVendorMessage?: boolean;
}

/**
 * The shortest header value scrubbed from error text. A shorter one (`1`,
 * `prod`) is not a secret, and scrubbing it would rewrite every occurrence of
 * that text in a vendor's message.
 */
export const MIN_SCRUBBED_HEADER_CHARS = 8;

/**
 * The client's own headers, then each extra one whose name the client does
 * not already use (compared without case) and that is not `Authorization`.
 */
export function requestHeaders(
   own: Record<string, string>,
   extra: Record<string, string>,
): Record<string, string> {
   const out: Record<string, string> = {
      "Content-Type": "application/json",
      ...own,
   };
   const taken = new Set(
      [...Object.keys(out), "authorization"].map((name) => name.toLowerCase()),
   );
   for (const [name, value] of Object.entries(extra)) {
      if (!taken.has(name.toLowerCase())) out[name] = value;
   }
   return out;
}

/** The URL without its query string, so a key in a query never reaches a log. */
function safeUrl(url: string): string {
   return url.split("?")[0];
}

/**
 * POST a JSON body once and return the parsed JSON reply. Failures become an
 * {@link HttpRequestError} carrying whether a retry can help. Auth failures
 * drop the vendor's body entirely (it often reflects the credential) and the
 * rest has any literal occurrence of a secret scrubbed, then is cut to 200
 * characters.
 */
export async function postJson(input: PostJsonArgs): Promise<unknown> {
   const extra = input.extraHeaders ?? {};
   const args = {
      ...input,
      secrets: [
         ...input.secrets,
         ...Object.values(extra).filter(
            (value) => value.length >= MIN_SCRUBBED_HEADER_CHARS,
         ),
      ],
   };
   const where = safeUrl(args.url);
   let response: Response;
   try {
      response = await args.fetchFn(args.url, {
         method: "POST",
         headers: requestHeaders(args.headers, extra),
         body: JSON.stringify(args.body),
         signal: args.signal,
      });
   } catch (error) {
      const name = (error as Error)?.name;
      if (name === "TimeoutError") {
         throw new HttpRequestError(
            `${args.what} to ${where} failed: timed out after ${args.timeoutMs}ms`,
            undefined,
            true,
            undefined,
            `${args.what} failed: timed out after ${args.timeoutMs}ms`,
         );
      }
      if (name === "AbortError") {
         throw new HttpRequestError(
            `${args.what} to ${where} was cancelled`,
            undefined,
            false,
         );
      }
      throw new HttpRequestError(
         `${args.what} to ${where} failed: ${scrub((error as Error).message, args.secrets)}`,
         undefined,
         true,
         undefined,
         `${args.what} failed: the endpoint could not be reached`,
      );
   }

   if (!response.ok) {
      let detail: string;
      let vendorMessage: string;
      if (response.status === 401 || response.status === 403) {
         detail = `authentication failed; check ${args.authHint}`;
         vendorMessage = detail;
      } else {
         const text = await response.text().catch(() => "");
         detail = scrub(text, args.secrets).slice(0, 200);
         vendorMessage =
            args.showVendorMessage === false
               ? "the vendor rejected the request; the server log has its message"
               : vendorErrorMessage(scrub(text, args.secrets));
      }
      throw new HttpRequestError(
         `${args.what} to ${where} failed (${response.status}): ${detail}`,
         response.status,
         isRetryableStatus(response.status),
         parseRetryAfterMs(response.headers.get("retry-after")),
         `${args.what} failed (${response.status}): ${vendorMessage}`,
      );
   }

   // Reading the body can fail after good headers: the timeout fires, or the
   // connection drops. That is the network, so a retry can help. Only text
   // that arrived whole and is not JSON will fail the same way again.
   let text: string;
   try {
      text = await response.text();
   } catch (error) {
      const name = (error as Error)?.name;
      if (name === "AbortError") {
         throw new HttpRequestError(
            `${args.what} to ${where} was cancelled`,
            undefined,
            false,
         );
      }
      const timedOut = name === "TimeoutError";
      throw new HttpRequestError(
         `${args.what} to ${where} failed while reading the reply: ${scrub((error as Error).message, args.secrets)}`,
         undefined,
         true,
         undefined,
         timedOut
            ? `${args.what} failed: timed out after ${args.timeoutMs}ms`
            : `${args.what} failed: the connection dropped while reading the reply`,
      );
   }
   try {
      return JSON.parse(text);
   } catch {
      throw new HttpRequestError(
         `${args.what} to ${where} returned a body that is not JSON`,
         response.status,
         false,
         undefined,
         `${args.what} failed: the reply is not JSON`,
      );
   }
}

/**
 * The vendor's own error message from an error body: `error.message`, `error`
 * as a string, or `message`, cut to 200 characters. A body that is not JSON is
 * what a vendor that does not answer in JSON said, so it is shown as text, also
 * cut. Nothing else of the body is passed on.
 */
function vendorErrorMessage(body: string): string {
   const none = "the vendor gave no error message";
   try {
      const parsed = JSON.parse(body) as {
         error?: { message?: unknown } | string;
         message?: unknown;
      } | null;
      const found =
         typeof parsed?.error === "string"
            ? parsed.error
            : (parsed?.error?.message ?? parsed?.message);
      return typeof found === "string" && found.trim() !== ""
         ? found.trim().slice(0, 200)
         : none;
   } catch {
      const text = body.trim().slice(0, 200);
      return text === "" ? none : text;
   }
}

function scrub(text: string, secrets: (string | undefined)[]): string {
   let out = text;
   for (const secret of secrets) {
      if (secret) out = out.split(secret).join("[REDACTED]");
   }
   return out;
}

/**
 * The metrics failure reason for an error from a provider call: an HTTP
 * status maps to its class, a failure with no status is a timeout when a
 * retry could help, and anything that is not an HttpRequestError is a reply
 * that could not be used.
 */
export function httpFailureReason(error: unknown): LlmFailureReason {
   if (error instanceof HttpRequestError) {
      if (error.status === undefined) {
         return error.retryable ? "timeout" : "other";
      }
      if (error.status === 401 || error.status === 403) return "auth";
      if (error.status === 429) return "rate_limited";
      if (error.status >= 500) return "server_error";
      return "client_error";
   }
   return "invalid_response";
}
