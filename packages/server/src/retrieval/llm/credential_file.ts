// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A provider credential read from a JSON file at call time
 * (`retrieval.embedding.credentialFile`, `retrieval.llm.credentialFile`), so
 * a key that arrives after startup, or rotates, reaches the next call without
 * a restart. The file:
 *
 *    { "baseUrl": "https://gateway.example.com/v1",
 *      "apiKey": "sk-...",
 *      "headers": { "x-example-tag": "a" } }
 *
 * or, when there is no key for now, `{ "apiKey": null, "reason": "turn-ended" }`.
 * Unknown fields are ignored. The writer replaces the file atomically (write a
 * temporary file, then rename it over this one).
 *
 * Every read stats the file and parses it again only when its modification
 * time, size or inode changed since the last parse. A file that is missing,
 * unreadable, not JSON or not of this shape is "no credential". Each change of
 * what the file says is logged once, by its path and what is wrong with it,
 * never with its content.
 */

import fs from "fs";

import { logger } from "../../logger";
import { HttpRequestError } from "../../service/http_retry";

/** What the file holds, once it parsed and has the right shape. */
export interface CredentialFileContent {
   /**
    * The key; null means "no key for now"; undefined means the file names
    * none, so the configured key (if any) is used.
    */
   apiKey: string | null | undefined;
   /** Why there is no key, when `apiKey` is null. Passed on as given. */
   reason?: string;
   /** Wins over the configured base URL. No trailing slash. */
   baseUrl?: string;
   /** Sent on every request, after the client's own (which they never replace). */
   headers: Record<string, string>;
}

/** Why a file gave no content. */
export type CredentialFileProblem =
   | "missing"
   | "unreadable"
   | "not-json"
   | "invalid";

export type CredentialFileRead =
   | { ok: true; content: CredentialFileContent }
   | { ok: false; problem: CredentialFileProblem; detail: string };

/**
 * What a provider call may use. `live` carries what to send; `withheld` is the
 * file's `apiKey: null` with a reason; `none` is no key at all, or a file
 * that could not be read.
 */
export type CredentialStatus =
   | {
        state: "live";
        /**
         * The file's stat (modification time, size, inode) this came from. It
         * changes whenever the file is replaced, so a key the provider refused
         * is not tried again until the file changes.
         */
        version: string;
        apiKey: string | undefined;
        baseUrl: string | undefined;
        headers: Record<string, string>;
     }
   | { state: "withheld"; reason: string }
   | { state: "none"; problem: CredentialFileProblem | "no-key" };

interface Cached {
   /** The stat the parse was made from; "missing" when the stat failed. */
   signature: string;
   read: CredentialFileRead;
   /** What was last logged about this file, so each change logs once. */
   logged: string;
}

const cache = new Map<string, Cached>();

function signatureOf(stat: fs.Stats): string {
   return `${stat.mtimeMs}:${stat.size}:${stat.ino}`;
}

/** A header name as HTTP allows one (a token), and a value with no line break. */
const HEADER_NAME = /^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/;
const HEADER_VALUE = /^[^\r\n\0]*$/;

/**
 * The file's content, or what is wrong with it. Never quotes the file: a
 * parser's message can carry a fragment of the text, and the text is the key.
 */
export function parseCredentialFile(text: string): CredentialFileRead {
   let parsed: unknown;
   try {
      parsed = JSON.parse(text);
   } catch {
      return { ok: false, problem: "not-json", detail: "it is not valid JSON" };
   }
   const invalid = (detail: string): CredentialFileRead => ({
      ok: false,
      problem: "invalid",
      detail,
   });
   if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
      return invalid("it is not a JSON object");
   }
   const obj = parsed as Record<string, unknown>;
   let apiKey: string | null | undefined;
   if (obj.apiKey === undefined) apiKey = undefined;
   else if (obj.apiKey === null || obj.apiKey === "") apiKey = null;
   else if (typeof obj.apiKey === "string") apiKey = obj.apiKey;
   else return invalid('"apiKey" is not a string or null');
   if (obj.reason !== undefined && typeof obj.reason !== "string") {
      return invalid('"reason" is not a string');
   }
   let baseUrl: string | undefined;
   if (obj.baseUrl !== undefined && obj.baseUrl !== null) {
      if (typeof obj.baseUrl !== "string") {
         return invalid('"baseUrl" is not a string');
      }
      try {
         new URL(obj.baseUrl);
      } catch {
         return invalid('"baseUrl" is not a URL');
      }
      baseUrl = obj.baseUrl.replace(/\/+$/, "");
   }
   const headers: Record<string, string> = {};
   if (obj.headers !== undefined && obj.headers !== null) {
      if (typeof obj.headers !== "object" || Array.isArray(obj.headers)) {
         return invalid('"headers" is not an object');
      }
      for (const [name, value] of Object.entries(obj.headers)) {
         // The name is the operator's, not a secret; the value may be one.
         if (!HEADER_NAME.test(name)) {
            return invalid(`header "${name}" is not a valid header name`);
         }
         if (typeof value !== "string" || !HEADER_VALUE.test(value)) {
            return invalid(
               `the value of header "${name}" is not a string on one line`,
            );
         }
         headers[name] = value;
      }
   }
   return {
      ok: true,
      content: {
         apiKey,
         ...(typeof obj.reason === "string" && obj.reason !== ""
            ? { reason: obj.reason }
            : {}),
         ...(baseUrl ? { baseUrl } : {}),
         headers,
      },
   };
}

/**
 * Read `file`, from the cache when its stat is unchanged. Logs once per
 * change: a file that cannot be used, and a file that gains or loses a key.
 */
export function readCredentialFile(
   file: string,
   label: string,
): CredentialFileRead {
   let signature: string;
   let stat: fs.Stats | undefined;
   try {
      stat = fs.statSync(file);
      signature = signatureOf(stat);
   } catch {
      signature = "missing";
   }
   const cached = cache.get(file);
   if (cached && cached.signature === signature) return cached.read;
   let read: CredentialFileRead;
   if (!stat) {
      read = {
         ok: false,
         problem: "missing",
         detail: "the file does not exist or cannot be seen",
      };
   } else {
      try {
         read = parseCredentialFile(fs.readFileSync(file, "utf8"));
      } catch (error) {
         const code = (error as NodeJS.ErrnoException)?.code;
         read = {
            ok: false,
            problem: "unreadable",
            detail: `it could not be read${code ? ` (${code})` : ""}`,
         };
      }
   }
   const summary = summaryOf(read);
   if (summary !== cached?.logged) logChange(file, label, read);
   cache.set(file, { signature, read, logged: summary });
   return read;
}

/** What a log line says about a read: never the key, a header value or the base URL. */
function summaryOf(read: CredentialFileRead): string {
   if (!read.ok) return `${read.problem}: ${read.detail}`;
   const { apiKey, reason } = read.content;
   if (typeof apiKey === "string") return "key";
   if (apiKey === null) return `no key (${reason ?? "no reason given"})`;
   return "no apiKey field";
}

function logChange(
   file: string,
   label: string,
   read: CredentialFileRead,
): void {
   if (!read.ok) {
      logger.warn(
         `[retrieval] The ${label} credential file cannot be used, so ${label} calls have no key: ${read.detail}`,
         { credentialFile: file, problem: read.problem },
      );
      return;
   }
   const { apiKey, reason } = read.content;
   logger.info(
      typeof apiKey === "string"
         ? `[retrieval] The ${label} credential file holds a key`
         : apiKey === null
           ? `[retrieval] The ${label} credential file holds no key for now`
           : `[retrieval] The ${label} credential file names no key; the configured one is used`,
      {
         credentialFile: file,
         ...(apiKey === null && reason ? { reason } : {}),
         headers: Object.keys(read.content.headers),
      },
   );
}

/**
 * What a call may use, from `file`. `fallbackKey` is the configured key, used
 * when the file names none; `keyless` is a provider that needs no key
 * (Ollama), which is live without one.
 */
export function credentialStatus(
   file: string,
   label: string,
   options: { fallbackKey?: string; keyless?: boolean } = {},
): CredentialStatus {
   const read = readCredentialFile(file, label);
   if (!read.ok) return { state: "none", problem: read.problem };
   const { apiKey, reason, baseUrl, headers } = read.content;
   if (apiKey === null) {
      return reason
         ? { state: "withheld", reason }
         : { state: "none", problem: "no-key" };
   }
   const key = apiKey ?? options.fallbackKey;
   if (!key && !options.keyless) return { state: "none", problem: "no-key" };
   const version = cache.get(file)?.signature ?? "missing";
   return { state: "live", version, apiKey: key, baseUrl, headers };
}

/**
 * Thrown by a provider call that found no key in its credential file. Not an
 * HTTP failure, so it is never retried and never starts a cooldown. Its
 * message names the setting, never the file's content.
 */
export class NoCredentialError extends Error {
   constructor(
      readonly label: string,
      readonly status: Exclude<CredentialStatus, { state: "live" }>,
   ) {
      super(
         status.state === "withheld"
            ? `The ${label} credential file holds no key for now (${status.reason}).`
            : `The ${label} credential file holds no usable key (${status.problem}). Fix: write the key to the file named by retrieval.${label}.credentialFile.`,
      );
      this.name = "NoCredentialError";
   }
}

/**
 * Whether `error`, or an error it wraps, says the provider has no key a call
 * can use: the credential file holds none ({@link NoCredentialError}), or the
 * provider refused the key it holds (HTTP 401 or 403). A gateway that deletes
 * a key before the file is cleared answers 401 in between.
 */
export function isKeyRefusal(error: unknown): boolean {
   for (let e = error, depth = 0; e && depth < 8; depth++) {
      if (e instanceof NoCredentialError) return true;
      if (
         e instanceof HttpRequestError &&
         (e.status === 401 || e.status === 403)
      ) {
         return true;
      }
      e = (e as { cause?: unknown }).cause;
   }
   return false;
}

/** Test seam: forget every file read, so the next read parses again. */
export function _clearCredentialFileCacheForTests(): void {
   cache.clear();
}
