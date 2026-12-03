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
 *      "headers": { "x-example-header": "example-value" } }
 *
 * or, when there is no key for now, `{ "apiKey": null, "reason": "rotating" }`.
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

/** What the file holds, once it parsed and has the right shape. */
export interface CredentialFileContent {
   /**
    * The key; null means "no key for now"; undefined means the file names
    * none, so the configured key (if any) is used.
    */
   apiKey: string | null | undefined;
   /**
    * Why there is no key, when `apiKey` is null: the operator's words. A
    * search reports it in a warning, never as a `retrieval_reason`.
    */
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

/** Called after a file's content changes, once per change. */
type ChangeListener = (file: string) => void;
const listeners = new Set<ChangeListener>();

/**
 * Call `listener` whenever a read finds that a credential file says something
 * new: it gained or lost a key, or became unusable. A read happens at each
 * provider call and each status check, so this is where a key that arrives
 * is first noticed. Adding one twice adds it once.
 */
export function onCredentialFileChange(listener: ChangeListener): void {
   listeners.add(listener);
}

export function offCredentialFileChange(listener: ChangeListener): void {
   listeners.delete(listener);
}

/** Listeners already running, so a listener that reads a file again does not re-enter. */
let notifying = false;

function notifyChange(file: string): void {
   if (notifying) return;
   notifying = true;
   try {
      for (const listener of listeners) {
         try {
            listener(file);
         } catch (error) {
            logger.warn("[retrieval] A credential file listener failed", {
               credentialFile: file,
               error: error instanceof Error ? error.message : String(error),
            });
         }
      }
   } finally {
      notifying = false;
   }
}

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
      // Headers are named by position, never quoted: a name that fails the
      // check may be a pasted "Authorization: Bearer sk-..." line.
      let position = 0;
      for (const [name, value] of Object.entries(obj.headers)) {
         position++;
         if (!HEADER_NAME.test(name)) {
            return invalid(`header ${position} has an invalid name`);
         }
         if (typeof value !== "string" || !HEADER_VALUE.test(value)) {
            return invalid(
               `the value of header ${position} is not a string on one line`,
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
   cache.set(file, { signature, read, logged: summary });
   if (summary !== cached?.logged) {
      logChange(file, label, read);
      // After the cache is set, so a listener that reads the file gets this.
      notifyChange(file);
   }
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
   return { state: "live", apiKey: key, baseUrl, headers };
}

/**
 * Thrown by a provider call that found no key in its credential file, before
 * anything is sent. Not an HTTP failure, so it is never retried, and a caller
 * that keeps a provider cool-down must not start one for it. Its message
 * names the setting, never the file's content.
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
 * The {@link NoCredentialError} that `error` is or wraps, if any. A provider
 * that refused a key (401, 403) is not one: that is a provider error, since
 * the key may be wrong, or the model or region not permitted.
 */
export function noCredentialIn(error: unknown): NoCredentialError | undefined {
   for (let e = error, depth = 0; e && depth < 8; depth++) {
      if (e instanceof NoCredentialError) return e;
      e = (e as { cause?: unknown }).cause;
   }
   return undefined;
}

/** Test seam: forget every file read, so the next read parses again. */
export function _clearCredentialFileCacheForTests(): void {
   cache.clear();
   listeners.clear();
}
