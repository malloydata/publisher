// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every text that leaves the server is redacted at its boundary by the one
 * redactor: an HTTP error body, an MCP error answer, a log line, check mode's
 * output. Each surface is driven with every credential form a driver can
 * echo, and with a message that carries none.
 */

import { MalloyError } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { Writable } from "stream";
import winston from "winston";
import { formatFinding, githubAnnotation } from "./check";
import { checkErrorLine, githubErrorCommand } from "./check_signals";
import {
   BadRequestError,
   ERROR_CLASSES_FOR_TESTS,
   internalErrorToHttpError,
   logInternalFailure,
   ModelCompilationError,
} from "./errors";
import { guardedEntries, logger, publisherLogFormat } from "./logger";
import { classifyToolError } from "./mcp/handler_utils";
import { jsonResource, jsonToolError } from "./mcp/tool_response";

/** Each form a credential takes in driver text, and the secret in it. */
const FORMS: [string, string, string][] = [
   ["a libpq password", "host=h password=hunter2 dbname=d", "hunter2"],
   ["a Postgres URL", "postgres://u:hunter2@db.internal:5432/d", "hunter2"],
   [
      "a Snowflake key passphrase",
      "private_key_passphrase=hunter2 account=a",
      "hunter2",
   ],
   [
      "a PEM key",
      "could not parse key: -----BEGIN RSA PRIVATE KEY-----\nMIIEhunter2\n-----END RSA PRIVATE KEY-----",
      "MIIEhunter2",
   ],
   ["a bearer token", "Authorization: Bearer hunter2tok", "hunter2tok"],
   [
      "a bare JWT",
      "proxy refused token eyJhbGciOi.eyJzdWIiOiJ4.hunter2sig",
      "hunter2sig",
   ],
   [
      "a CREATE SECRET value",
      "CREATE SECRET s (TYPE s3, KEY_ID 'AKIAX', SECRET 'hunter2')",
      "hunter2",
   ],
];

const PLAIN = "Field 'revenu' not found in source 'orders'";

function httpBody(error: Error): string {
   return JSON.stringify(internalErrorToHttpError(error, { log: false }).json);
}

function mcpAnswer(error: Error): string {
   return JSON.stringify(
      jsonToolError(
         "malloy://x",
         classifyToolError("executeQuery", "e/p", error),
      ),
   );
}

/** A logger with the server's format in one mode, writing to `lines`. */
function capture(json: boolean): { log: winston.Logger; text: () => string } {
   const lines: string[] = [];
   const log = guardedEntries(
      winston.createLogger({
         level: "debug",
         format: publisherLogFormat(json),
         transports: [
            new winston.transports.Stream({
               stream: new Writable({
                  write(chunk, _encoding, done) {
                     lines.push(String(chunk));
                     done();
                  },
               }),
            }),
         ],
      }),
   );
   return { log, text: () => lines.join("\n") };
}

const SURFACES: [string, (text: string) => string][] = [
   ["a query 400", (t) => httpBody(new BadRequestError(`Query failed: ${t}`))],
   ["a Malloy error body", (t) => httpBody(new MalloyError(t))],
   [
      "a compile (load) error body",
      (t) => httpBody(new ModelCompilationError({ message: t })),
   ],
   ["an MCP error", (t) => mcpAnswer(new BadRequestError(t))],
   ["an MCP internal error", (t) => mcpAnswer(new Error(t))],
   [
      "an MCP compile diagnostic",
      (t) =>
         JSON.stringify(
            jsonResource(
               "malloy://x",
               { problems: [{ message: t }] },
               { isError: true, text: t },
            ),
         ),
   ],
   [
      "a log line (readable)",
      (t) => {
         const { log, text } = capture(false);
         log.warn(`load failed: ${t}`, { error: new Error(t), detail: t });
         return text();
      },
   ],
   [
      "a log line (JSON)",
      (t) => {
         const { log, text } = capture(true);
         log.warn(`load failed: ${t}`, { error: new Error(t), detail: t });
         return text();
      },
   ],
   [
      "check mode's finding",
      (t) =>
         formatFinding({ severity: "error", message: t }) +
         githubAnnotation({ severity: "error", message: t }),
   ],
   [
      "check mode's error line",
      (t) => checkErrorLine(t) + githubErrorCommand(t),
   ],
];

describe("each surface masks every credential form", () => {
   for (const [surface, render] of SURFACES) {
      for (const [form, text, secret] of FORMS) {
         it(`${surface}: ${form}`, () => {
            expect(render(text)).not.toContain(secret);
         });
      }
      it(`${surface}: leaves a message with no credential as it was`, () => {
         expect(render(PLAIN)).toContain(PLAIN);
      });
   }
});

describe("a log line keeps a URL's host and path, never its credentials", () => {
   const URL =
      "https://u:pw1secret@store.example.com/bucket/x.parquet?sv=2024&sig=abc9secret&X-Amz-Credential=AKIA2secret&api_key=k3secret";
   for (const json of [false, true]) {
      it(json ? "JSON" : "readable", () => {
         const { log, text } = capture(json);
         log.warn(`read failed: ${URL}`, { url: URL });
         const out = text();
         expect(out).toContain("store.example.com/bucket/x.parquet");
         for (const secret of [
            "pw1secret",
            "abc9secret",
            "AKIA2secret",
            "k3secret",
         ]) {
            expect(out).not.toContain(secret);
         }
      });
   }

   it("in logInternalFailure", () => {
      const lines: unknown[] = [];
      const original = logger.error;
      logger.error = ((summary: string, meta: unknown) => {
         lines.push(summary, meta);
         return logger;
      }) as typeof logger.error;
      try {
         logInternalFailure("failed", new Error(`read failed: ${URL}`));
      } finally {
         logger.error = original;
      }
      const out = JSON.stringify(lines);
      expect(out).toContain("store.example.com/bucket/x.parquet");
      expect(out).not.toContain("pw1secret");
      expect(out).not.toContain("abc9secret");
   });
});

describe("no error path bypasses the boundary", () => {
   const SECRET = "postgres://u:hunter2@h/d password=hunter2";

   it("every error kind's HTTP body and MCP answer is redacted", () => {
      let checked = 0;
      for (const ErrorClass of Object.values(ERROR_CLASSES_FOR_TESTS)) {
         // No constructor: whatever a row reads from the error, its message
         // carries the secret.
         const error = Object.create(ErrorClass.prototype) as Error;
         Object.defineProperty(error, "message", { value: SECRET });
         let body: string;
         let answer: string;
         try {
            body = httpBody(error);
            answer = mcpAnswer(error);
         } catch {
            continue; // A row that needs constructor state.
         }
         checked++;
         expect(body).not.toContain("hunter2");
         expect(answer).not.toContain("hunter2");
      }
      expect(checked).toBeGreaterThan(
         Object.keys(ERROR_CLASSES_FOR_TESTS).length / 2,
      );
   });

   it("only the redaction module's specs reach its passes", () => {
      const src = __dirname;
      const offenders: string[] = [];
      const walk = (dir: string): void => {
         for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
            const full = path.join(dir, entry.name);
            if (entry.isDirectory()) {
               if (entry.name !== "node_modules") walk(full);
               continue;
            }
            if (!/\.ts$/.test(entry.name) || /\.spec\.ts$/.test(entry.name)) {
               continue;
            }
            if (full === path.join(src, "redaction.ts")) continue;
            const text = fs.readFileSync(full, "utf8");
            if (/REDACTION_PASSES_FOR_TESTS/.test(text)) offenders.push(full);
         }
      };
      walk(src);
      expect(offenders).toEqual([]);
   });
});
