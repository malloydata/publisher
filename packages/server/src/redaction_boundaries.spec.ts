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
import { formatFinding, githubAnnotation } from "./boot/check";
import { checkErrorLine, githubErrorCommand } from "./boot/check_signals";
import {
   BadRequestError,
   ConnectionError,
   ERROR_CLASSES_FOR_TESTS,
   internalErrorToHttpError,
   logInternalFailure,
   ModelCompilationError,
} from "./errors";
import { guardedEntries, logger, publisherLogFormat } from "./logger";
import { classifyToolError } from "./mcp/handler_utils";
import { getMalloyErrorDetails } from "./mcp/error_messages";
import { jsonResource, jsonToolError } from "./mcp/tool_response";
import { DIGEST_SECRET_SETTING, redactSecrets } from "./redaction";
import { withoutSecrets } from "./service/connections/secret_free_digest";
import { textsWithCredential } from "./test_helpers/embedded_credentials";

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
   // An unrecognized error is generalized whole; a caller-safe one keeps its text.
   [
      "an MCP internal error",
      (t) => mcpAnswer(new ConnectionError(t, { callerSafe: true })),
   ],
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

describe("forms masked beyond the original shape passes", () => {
   const CASES: [string, string][] = [
      ["password: hunter2 at login", "hunter2"],
      ["secretAccessKey: AKIAhunter2", "AKIAhunter2"],
      ['{"password": 123456789}', "123456789"],
      ["passphrase=hunter2 for key", "hunter2"],
      ["X-Peaka-Key: hunter2pk", "hunter2pk"],
      ["x-api-key: hunter2ak", "hunter2ak"],
   ];
   for (const [text, secret] of CASES) {
      it(text, () => {
         expect(redactSecrets(text)).not.toContain(secret);
         expect(redactSecrets(text, "operator")).not.toContain(secret);
      });
   }

   it("leaves a diagnosis after a name that reads as prose", () => {
      for (const prose of [
         "Cannot parse privateKey: Unsupported key format",
         "unexpected token: )",
      ]) {
         expect(redactSecrets(prose)).toBe(prose);
      }
   });
});

describe("every credential that a new publish is refused for is masked", () => {
   const secret = "madeUpValue123";
   for (const audience of ["operator", "caller"] as const) {
      it.each(textsWithCredential(secret))(
         `for the ${audience}: %s`,
         (text) => {
            expect(redactSecrets(text, audience)).not.toContain(secret);
         },
      );
   }
});

describe("a caller's text loses storage locations, not every link", () => {
   it("keeps a documentation link, in an MCP suggestion too", () => {
      const docs =
         "See Sources: https://docs.malloydata.dev/documentation/language/source";
      expect(redactSecrets(docs)).toBe(docs);
      const answer = JSON.stringify(
         jsonToolError(
            "malloy://x",
            getMalloyErrorDetails("executeQuery", "e/p", new Error("boom")),
         ),
      );
      expect(answer).toContain("https://docs.malloydata.dev/documentation/");
      expect(answer).not.toContain("<storage path>");
   });

   it("replaces every storage location", () => {
      for (const url of [
         "gs://b/org/x.parquet",
         "s3://b/x.parquet",
         "az://c/x.parquet",
         "abfss://c@acct.dfs.core.windows.net/x",
         "https://storage.googleapis.com/b/org/x.parquet",
         "https://b.s3.us-east-1.amazonaws.com/x.parquet",
         "https://acct.blob.core.windows.net/c/x.parquet",
         "https://files.example.com/x.parquet?X-Amz-Signature=abc",
         "https://files.example.com/x.parquet?sv=2024&sig=abc",
         "https://files.example.com/x.parquet?AWSAccessKeyId=AKIAX&Expires=1&Signature=abc",
      ]) {
         expect(redactSecrets(`read ${url} failed`)).toBe(
            "read <storage path> failed",
         );
      }
   });
});

/**
 * A connection digest is hashed into every stored table's address, so its input
 * masking moves only for a special scheme's userinfo after other than exactly
 * `//` (`https:u:pw@h`, `https:///u:pw@h`), and only where a URL can start, so a path
 * (`/data/ws:2024:q1@v2`) keeps its text: each input's masked form as the digest
 * computes it, the passes added since (a bare JWT, unquoted `:` values, new
 * names) included in the inputs to show they do not apply, and look-alikes with
 * no such opener. A `scheme://` is masked wherever it sits, as it always was.
 */
describe("a digest's input masking is frozen", () => {
   const FROZEN: [string, string][] = [
      ...[
         "https://files.example.com/x.duckdb?Expires=1&Signature=abc",
         "https://h/log?u=https%3A%2F%2Fb%2Fx%3FSignature%3Dabc",
      ].map((kept): [string, string] => [kept, kept]),
      [
         "postgres://u:pw@h:5432/db?sslmode=require",
         "postgres://u:***@h:5432/db?sslmode=require",
      ],
      [
         "postgresql://u@h/db?password=pw&application_name=x",
         "postgresql://u@h/db?password=***",
      ],
      [
         "host=h port=5432 dbname=d user=u password='p w'",
         "host=h port=5432 dbname=d user=u password=***",
      ],
      ["/data/lake.duckdb", "/data/lake.duckdb"],
      ["md:my_db?motherduck_token=abc123", "md:my_db?motherduck_token=***"],
      ["s3://bucket/path/file.parquet", "s3://bucket/path/file.parquet"],
      [
         "https://b.s3.amazonaws.com/x.parquet?X-Amz-Signature=sig&X-Amz-Credential=cred",
         "https://b.s3.amazonaws.com/x.parquet?X-Amz-Signature=***&X-Amz-Credential=***",
      ],
      [
         "https://acct.blob.core.windows.net/c/x?sv=2024&sig=abc&se=2025",
         "https://acct.blob.core.windows.net/c/x?sv=2024&sig=***&se=***",
      ],
      [
         "https://trino.example.com:8443/catalog",
         "https://trino.example.com:8443/catalog",
      ],
      [
         "https://u:pw@trino.example.com/catalog",
         "https://u:***@trino.example.com/catalog",
      ],
      ["https:///u:pw@trino.example.com", "https:///u:***@trino.example.com"],
      ["/data/rows:2024:q1@v2.duckdb", "/data/rows:2024:q1@v2.duckdb"],
      ["/data/ws:2024:q1@v2.duckdb", "/data/ws:2024:q1@v2.duckdb"],
      ["C:\\data\\ws:2024:q1@v2.duckdb", "C:\\data\\ws:2024:q1@v2.duckdb"],
      ["/proxy/https:/u:pw@h", "/proxy/https:/u:pw@h"],
      ["server=https:u:pw@h", "server=https:u:***@h"],
      ["\u0001https:u:pw@h", "\u0001https:u:***@h"],
      ["\u001fhttps:///u:pw@h", "\u001fhttps:///u:***@h"],
      ['{"server":"https:///u:pw@h"}', '{"server":"https:///u:***@h"}'],
      ["jdbc:mysql://u:pw@h", "jdbc:mysql://u:***@h"],
      ["jdbc:trino:https://u:pw@h", "jdbc:trino:https://u:***@h"],
      ["pkg:s3://u:pw@h/x", "pkg:s3://u:***@h/x"],
      ["x:https://u:pw@h", "x:https://u:***@h"],
      ["file:u:pw@h", "file:u:pw@h"],
      ["sftp:u:pw@h", "sftp:u:pw@h"],
      [
         '{"privateKey":"-----BEGIN PRIVATE KEY-----\\nAAA\\n-----END PRIVATE KEY-----"}',
         '{"privateKey":***}',
      ],
      ["Authorization: Bearer abc.def", "Authorization: ***"],
      ["api_key=k1;token=t1;secret=s1", "api_key=***;token=***;secret=***"],
      [
         "CREATE SECRET s (TYPE s3, KEY_ID 'a', SECRET 'b')",
         "CREATE SECRET s (TYPE s3, KEY_ID '***', SECRET '***')",
      ],
      [
         "https://h/eyJhbGciOi.eyJzdWIiOiJ4.sig/db",
         "https://h/eyJhbGciOi.eyJzdWIiOiJ4.sig/db",
      ],
      ["pass=p1 passphrase=p2 cookie=c1", "pass=p1 passphrase=p2 cookie=c1"],
      [
         "password: x secretAccessKey: y X-Peaka-Key: z",
         "password: x secretAccessKey: y X-Peaka-Key: z",
      ],
      ['{"password": 12345}', '{"password": 12345}'],
   ];
   for (const [input, masked] of FROZEN) {
      it(input, () => {
         expect(withoutSecrets(input)).toBe(masked);
      });
   }
});

describe("the digest's setting-name pattern is frozen", () => {
   /** The pattern as digests were first computed with it. */
   const FIRST =
      /pass(word)?|pwd|secret|token|credential|connection_?string|sas|(^|[_.])(api_?)?key(_?id)?([_.]|$)/i;
   const NAMES = [
      "password",
      "PASSWORD",
      "db_pass",
      "passwd",
      "pwd",
      "aws_secret",
      "secret_access_key",
      "sessiontoken",
      "credential_chain",
      "connection_string",
      "connectionstring",
      "connection__string",
      "sas",
      "sasurl",
      "key",
      "key_id",
      "keyid",
      "api_key",
      "apikey_id",
      "aws.key",
      "s3_key_id",
      "monkey",
      "keyboard",
      "application_name",
      "sslmode",
      "statement_timeout",
      "search_path",
      "user",
      "host",
      "options",
      "cookie",
      "passphrase",
      "authorization",
      "x_api_key",
   ];
   for (const name of NAMES) {
      it(name, () => {
         expect(DIGEST_SECRET_SETTING.test(name)).toBe(FIRST.test(name));
      });
   }
});
