// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { REDACTION_PASSES_FOR_TESTS } from "./redaction";

const { DIGEST_URL_OPENER, redactConnectionSecretShapes, redactPgSecrets } =
   REDACTION_PASSES_FOR_TESTS;

describe("redactPgSecrets", () => {
   it("redacts a quoted password carrying a space and an escaped quote", () => {
      expect(
         redactPgSecrets("host=h password='p w\\'x\\\\y' sslmode=require"),
      ).toBe("host=h password=*** sslmode=require");
   });
   it("redacts bare password values", () => {
      expect(redactPgSecrets("host=h password=hunter2 dbname=d")).toBe(
         "host=h password=*** dbname=d",
      );
   });

   it("redacts single-quoted password values", () => {
      expect(redactPgSecrets("host=h password='s3 cret' dbname=d")).toBe(
         "host=h password=*** dbname=d",
      );
   });

   it("leaves non-secret content alone", () => {
      expect(redactPgSecrets("user=alice dbname=billing")).toBe(
         "user=alice dbname=billing",
      );
   });

   it("redacts the password in a URL-form connection string", () => {
      expect(redactPgSecrets("postgres://user:pass@host/db")).toBe(
         "postgres://user:***@host/db",
      );
   });

   it("preserves port and query string around a URI password", () => {
      expect(redactPgSecrets("postgresql://u:p@h:5432/d?sslmode=require")).toBe(
         "postgresql://u:***@h:5432/d?sslmode=require",
      );
   });

   it("redacts a percent-encoded password whole", () => {
      expect(redactPgSecrets("postgres://u:p%40ss@h/d")).toBe(
         "postgres://u:***@h/d",
      );
   });

   it("redacts a literal @ in the password up to the last @", () => {
      expect(redactPgSecrets("postgres://u:p@ss@h/d")).toBe(
         "postgres://u:***@h/d",
      );
   });

   it("redacts a password containing colons whole", () => {
      expect(redactPgSecrets("postgres://u:pa:ss@h/d")).toBe(
         "postgres://u:***@h/d",
      );
   });

   it("redacts a raw slash in a pg password via the mop-up pass", () => {
      expect(redactPgSecrets("postgres://u:pa/ss@h/d")).toBe(
         "postgres://u:***@h/d",
      );
   });

   // Documents the accepted residual: with BOTH a raw `@` and a later raw `/`
   // in one password (doubly invalid per RFC 3986), pass 1 redacts through
   // the first `@` and its inserted `***@` satisfies the mop-up's first-`@`
   // before the raw `/`, so the password tail after the raw `@` survives.
   it("keeps the post-@ tail of a password with both a raw @ and a raw /", () => {
      expect(redactPgSecrets("postgres://u:p@a/b@h/d")).toBe(
         "postgres://u:***@a/b@h/d",
      );
   });

   it("redacts the password when the username is empty", () => {
      expect(redactPgSecrets("postgres://:secret@h/d")).toBe(
         "postgres://:***@h/d",
      );
   });

   it("leaves IPv6 hosts intact", () => {
      expect(redactPgSecrets("postgres://u:p@[::1]:5432/d")).toBe(
         "postgres://u:***@[::1]:5432/d",
      );
   });

   it("does not redact a username-only userinfo", () => {
      expect(redactPgSecrets("postgres://user@host/db")).toBe(
         "postgres://user@host/db",
      );
   });

   it("leaves URIs without userinfo alone", () => {
      expect(redactPgSecrets("postgres://host/db")).toBe("postgres://host/db");
      expect(redactPgSecrets("postgres://host:5432/db")).toBe(
         "postgres://host:5432/db",
      );
   });

   it("does not mangle a passwordless URI with :...@ in its query", () => {
      expect(redactPgSecrets("postgres://h?options=endpoint:foo@bar")).toBe(
         "postgres://h?options=endpoint:foo@bar",
      );
      expect(redactPgSecrets("postgres://h/d?x=a@b")).toBe(
         "postgres://h/d?x=a@b",
      );
   });

   it("leaves email addresses in prose alone", () => {
      expect(redactPgSecrets("contact admin@example.com for help")).toBe(
         "contact admin@example.com for help",
      );
   });

   it("does not mangle https URLs with @ in the path", () => {
      expect(
         redactPgSecrets("fetched https://github.com:443/@scope/pkg ok"),
      ).toBe("fetched https://github.com:443/@scope/pkg ok");
   });

   it("redacts every URI in a message independently", () => {
      expect(
         redactPgSecrets(
            "tried postgres://u1:p1@h1/d1 then postgres://u2:p2@h2/d2",
         ),
      ).toBe("tried postgres://u1:***@h1/d1 then postgres://u2:***@h2/d2");
   });

   it("keeps comma-joined URIs in one token separate", () => {
      expect(
         redactPgSecrets(
            "candidates: postgres://u1:p1@h1/d1,postgres://u2:p2@h2/d2",
         ),
      ).toBe("candidates: postgres://u1:***@h1/d1,postgres://u2:***@h2/d2");
   });

   it("leaves trailing sentence punctuation alone", () => {
      expect(redactPgSecrets("could not connect to postgres://u:p@h/d.")).toBe(
         "could not connect to postgres://u:***@h/d.",
      );
   });

   it("handles keyword and URI forms in one message", () => {
      expect(
         redactPgSecrets(
            "attach failed: host=h password=x and fallback postgres://u:p@h2/d",
         ),
      ).toBe(
         "attach failed: host=h password=*** and fallback postgres://u:***@h2/d",
      );
   });

   it("keeps the URI intact when a password contains 'password='", () => {
      // URI passes run before the keyword pass; keyword-first would eat
      // the @host/db tail via \S+.
      expect(redactPgSecrets("postgres://u:password=abc@h/d")).toBe(
         "postgres://u:***@h/d",
      );
   });

   it("over-redacts rather than leaks a ?password= query parameter", () => {
      // Pre-existing keyword-pass behavior: \S+ eats through &sslmode=...
      // Over-redaction, never a leak.
      expect(
         redactPgSecrets("postgres://h/d?password=abc&sslmode=require"),
      ).toBe("postgres://h/d?password=***");
   });

   it("matches uppercase schemes", () => {
      expect(redactPgSecrets("POSTGRES://U:Secret@H/D")).toBe(
         "POSTGRES://U:***@H/D",
      );
   });

   it("redacts non-pg scheme userinfo passwords too", () => {
      expect(redactPgSecrets("amqp://guest:guest@rabbit:5672/vhost")).toBe(
         "amqp://guest:***@rabbit:5672/vhost",
      );
   });

   it("redacts an Azure user@servername username form", () => {
      // Azure single-server usernames carry a literal @ (user@servername);
      // userinfo splits at the LAST @, so the password after the first : is
      // redacted while the @-bearing username stays intact.
      expect(
         redactPgSecrets(
            "postgres://myadmin@myserver:Zx7SeCReT9q@myserver.postgres.database.azure.com:5432/db",
         ),
      ).toBe(
         "postgres://myadmin@myserver:***@myserver.postgres.database.azure.com:5432/db",
      );
   });

   it("redacts an @-in-username form whose password also contains @", () => {
      expect(redactPgSecrets("postgres://myadmin@srv:p@ss@host/db")).toBe(
         "postgres://myadmin@srv:***@host/db",
      );
   });

   it("redacts an @-in-username form with a raw / in the password", () => {
      expect(redactPgSecrets("postgresql://u@srv:sec/ret@h/d")).toBe(
         "postgresql://u@srv:***@h/d",
      );
   });

   it("redacts a scheme abutting a word char", () => {
      // No leading anchor on the scheme, so a scheme glued to a preceding
      // word char (an invalid-scheme prefix, or a stray digit) still redacts.
      expect(redactPgSecrets("x_postgres://u:secretpw@h/d")).toBe(
         "x_postgres://u:***@h/d",
      );
      expect(redactPgSecrets("3postgres://u:secretpw@h/d")).toBe(
         "3postgres://u:***@h/d",
      );
   });

   it("never reveals a secret when re-applied (monotonic)", () => {
      // redactPgSecrets is not strictly idempotent in general (re-applying
      // can redact further, e.g. an unquoted *** left by the keyword pass),
      // but re-application must never turn a redacted secret back into
      // cleartext.
      const input = "postgres://u:p@ss@h/d and host=h password=hunter2";
      const once = redactPgSecrets(input);
      const twice = redactPgSecrets(once);
      expect(once).not.toContain("hunter2");
      expect(twice).not.toContain("hunter2");
      expect(twice).not.toContain("p@ss");
   });

   it("redacts the DSN inside a real DuckDB attach error message", () => {
      // Shape observed from DuckDB's postgres extension: the full DSN is
      // echoed verbatim inside the IO Error text.
      const msg =
         'IO Error: Unable to connect to Postgres at "postgres://alice:supersecretpw@127.0.0.1:5432/mydb": connection to server at "127.0.0.1", port 5432 failed: Connection refused';
      const redacted = redactPgSecrets(msg);
      expect(redacted).toContain("postgres://alice:***@127.0.0.1:5432/mydb");
      expect(redacted).not.toContain("supersecretpw");
   });

   it.each([
      // The scheme starts at the first letter of the scheme-character run.
      ["1+a://u:p@h", "1+a://u:***@h"],
      // A run with no letter is no scheme.
      ["1+.://u:p@h", "1+.://u:p@h"],
      // A password holds at least one character before its `@`.
      ["postgres://u:@h/d", "postgres://u:@h/d"],
      ["postgres://u:@@h/d", "postgres://u:***@h/d"],
      // A match ends at its `@`, and the next URI starts after it.
      ["a://u:p@b://v:q@h", "a://u:***@b://v:***@h"],
      // The pg pass runs to the first `@`, across `/` and into a later URI.
      ["postgres://u:a/postgres://v:b@h", "postgres://u:***@h"],
      // ...but never across whitespace.
      [
         "postgres://u:a/b postgres://v:c/d@h",
         "postgres://u:a/b postgres://v:***@h",
      ],
      ["Postgresql://u:x/y@h", "Postgresql://u:***@h"],
      ["xpostgresql://u:x/y@h", "xpostgresql://u:***@h"],
   ])("redacts %p as %p", (input, expected) => {
      expect(redactPgSecrets(input)).toBe(expected);
   });

   // Each input made the regex form of a URI pass quadratic. The sizes are
   // chosen so the quadratic form takes seconds even on a fast machine, while a
   // linear scan takes a few milliseconds: the 500ms bound then sits orders of
   // magnitude from both, so a slow machine stays green and a quadratic
   // implementation fails on any machine.
   it.each([
      ["a run of letters", "a".repeat(200_000)],
      [
         "a run of letters after an empty password",
         "a://:" + "a".repeat(200_000),
      ],
      ["many pg URIs with no @", "postgres://:".repeat(40_000)],
   ])("redacts %s in linear time", (_name, input) => {
      const started = performance.now();
      const out = redactPgSecrets(input);
      expect(performance.now() - started).toBeLessThan(500);
      expect(out).toBe(input);
   });

   // The regex form is the specification the scanners implement. It is
   // quadratic on long input, so it is exercised here on short strings drawn
   // from the characters each pass branches on, once per opener.
   const OPENERS: [string, string, RegExp | undefined][] = [
      ["output", String.raw`(?<![a-z0-9+.-])`, undefined],
      ["digest", String.raw`(?<=^|[\s\x00-\x20"'=(<[,;])`, DIGEST_URL_OPENER],
   ];
   it.each(OPENERS)(
      "matches the regular-expression form of each URI pass, for the %s opener",
      (_mode, startGuard, urlOpener) => {
         const regexForm = (s: string) =>
            s
               .replace(
                  new RegExp(
                     String.raw`((?:${startGuard}(?:https?|wss?|ftp):[/\\]*|[a-z][a-z0-9+.-]*:\/\/)[^:/?#\s]*):([^/\s]+)@`,
                     "gi",
                  ),
                  "$1:***@",
               )
               .replace(
                  /((?:postgres|postgresql):\/\/[^:/?#\s]*):([^@\s]+)@/gi,
                  "$1:***@",
               )
               .replace(
                  /password=('(?:\\.|[^'\\])*'|"[^"]*"|\S+)/gi,
                  "password=***",
               );
         const pieces = [
            "postgres",
            "postgresql",
            "POSTGRES",
            "postgres://",
            "a://",
            "https:",
            "HTTP:",
            "ftp:",
            "ws:",
            "wss:",
            "\\",
            '"',
            "\u0001",
            "=",
            ",",
            "(",
            "u:p@",
            "://",
            ":",
            "/",
            "@",
            "?",
            "#",
            " ",
            "\n",
            "\u00a0",
            "a",
            "Z",
            "1",
            "+",
            ".",
            "-",
            "_",
            "password=",
            "'",
            "\u212a",
         ];
         // A fixed-seed generator, so a failure reproduces.
         let seed = 1;
         const next = () => {
            seed = (seed * 1103515245 + 12345) & 0x7fffffff;
            return seed / 0x80000000;
         };
         const mismatches: string[] = [];
         let redacted = 0;
         for (let i = 0; i < 20_000; i++) {
            let s = "";
            const length = 1 + Math.floor(next() * 16);
            for (let j = 0; j < length; j++) {
               s += pieces[Math.floor(next() * pieces.length)];
            }
            const expected = regexForm(s);
            if (redactPgSecrets(s, urlOpener) !== expected) mismatches.push(s);
            if (expected.includes(":***@")) redacted++;
         }
         expect(mismatches).toEqual([]);
         // The comparison means something only if the URI passes fire often.
         expect(redacted).toBeGreaterThan(1_000);
      },
   );
});

describe("redactConnectionSecretShapes", () => {
   // A connection test is handed the caller's own configuration, and drivers
   // build their failure text by quoting that configuration back. Every case
   // below is a credential the API accepts for some connection type, in the
   // shape a driver or a serializer reports it.
   const SECRET = "s3cret-value-not-a-real-credential";

   it("redacts an SSH private key reported as a PEM block", () => {
      const msg = `tunnel setup failed for -----BEGIN RSA PRIVATE KEY-----\n${SECRET}\n-----END RSA PRIVATE KEY----- while dialing bastion`;
      const redacted = redactConnectionSecretShapes(msg);
      expect(redacted).not.toContain(SECRET);
      // The surrounding prose is what makes the failure diagnosable.
      expect(redacted).toContain("tunnel setup failed");
      expect(redacted).toContain("while dialing bastion");
   });

   it.each([
      ["ODBC Pwd=", `Driver={ODBC};Server=h;Uid=u;Pwd=${SECRET};Database=d`],
      ["ODBC PWD= quoted", `DSN=x;PWD='${SECRET}';`],
      ["ODBC pwd=", `connect failed: pwd=${SECRET} uid=u`],
      ["Bearer token", `401 from https-less proxy: Bearer ${SECRET} rejected`],
      ["Authorization header", `request had Authorization: Bearer ${SECRET}`],
      ["Authorization basic", `"Authorization": "Basic ${SECRET}"`],
      ["private_key_passphrase", `private_key_passphrase=${SECRET}`],
      ["PRIVATE_KEY_PASSPHRASE quoted", `PRIVATE_KEY_PASSPHRASE="${SECRET}"`],
      ["api_key", `api_key=${SECRET}`],
      ["apikey", `apikey='${SECRET}'`],
      ["apiKey JSON", `{"apiKey": "${SECRET}"}`],
      ["API-KEY", `API-KEY=${SECRET}`],
      ["token=", `retry with token=${SECRET}`],
      ["Token= quoted", `Token="${SECRET}"`],
      ["client_secret", `client_secret=${SECRET}`],
      ["CLIENT_SECRET quoted", `CLIENT_SECRET='${SECRET}'`],
   ])("redacts %s", (_name, msg) => {
      const redacted = redactConnectionSecretShapes(msg);
      expect(redacted).not.toContain(SECRET);
      expect(redacted).toContain("***");
   });

   it("redacts an OPENSSH private key block", () => {
      const msg = `-----BEGIN OPENSSH PRIVATE KEY-----\n${SECRET}\n-----END OPENSSH PRIVATE KEY-----`;
      expect(redactConnectionSecretShapes(msg)).not.toContain(SECRET);
   });

   it.each([
      ["privateKey", `privateKey=${SECRET}`],
      ["privateKeyPass", `privateKeyPass=${SECRET}`],
      ["serviceAccountKeyJson", `serviceAccountKeyJson=${SECRET}`],
      ["accessToken", `accessToken=${SECRET}`],
      ["oauthClientSecret", `oauthClientSecret=${SECRET}`],
      ["clientSecret", `clientSecret=${SECRET}`],
      ["secretAccessKey", `secretAccessKey=${SECRET}`],
      ["sessionToken", `sessionToken=${SECRET}`],
      ["peakaKey", `peakaKey=${SECRET}`],
      ["sasUrl", `sasUrl=${SECRET}`],
      ["connectionString", `connectionString=${SECRET}`],
      ["token", `token=${SECRET}`],
   ])("redacts %s in keyword form", (_name, fragment) => {
      const redacted = redactConnectionSecretShapes(
         `auth failed: ${fragment} rc=7`,
      );
      expect(redacted).not.toContain(SECRET);
      // The match must stop at the field it started in.
      expect(redacted).toContain("rc=7");
   });

   it("redacts a secret quoted as JSON, keeping the rest of the object", () => {
      const msg = `invalid config: {"account":"acme","privateKey":"${SECRET}","role":"reader"}`;
      const redacted = redactConnectionSecretShapes(msg);
      expect(redacted).not.toContain(SECRET);
      expect(redacted).toContain('"account":"acme"');
      expect(redacted).toContain('"role":"reader"');
   });

   it("redacts a snake_cased spelling of the same field", () => {
      // The API schema says privateKey; a driver that snake-cases its config
      // before reporting it says private_key for the same value.
      expect(
         redactConnectionSecretShapes(`bad key: private_key=${SECRET}`),
      ).not.toContain(SECRET);
   });

   it("still redacts the Postgres shapes it delegates", () => {
      expect(
         redactConnectionSecretShapes(`postgres://u:${SECRET}@h:5432/db`),
      ).not.toContain(SECRET);
      expect(
         redactConnectionSecretShapes(`host=h password=${SECRET} dbname=d`),
      ).not.toContain(SECRET);
   });

   it("redacts a password quoted as JSON, which the libpq pass does not reach", () => {
      // redactPgSecrets' keyword pass matches `password=`; a serialized config
      // reports `"password":"..."`, which goes straight through it.
      const redacted = redactConnectionSecretShapes(
         `connect refused; config={"password":"${SECRET}","host":"h"}`,
      );
      expect(redacted).not.toContain(SECRET);
      expect(redacted).toContain('"host":"h"');
   });

   it("keeps a driver's prose when a field name is followed by an explanation", () => {
      // Observed from the SSH layer: `Cannot parse privateKey: Unsupported key
      // format`. The text after the colon is the diagnosis, not the key, and
      // redacting it would leave the caller with no reason for the failure.
      const msg = "Cannot parse privateKey: Unsupported key format";
      expect(redactConnectionSecretShapes(msg)).toBe(msg);
   });

   it("redacts a quoted secret whose value contains an escaped quote", () => {
      // A naive "[^"]*" ends the match at the escaped quote INSIDE the value, so
      // the tail after it stayed in the message. redactPgSecrets already carries
      // the escape-aware form for single quotes.
      const msg = `config={"password":"ab\\"${SECRET}","host":"h"}`;
      const out = redactConnectionSecretShapes(msg);
      expect(out).not.toContain(SECRET);
      expect(out).toContain('"host":"h"');
   });

   it("redacts a SAS URL's signature, which follows an ampersand", () => {
      // The credential in an Azure SAS URL IS the `sig=` parameter, and it comes
      // after a `&`. A value class that stopped there redacted the harmless
      // prefix and left the signature in place.
      const msg =
         "auth failed: sasUrl=https://acct.blob.core.windows.net/c?sv=2021-08-06&ss=b&sig=" +
         SECRET +
         "&se=2030";
      expect(redactConnectionSecretShapes(msg)).not.toContain(SECRET);
   });

   it("redacts two PEM blocks in one message as two blocks", () => {
      // The terminated pattern forbids a further BEGIN inside its body, so a
      // message carrying a complete key and then a truncated one redacts both
      // rather than collapsing into a single span (or leaving the second).
      const msg =
         "first -----BEGIN A PRIVATE KEY-----" +
         SECRET +
         "-----END A PRIVATE KEY----- second -----BEGIN B PRIVATE KEY-----" +
         SECRET;
      const out = redactConnectionSecretShapes(msg);
      expect(out).not.toContain(SECRET);
      expect(out).toContain("first");
      expect(out).toContain("second");
   });

   it("redacts a PEM block that was truncated before its terminator", () => {
      // Drivers truncate long values, and requiring -----END ...----- meant a
      // truncated key -- still most of the key -- passed through untouched.
      const msg =
         "could not parse key: -----BEGIN RSA PRIVATE KEY-----\n" +
         SECRET +
         "\n... (truncated)";
      expect(redactConnectionSecretShapes(msg)).not.toContain(SECRET);
   });

   it("leaves non-secret content alone", () => {
      const msg =
         'Connection test failed: no such host "warehouse.internal" (port 5432), user analytics_ro';
      expect(redactConnectionSecretShapes(msg)).toBe(msg);
   });

   it("is idempotent", () => {
      const input = `privateKey=${SECRET} and password=${SECRET}`;
      const once = redactConnectionSecretShapes(input);
      expect(redactConnectionSecretShapes(once)).toBe(once);
      expect(once).not.toContain(SECRET);
   });
});
