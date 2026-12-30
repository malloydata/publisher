// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The one redactor: every text that leaves the server (a response body, an MCP
// answer, a log line, check mode's output, a stderr line) passes through
// {@link redactSecrets}. It lives at `src/` root, and imports nothing, so every
// layer and check mode's pre-logger path can use it.

// Redact Postgres credentials from a string before it goes into a log line
// or HTTP response body. Covers both libpq forms: keyword `password=...`
// (bare and quoted values) and URI userinfo (`scheme://user:pass@host`, or
// `https:user:pass@host` after a special scheme).
// The input is arbitrary error prose that may carry zero or more connection
// strings: attach failures echo user-supplied connection strings verbatim
// (DuckDB's postgres extension embeds the full DSN), so URL-parsing is not
// an option and substitution has to be shape-based.
//
// Three passes, and the order is load-bearing (URI passes first: the
// keyword pass's \S+ would otherwise eat a URI's `@host/db` tail whenever
// a password contains the text `password=`):
//   1. URI userinfo after `scheme://` for any scheme, or after a special scheme
//      (http, https, ws, wss, ftp) and any run of `/` and `\`, none included,
//      as the URL parser reads it. The password class ([^/\s]+) is greedy to
//      the LAST `@` before a `/`, matching how WHATWG URL and libpq split
//      userinfo, so a literal `@` in a password redacts fully; bounding at
//      `/` keeps path-@ URLs (https://h:443/@scope/pkg) and comma-joined
//      URI lists from collapsing into one match. The username class allows
//      empty (`postgres://:pw@h`) and a literal `@` (Azure's `user@servername`
//      form, `postgres://myadmin@srv:pw@host`), stopping at the first `:`;
//      it excludes `?#` so a passwordless URI with `:...@` in its query is
//      not mangled by this pass.
//   2. A postgres-scheme-only mop-up with first-@ semantics ([^@\s]+), for
//      a shape pass 1 fails open on: a raw `/` in the password (invalid
//      per RFC 3986, but connectionStrings flow through verbatim). It only
//      recovers the password when no raw `@` precedes the `/`: with both
//      (`postgres://u:p@a/b@h/d`), pass 1 redacts through the first `@`,
//      and its inserted `***@` satisfies this pass's first-`@` before it
//      ever reaches the raw `/`, so the password tail after the raw `@`
//      stays visible (a residual gap, see below). Scheme-restricted so it
//      can never touch an https URL.
//   3. The keyword-form pass. A single-quoted value is matched whole, escaped
//      quotes included, since libpq conninfo quoting backslash-escapes `'`.
//
// The scheme before a `://` has no leading `\b`/anchor on purpose: a scheme
// abutting a word char (`x_postgres://u:pw@h`) should still redact. A special
// scheme without `//` is anchored, or `rows:2024:q1@v2` would open at its
// `ws:`; a connection digest's opener is stricter still (DIGEST_URL_OPENER).
// Over-matching is the safe direction; usernames stay visible to aid
// debugging. Over-redacted
// non-secret shapes include `?password=a&sslmode=b` (loses `&sslmode=b`), a
// passwordless `@`-username URI with a raw `@` later in its query/fragment
// (`postgres://u@srv:5432/db?x=a@b`, tail replaced by `***`), and a special
// scheme's `:` followed by text shaped like userinfo (`ws:a:b@c`). Residual
// gaps (accepted): the pass-2 shape above (a raw `@` and then a raw `/` in one
// password, doubly invalid) keeps its post-`@` tail; and whitespace ends a
// match early, so a raw space, or a tab, LF, CR or non-ASCII space the URL
// parser reads past (it drops the first three, keeps the last), inside a URL's
// userinfo or password can hide the password from this pass. A valid URI/libpq
// string encodes whitespace, and dropping the `\s` bound would let a match run
// across surrounding message text.
//
// The two URI passes are scanners rather than regular expressions, because
// both regex forms are quadratic on attacker-controlled input (the message
// echoes a user-supplied connection string). Pass 1's unanchored scheme is
// retried at every position of a long run of letters; pass 2's password class
// crosses `/`, so each of many `postgres://` with no `@` rescans to the end.
// Each scanner matches exactly what its regex
// (`(?:(?<![a-z0-9+.-])(?:https?|wss?|ftp):[/\\]*|[a-z][a-z0-9+.-]*://)[^:/?#\s]*:[^/\s]+@`,
// whose special alternative the digest replaces with DIGEST_URL_OPENER's,
// and `(?:postgres|postgresql)://[^:/?#\s]*:[^@\s]+@`, case-insensitive)
// matches, in one left-to-right pass (40,000 letters: 1.6s for the pass-1 regex, under
// 1ms for its scanner). The keyword pass is linear and stays a regex.
function redactPgSecrets(s: string, urlOpener = URL_OPENER): string {
   return redactUserinfoPasswords(
      redactUserinfoPasswords(s, ANY_SCHEME_LAST_AT, urlOpener),
      PG_SCHEME_FIRST_AT,
      urlOpener,
   ).replace(/password=('(?:\\.|[^'\\])*'|"[^"]*"|\S+)/gi, "password=***");
}

// One URI-userinfo pass: which openers it accepts and where the password ends.
interface UserinfoPass {
   // Whether this pass accepts `opener`, a match of the URL opener: a special
   // scheme's, or the `://` of a scheme that ends there and starts at or after
   // `floor`, the end of the previous match.
   accepts(s: string, opener: RegExpExecArray, floor: number): boolean;
   // Sticky; reads the run of characters a password may contain.
   passwordRun: RegExp;
   // The index of the `@` that ends a password starting at `from` whose run
   // ends at `stop`, or -1 when the userinfo carries no password. `lastAt()` is
   // the last `@` in the run from its first password start, or -1: read once
   // per run, so an unbounded run (`https:u:p,` repeated) is not sliced per
   // match. It can precede `from`, so a pass must check `at > from`.
   passwordEnd(
      s: string,
      from: number,
      stop: number,
      lastAt: () => number,
   ): number;
}

// This and each pass's `passwordRun` are sticky, so a read starts exactly at
// `lastIndex`. Each is a single greedy class with nothing after it, so a read
// never backtracks and costs the length of the run it returns.
const USERNAME_RUN = /[^:/?#\s]*/y;

const SCHEME_CHAR = /[a-z0-9+.-]/i;
const SCHEME_LETTER = /[a-z]/i;
const PG_SCHEMES = ["postgres", "postgresql"];

// Pass 1. A scheme is a letter and then letters, digits, `+`, `.` or `-`, so a
// `://` has one iff the run of scheme characters before it holds a letter: the
// first such letter is where the regex's leftmost match began. The password
// runs to the LAST `@` before a `/`, and holds at least one character.
const ANY_SCHEME_LAST_AT: UserinfoPass = {
   accepts(s, opener, floor) {
      if (opener[0][0] !== ":") return true;
      for (let i = opener.index - 1; i >= floor; i--) {
         if (!SCHEME_CHAR.test(s[i])) return false;
         if (SCHEME_LETTER.test(s[i])) return true;
      }
      return false;
   },
   passwordRun: /[^/\s]*/y,
   passwordEnd(_s, from, _stop, lastAt) {
      const at = lastAt();
      return at > from ? at : -1;
   },
};

// Pass 2. The scheme is exactly `postgres` or `postgresql`, and the password
// runs to the FIRST `@`, across `/`, and holds at least one character.
// `toLowerCase` agrees with the regex's case-insensitive match on these two
// words: the only non-ASCII characters that lowercase to ASCII letters become
// `i` or `k`, which neither contains.
const PG_SCHEME_FIRST_AT: UserinfoPass = {
   accepts(s, opener, floor) {
      const sep = opener.index;
      return (
         opener[0][0] === ":" &&
         PG_SCHEMES.some(
            (scheme) =>
               sep - scheme.length >= floor &&
               s.slice(sep - scheme.length, sep).toLowerCase() === scheme,
         )
      );
   },
   passwordRun: /[^@\s]*/y,
   passwordEnd(s, from, stop) {
      return stop > from && s[stop] === "@" ? stop : -1;
   },
};

// A special scheme (not inside a longer scheme name) opens an authority after any run of `/` and `\`, any other scheme after `://`; the search resumes at each match's end, so the pass stays linear.
const URL_OPENER = /(?<![a-z0-9+.-])(?:https?|wss?|ftp):[/\\]*|:\/\//gi;

// A connection digest's opener: a special scheme without `//` needs a URL start (the parser strips leading C0 controls and spaces), so a path like `/data/ws:2024:q1@v2` keeps its text.
const DIGEST_URL_OPENER =
   // eslint-disable-next-line no-control-regex
   /(?<=^|[\s\x00-\x20"'=(<[,;])(?:https?|wss?|ftp):[/\\]*|:\/\//gi;

function runEnd(run: RegExp, s: string, from: number): number {
   run.lastIndex = from;
   run.exec(s); // A run may be empty, so this always matches.
   return run.lastIndex;
}

// Replace each `scheme://user:password@` password (or `https:user:password@`,
// for a special scheme) with `***`, leaving the scheme and username as they were.
function redactUserinfoPasswords(
   s: string,
   pass: UserinfoPass,
   urlOpener: RegExp,
): string {
   let out = "";
   // Everything before `copied` is already in `out`; no match starts before it.
   let copied = 0;
   // Where the last password run read stopped. `from` only increases and no
   // stop character lies between an earlier `from` and its stop, so for any
   // `from` at or before it, it is still the first stop. Reusing it is what
   // keeps pass 2 linear: its run crosses `/`, so many `postgres://`
   // occurrences can share one run.
   let stop = -1;
   // The last `@` in the run read from `runFrom`, or -1; UNREAD until asked for.
   const UNREAD = -2;
   let runFrom = 0;
   let lastAt = UNREAD;
   const lastAtInRun = () => {
      if (lastAt === UNREAD) {
         lastAt = stop - 1;
         while (lastAt >= runFrom && s[lastAt] !== "@") lastAt--;
         if (lastAt < runFrom) lastAt = -1;
      }
      return lastAt;
   };
   urlOpener.lastIndex = 0;
   let opener: RegExpExecArray | null;
   while ((opener = urlOpener.exec(s)) !== null) {
      if (!pass.accepts(s, opener, copied)) continue;
      const userEnd = runEnd(USERNAME_RUN, s, opener.index + opener[0].length);
      let at = -1;
      if (s[userEnd] === ":") {
         const from = userEnd + 1;
         if (stop < from) {
            runFrom = from;
            stop = runEnd(pass.passwordRun, s, from);
            lastAt = UNREAD;
         }
         at = pass.passwordEnd(s, from, stop, lastAtInRun);
      }
      if (at === -1) continue;
      out += s.slice(copied, userEnd + 1) + "***@";
      copied = at + 1;
      urlOpener.lastIndex = copied;
   }
   return out + s.slice(copied);
}

/**
 * The one list of secret-bearing field names: a connection config's
 * credentials, as a driver or a serializer echoes them, and the HTTP headers
 * that carry one. Read by the shape passes below, by the logger's key mask
 * ({@link isSecretFieldName}) and by the config value collector
 * ({@link namesSecretConfigValue}).
 *
 * A name matches in either casing convention and case-insensitively, because
 * the same field arrives as `privateKey` from the API schema, `private_key`
 * from a driver that snake-cases its config, and `Private-Key` as a header.
 */
export const SECRET_FIELD_NAMES = [
   "password",
   "passphrase",
   "pass",
   "privateKey",
   "privateKeyPass",
   // Snowflake's `private_key_passphrase=`.
   "privateKeyPassphrase",
   // ODBC's `PWD=` (SQL Server, Databricks).
   "pwd",
   // `api_key=`, `apiKey`, `apikey`.
   "apiKey",
   "serviceAccount",
   "serviceAccountKeyJson",
   "accessKey",
   "accessToken",
   "oauthClientSecret",
   "clientSecret",
   "secretAccessKey",
   "sessionToken",
   "peakaKey",
   "sasUrl",
   "sas",
   "connectionString",
   "credential",
   "token",
   "secret",
   // A sync's or a credential's secrets, hidden as a whole: a sync's keys are of its source's choosing.
   "secrets",
   // Credential-bearing HTTP headers.
   "authorization",
   "proxyAuthorization",
   "cookie",
   "setCookie",
   "xApiKey",
   "xPeakaKey",
   // The listener token's own header (listener_auth.ts).
   "xPublisherAuth",
] as const;

/** A name as {@link isSecretFieldName} compares it: lower case, no `_` or `-`. */
function normalizedName(name: string): string {
   return name.toLowerCase().replace(/[-_]/g, "");
}

const NORMALIZED_SECRET_NAMES: ReadonlySet<string> = new Set(
   SECRET_FIELD_NAMES.map(normalizedName),
);

/** Whether a field or header name is one of {@link SECRET_FIELD_NAMES}. */
export function isSecretFieldName(name: string): boolean {
   return NORMALIZED_SECRET_NAMES.has(normalizedName(name));
}

/**
 * A settings key as {@link containsSecretName} compares it: lower case, with no
 * whitespace, `_`, `-` or `.`. Wider than {@link normalizedName}, which the
 * logger's mask and the store's secret split also use, so a name written
 * `private.key` or `api key` is one here without moving what those mask or split.
 */
export function normalizeSettingKey(key: string): string {
   return key.toLowerCase().replace(/[\s_.-]/g, "");
}

/**
 * Whether a settings key contains any of {@link SECRET_FIELD_NAMES}, with no
 * exclusions (`connection_string` and `sas_url` count, unlike in
 * {@link namesSecretConfigValue}): for a check that must fail closed.
 */
export function containsSecretName(key: string): boolean {
   const k = normalizeSettingKey(key);
   for (const name of NORMALIZED_SECRET_NAMES) {
      if (k.includes(name)) return true;
   }
   return false;
}

/**
 * The names whose value is kept readable in a connection config, because their
 * host and port tell "wrong password" from "wrong host": the shape passes mask
 * the credential inside them instead.
 */
const READABLE_CONFIG_NAMES: ReadonlySet<string> = new Set(
   ["connectionString", "sasUrl"].map(normalizedName),
);

/**
 * Whether a connection config key's string value is a credential to remove
 * whole: the key CONTAINS one of {@link SECRET_FIELD_NAMES} (`aws_secret_key`,
 * `private_key_id`, `db_pass`), except the readable ones. Wider than
 * {@link isSecretFieldName} on purpose: it collects values to search for,
 * where an extra value costs nothing.
 */
export function namesSecretConfigValue(key: string): boolean {
   const k = normalizedName(key);
   if (READABLE_CONFIG_NAMES.has(k)) return false;
   for (const name of NORMALIZED_SECRET_NAMES) {
      if (!READABLE_CONFIG_NAMES.has(name) && k.includes(name)) return true;
   }
   return false;
}

/**
 * The names a connection digest's shape pass masks: the list as it stood when
 * digests were first computed. A digest is hashed into every stored table's
 * address, so masking one more name would move the address of every table
 * whose connection text carries it. A name added to the list later is left
 * out here.
 */
const DIGEST_FIELD_NAMES = SECRET_FIELD_NAMES.filter(
   (name) =>
      ![
         "passphrase",
         "pass",
         "serviceAccount",
         "accessKey",
         "sas",
         "credential",
         "authorization",
         "proxyAuthorization",
         "cookie",
         "setCookie",
         "xApiKey",
         "xPeakaKey",
         "xPublisherAuth",
         "secrets",
      ].includes(name),
);

/**
 * The names a Postgres parameter or setting name is a digest secret by
 * containing (`db_pass`, `aws_secret`), frozen for the same reason as
 * {@link DIGEST_FIELD_NAMES}. A camelCase name matches with or without one
 * `_` at its word break (`connection_string`).
 */
const DIGEST_SETTING_NAMES = [
   "pass",
   "pwd",
   "secret",
   "token",
   "credential",
   "connectionString",
   "sas",
] as const satisfies readonly (typeof SECRET_FIELD_NAMES)[number][];

/**
 * A Postgres parameter or setting name whose value a digest masks: one that
 * contains a name in {@link DIGEST_SETTING_NAMES}, or has a `key`, `api_key`
 * or `key_id` segment (`aws.key`, `api_key_id`), which no field name spells.
 */
export const DIGEST_SECRET_SETTING = new RegExp(
   DIGEST_SETTING_NAMES.map((n) =>
      n.replace(/([A-Z])/g, "_?$1").toLowerCase(),
   ).join("|") + "|(^|[_.])(api_?)?key(_?id)?([_.]|$)",
   "i",
);

/**
 * The names the shape passes match. `credential` and `sas` name a setting by
 * containing them (`credential_chain`, `sas_token`), but as a bare
 * `name=value` they are a signed URL's own parameters (`X-Amz-Credential=`),
 * which the signed-parameter pass masks one by one.
 */
const SHAPE_FIELD_NAMES = SECRET_FIELD_NAMES.filter(
   (name) => name !== "credential" && name !== "sas",
);

// A field assignment carrying one of the names, in the forms a driver or a
// serializer produces: `"name": "value"` (JSON), `name=value` (libpq keyword
// and query-string), `name: 'value'` where the value is quoted, and
// `"name": 123` where the key is quoted.
//
// A bare `name: value` is matched only for the names in
// SECRET_COLON_NAMES. Drivers write prose like `Cannot parse privateKey:
// Unsupported key format` or `unexpected token: )`, where the text after the
// colon is the explanation rather than the value; the names that read as
// prose are left out.
function nameAlternation(names: readonly string[]): string {
   return names
      .map((n) =>
         // Accept camelCase and snake_case for the same field.
         n.replace(/([A-Z])/g, "[_-]?$1"),
      )
      .join("|");
}

const SECRET_COLON_NAMES = SHAPE_FIELD_NAMES.filter(
   (name) =>
      ![
         "privateKey",
         "token",
         "secret",
         "pass",
         "connectionString",
         "serviceAccount",
         "accessKey",
         "authorization",
         "proxyAuthorization",
         "cookie",
         "setCookie",
      ].includes(name),
);

// Quoted value after `:` or `=`, e.g. "privateKey": "..." or privateKey='...'.
//
// Escape-aware in both quote styles, as redactPgSecrets is for single quotes. A
// naive `"[^"]*"` would end at an escaped quote INSIDE the value and leak the
// tail: `"password":"ab\"TAIL"` would keep `TAIL"`.
function secretQuotedPattern(names: readonly string[]): RegExp {
   return new RegExp(
      String.raw`(["']?(?:${nameAlternation(names)})["']?\s*[:=]\s*)(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*')`,
      "gi",
   );
}

// Bare value after `=` only. The value class stops at the separators that end a
// field in libpq keyword form and in ordinary prose, so a match cannot run past
// the field it started in.
//
// `&` is NOT a terminator: a URL-valued field carries its credential in a query
// parameter (an Azure SAS URL's secret IS the `sig=` parameter after an `&`).
// The cost is that a bare `a=1&b=2` following a secret-named field is swallowed
// whole, which is the safe direction.
function secretBarePattern(names: readonly string[]): RegExp {
   return new RegExp(
      String.raw`(["']?(?:${nameAlternation(names)})["']?\s*=\s*)(?:[^,;\s}"']+)`,
      "gi",
   );
}

// An unquoted value after a quoted key's `:` (`"password": 12345`), and after
// a bare key's `:` for the names that do not read as prose
// (`secretAccessKey: AKIA…`, `X-Peaka-Key: …`).
const SECRET_JSON_UNQUOTED_PATTERN = new RegExp(
   String.raw`(["'](?:${nameAlternation(SHAPE_FIELD_NAMES)})["']\s*:\s*)(?!["'])[^,;\s}\]"']+`,
   "gi",
);
const SECRET_COLON_PATTERN = new RegExp(
   String.raw`((?<![A-Za-z0-9])(?:${nameAlternation(SECRET_COLON_NAMES)})\s*:\s*)(?!["'\s])[^,;\s}"']+`,
   "gi",
);

// An HTTP credential a driver echoes: an `Authorization:` header's whole
// value (whatever its scheme), and a bare `Bearer <token>`. Linear: each
// character class stops at whitespace or a quote.
const AUTHORIZATION_HEADER_PATTERN =
   /(["']?\bAuthorization["']?\s*[:=]\s*["']?)(?:[A-Za-z]+\s+)?[^\s"',;}]+/gi;
const BEARER_TOKEN_PATTERN = /(\bBearer\s+)[A-Za-z0-9._~+/=-]+/gi;

/** A bare JWT: a proxy's token, quoted without its header. */
const JWT_PATTERN =
   /\beyJ[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]*/g;

// A PEM block is the one secret shape with no field name in front of it: a
// driver reporting "could not parse key: -----BEGIN RSA PRIVATE KEY----- ..."
// carries the whole key as prose. Matched by its own delimiters instead.
//
// Two patterns rather than one with an alternation. A single pattern offering
// "terminated OR run to the end" lets the engine retry the same input down two
// branches, which is polynomial on a message carrying many BEGIN markers and is
// what CodeQL's js/polynomial-redos flags. Applied in order, each is linear.
//
// The terminated form forbids a further BEGIN inside its body, so two keys
// match as two blocks and the lazy body has nothing to backtrack through
// (20,000 BEGIN markers: 3ms, against 404ms without the guard).
const PEM_TERMINATED_PATTERN =
   /-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----(?:(?!-----BEGIN )[\s\S])*?-----END [A-Z0-9 ]*PRIVATE KEY-----/g;

// Whatever BEGIN marker survives the pass above is unterminated: the driver
// truncated the value. A truncated key still contains most of the key, so the
// tail goes with it.
const PEM_UNTERMINATED_PATTERN =
   /-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*$/;

/**
 * A DuckDB statement that carries credentials as bare options rather than
 * `name=value` pairs: `CREATE [OR REPLACE] [PERSISTENT|TEMPORARY] SECRET …
 * (KEY_ID '…', SECRET '…')` and `ATTACH '…' (…, PASSWORD '…')`. Its text
 * reaches a finding's `detail` when an extract's query is quoted as sent.
 */
const CREDENTIAL_STATEMENT =
   /\b(?:CREATE\s+(?:OR\s+REPLACE\s+)?(?:(?:PERSISTENT|TEMPORARY|TEMP)\s+)?SECRET|ATTACH)\b/i;

/**
 * A credential option of such a statement and its quoted value, as an
 * option written first in the list or after a comma, never a word inside
 * another literal (`'secret' AS kind`): either
 * quote style, a doubled quote inside it included, written with or without
 * a space after the option (`SECRET'x'`), or an escape string (`E'a\'b'`),
 * whose backslash escapes the quote after it.
 */
const CREDENTIAL_OPTION =
   /(?<=[(,]\s*)(KEY_ID|SECRET|SESSION_TOKEN|TOKEN|PASSWORD|ACCOUNT_KEY|CONNECTION_STRING|CLIENT_SECRET|ACCESS_TOKEN|SERVICE_ACCOUNT_KEY)(\s*)(?:[Ee]'(?:\\[\s\S]|''|[^'\\])*'|'(?:''|[^'])*'|"(?:""|[^"])*")/gi;

/**
 * `s` with each credential option's value masked, from the first
 * `CREATE SECRET` or `ATTACH` on: over-redaction past the statement is the
 * safe direction.
 */
function redactCredentialStatements(s: string): string {
   const at = CREDENTIAL_STATEMENT.exec(s)?.index;
   if (at === undefined) return s;
   return s.slice(0, at) + s.slice(at).replace(CREDENTIAL_OPTION, "$1$2'***'");
}

/**
 * Redact every connection credential this server can be handed, from a string
 * that is about to reach a caller or a log, by the SHAPE the credential takes.
 *
 * The value-based counterpart is
 * {@code materialization_service.redactConnectionSecrets}, which removes the
 * exact strings of the config in hand; prefer it where the config is available,
 * since it cannot miss a field the schema gains. This is the backstop for an
 * echo that is base64- or URL-encoded, or a secret that came from elsewhere.
 *
 * Drivers build error messages by quoting the configuration back.
 * {@link redactPgSecrets} covers the Postgres shapes; this adds every other
 * connection type's credentials (SSH keys and passphrases, service-account
 * JSON, bearer tokens, storage secret keys), then defers to it.
 *
 * Over-redaction is preferred to a leak: a field merely named `token` is masked
 * whether or not it held a credential.
 */
function redactConnectionSecretShapes(s: string): string {
   return redactPgSecrets(
      redactCredentialStatements(s)
         .replace(AUTHORIZATION_HEADER_PATTERN, "$1***")
         .replace(BEARER_TOKEN_PATTERN, "$1***")
         .replace(JWT_PATTERN, "***")
         .replace(PEM_TERMINATED_PATTERN, "***")
         .replace(PEM_UNTERMINATED_PATTERN, "***")
         .replace(SECRET_QUOTED, "$1***")
         .replace(SECRET_BARE, "$1***")
         .replace(SECRET_JSON_UNQUOTED_PATTERN, "$1***")
         .replace(SECRET_COLON_PATTERN, "$1***"),
   );
}

const SECRET_QUOTED = secretQuotedPattern(SHAPE_FIELD_NAMES);
const SECRET_BARE = secretBarePattern(SHAPE_FIELD_NAMES);
const DIGEST_QUOTED = secretQuotedPattern(DIGEST_FIELD_NAMES);
const DIGEST_BARE = secretBarePattern(DIGEST_FIELD_NAMES);

/**
 * The shape pass a connection digest's inputs take: the passes, and the
 * names, as they stood when digests were first computed (no bare JWT, no
 * unquoted `:` values, {@link DIGEST_FIELD_NAMES}), so that no stored
 * table's address moves when a pass is added for output; the one change since
 * is a special scheme's password at a URL start ({@link DIGEST_URL_OPENER}).
 */
function digestSecretShapes(s: string): string {
   return redactPgSecrets(
      redactCredentialStatements(s)
         .replace(AUTHORIZATION_HEADER_PATTERN, "$1***")
         .replace(BEARER_TOKEN_PATTERN, "$1***")
         .replace(PEM_TERMINATED_PATTERN, "***")
         .replace(PEM_UNTERMINATED_PATTERN, "***")
         .replace(DIGEST_QUOTED, "$1***")
         .replace(DIGEST_BARE, "$1***"),
      DIGEST_URL_OPENER,
   );
}

/**
 * Object-store and HTTP URLs, the scheme through to the first quote,
 * whitespace or closing bracket. An httpfs read error quotes the object it
 * read, bucket and path included (`https://storage.googleapis.com/<bucket>/
 * <org>/<database>/…`), and DuckDB echoes the statement, the same URL in it.
 * An HTTP URL is a storage location only by {@link isStorageHttpUrl}.
 */
const STORAGE_URL_PATTERN =
   /\b(?:gs|gcs|s3|s3a|s3n|r2|az|azure|abfss|hf|https?):\/\/[^\s'"`)\]}>]+/gi;

/** The placeholder a redacted storage URL becomes. */
const REDACTED_STORAGE_URL = "<storage path>";

/** The host suffixes of an object store's HTTP endpoint: GCS, Azure Blob and Data Lake, R2, Spaces, Hugging Face. */
const STORAGE_HOST_SUFFIXES = [
   "storage.googleapis.com",
   "storage.cloud.google.com",
   "blob.core.windows.net",
   "dfs.core.windows.net",
   "r2.cloudflarestorage.com",
   "digitaloceanspaces.com",
   "huggingface.co",
];

/**
 * The query parameters a connection digest's inputs are masked by, as they
 * stood when digests were first computed. A name added here would move the
 * address of stored tables: add it to {@link SIGNED_URL_PARAM_NAMES}.
 */
const DIGEST_PARAM_NAMES =
   "x-amz-signature|x-amz-credential|x-amz-security-token|x-goog-signature|x-goog-credential|sig|se|token|access_token";

/**
 * The query parameters that carry a credential in a signed or token-bearing
 * URL: AWS SigV4 and GCS V4 signatures, credentials and session tokens, Azure
 * SAS signatures (`sig`) and expiries (`se`), bearer tokens, and the
 * `Signature` of AWS SigV2, GCS V2 and CloudFront. The access id beside that
 * last one (`AWSAccessKeyId`, `GoogleAccessId`) is no secret and stays, since
 * it says which key signed.
 */
const SIGNED_URL_PARAM_NAMES = `${DIGEST_PARAM_NAMES}|signature`;

/**
 * The query parameters that make an HTTP URL a storage location: every
 * credential-bearing parameter of a signed or token URL, and a SAS URL's
 * service version.
 */
const PRESIGNED_PARAMS = new Set([...SIGNED_URL_PARAM_NAMES.split("|"), "sv"]);

/** Whether `host` is an object store's: one of the suffixes, or an `amazonaws.com` host with an `s3` label. */
function isStorageHost(host: string): boolean {
   const labels = host.split(".");
   if (host.endsWith(".amazonaws.com") || host.endsWith(".amazonaws.com.cn")) {
      return labels.some((l) => l === "s3" || l.startsWith("s3-"));
   }
   return STORAGE_HOST_SUFFIXES.some(
      (suffix) => host === suffix || host.endsWith(`.${suffix}`),
   );
}

/**
 * Whether an `http(s)` URL names a storage location: an object store's host,
 * or a presigned or SAS query, as `new URL` parses it. Any other HTTP URL (a
 * docs link, a service endpoint) is not one; a URL that does not parse is
 * treated as one.
 */
function isStorageHttpUrl(url: string): boolean {
   let parsed: URL;
   try {
      parsed = new URL(url);
   } catch {
      return true;
   }
   if (isStorageHost(parsed.hostname.toLowerCase())) return true;
   for (const name of parsed.searchParams.keys()) {
      if (PRESIGNED_PARAMS.has(name.toLowerCase())) return true;
   }
   return false;
}

/**
 * `s` with every storage location replaced by {@link REDACTED_STORAGE_URL}:
 * driver text that reaches a response body must not name a bucket, an
 * organization's or a database's storage path. Every `gs://`, `s3://`,
 * `az://`, `abfss://` (and like) URL is one; an HTTP URL is one by
 * {@link isStorageHttpUrl}, so a documentation link survives.
 */
function redactStorageUrls(s: string): string {
   // Sentence punctuation after a URL stays: `gs://b/p.zip;` keeps its `;`.
   return s.replace(STORAGE_URL_PATTERN, (url) => {
      if (/^https?:/i.test(url) && !isStorageHttpUrl(url)) return url;
      // redactLocation's own placeholder for text it could not parse (the match stops before its `>`).
      if (/^https?:\/\/<unparsed$/i.test(url)) return url;
      const trailing = /[.,;:!?]+$/.exec(url)?.[0] ?? "";
      return REDACTED_STORAGE_URL + trailing;
   });
}

/**
 * A credential parameter after a separator as written: `?`, `&`, `;` (which
 * also ends `&amp;`), or a JSON-escaped `&` (`&`). Its value runs to the
 * next written separator, quote, bracket or backslash; a percent-encoded
 * `%26` inside it is part of the value (`?token=abc%26def`).
 */
const rawParamPattern = (names: string) =>
   new RegExp(
      String.raw`((?:[?&;]|\\u0026)(?:${names})(?:=|\\u003[dD]))[^&;\s'"` +
         "`" +
         String.raw`)\]}>#<\\]*`,
      "gi",
   );

/**
 * The same after a percent-encoded separator, once or more (`%3F`, `%26`,
 * `%253F`, `%25253F`: a signed URL quoted inside another URL, an access log's
 * request line). Its value ends at the next encoded separator too.
 */
const encodedParamHead = (names: string) =>
   new RegExp(String.raw`%(?:25)*(?:3F|26|3B)(?:${names})%(?:25)*3D`, "gi");

const signedUrlPatterns = (names: string) => ({
   raw: rawParamPattern(names),
   encodedHead: encodedParamHead(names),
});
const SIGNED_URL_PATTERNS = signedUrlPatterns(SIGNED_URL_PARAM_NAMES);
const DIGEST_URL_PATTERNS = signedUrlPatterns(DIGEST_PARAM_NAMES);

/** A character that ends an encoded parameter's value as written. */
const SIGNED_URL_VALUE_STOP = new Set([..."&;'\"`)]}>#<\\"]);

/** An encoded separator that ends the value too, at the index it is read from. */
const ENCODED_SEPARATOR = /%(?:25)*(?:26|23|3B)/iy;

/**
 * The encoded form's values masked, in one left-to-right scan: a value runs
 * to the first written stop character, whitespace or encoded separator.
 */
function redactEncodedSignedParams(s: string, paramHead: RegExp): string {
   let out = "";
   let copied = 0;
   paramHead.lastIndex = 0;
   let head: RegExpExecArray | null;
   while ((head = paramHead.exec(s)) !== null) {
      const valueStart = head.index + head[0].length;
      let end = valueStart;
      while (end < s.length) {
         const c = s[end];
         if (SIGNED_URL_VALUE_STOP.has(c) || /\s/.test(c)) break;
         if (c === "%") {
            ENCODED_SEPARATOR.lastIndex = end;
            if (ENCODED_SEPARATOR.test(s)) break;
         }
         end++;
      }
      out += s.slice(copied, valueStart) + "***";
      copied = end;
      paramHead.lastIndex = Math.max(end, valueStart);
   }
   return out + s.slice(copied);
}

/** S3's echo of the signature a request carried, in its error body. */
const S3_SIGNATURE_PROVIDED =
   /(<SignatureProvided>)[^<]*(<\/SignatureProvided>)/gi;

/**
 * `s` with the value of every credential-bearing query parameter of a signed
 * URL masked (`X-Amz-Signature=***`), whichever way its separators are written
 * (as is, `&amp;`, JSON-escaped, or percent-encoded once or more), and S3's
 * `<SignatureProvided>` echo masked: the log may keep a URL's bucket and path,
 * never a signature or token that grants access to it. Linear in `s`.
 */
function redactSignedUrlParams(
   s: string,
   { raw, encodedHead } = SIGNED_URL_PATTERNS,
): string {
   return redactEncodedSignedParams(s, encodedHead)
      .replace(raw, "$1***")
      .replace(S3_SIGNATURE_PROVIDED, "$1***$2");
}

/**
 * Who reads a redacted text.
 *
 * - `caller`: a response body, an MCP answer, check mode's output (which shows
 *   on a pull request). Every credential, and every storage location.
 * - `operator`: a log line, a stderr line. Every credential, a signed URL's
 *   credential parameters included; the URL itself is kept, so an operator
 *   sees which object failed and the startup lines keep their addresses.
 * - `digest`: a connection digest's input. As `operator`, with the passes and
 *   names frozen when digests were first computed ({@link digestSecretShapes}).
 */
export type RedactionAudience = "caller" | "operator" | "digest";

/**
 * Whether a text can hold anything {@link redactSecrets} masks. Every pass
 * needs one of these: a `=` or `:` (a keyword, a JSON field, a header, a
 * URI), a percent-encoded or JSON-escaped separator, S3's `<SignatureProvided>`,
 * a bare `Bearer` or JWT, a PEM marker, or a `CREATE SECRET` / `ATTACH` statement.
 */
const MAY_HOLD_SECRET = /[=:%<]|\\u00|bearer|eyJ|-----BEGIN|secret|attach/i;

/**
 * `s` with every credential a connection, a URL or a driver's echo can carry
 * masked: URI and libpq passwords, secret-named fields in JSON, keyword and
 * quoted form, `Authorization` headers and bearer tokens, PEM private keys,
 * the credential options of a DuckDB `CREATE SECRET` or `ATTACH`, and a
 * signed URL's credential parameters. For the `caller` audience, every
 * storage location is replaced too. Over-redaction is the safe
 * direction. Linear in `s`.
 */
export function redactSecrets(
   s: string,
   audience: RedactionAudience = "caller",
): string {
   if (!MAY_HOLD_SECRET.test(s)) return s;
   const shapes =
      audience === "digest"
         ? digestSecretShapes(s)
         : redactConnectionSecretShapes(s);
   return redactSignedUrlParams(
      audience === "caller" ? redactStorageUrls(shapes) : shapes,
      audience === "digest" ? DIGEST_URL_PATTERNS : SIGNED_URL_PATTERNS,
   );
}

/**
 * `value` with every string in it, keys included, passed through
 * {@link redactSecrets}: a JSON response body. Only arrays and plain objects
 * are walked. The original is returned when nothing changes.
 */
export function redactSecretsDeep<T>(
   value: T,
   audience: RedactionAudience = "caller",
): T {
   if (typeof value === "string") return redactSecrets(value, audience) as T;
   if (Array.isArray(value)) {
      const items = value.map((v: unknown) => redactSecretsDeep(v, audience));
      return (items.some((v, i) => v !== value[i]) ? items : value) as T;
   }
   if (value === null || typeof value !== "object") return value;
   if (Object.getPrototypeOf(value) !== Object.prototype) return value;
   let changed = false;
   const out: Record<string, unknown> = {};
   for (const [k, v] of Object.entries(value)) {
      const key = redactSecrets(k, audience);
      const item = redactSecretsDeep(v, audience);
      if (key !== k || item !== v) changed = true;
      out[key] = item;
   }
   return (changed ? out : value) as T;
}

/**
 * The `PUBLISHER_INIT_FAILED` stderr line for `message`, redacted for the
 * operator: a startup failure can quote a credential, and stderr is read by
 * scripts and kept by process supervisors.
 */
export function initFailedLine(message: string): string {
   return `PUBLISHER_INIT_FAILED error=${JSON.stringify(
      redactSecrets(message, "operator"),
   )}\n`;
}

/** `userinfoOnly` and `recorded` cut the written text, since the parser's serialization percent-encodes a ref or directory that a clone and a restore read. */
interface LocationScope {
   userinfoOnly?: boolean;
   /**
    * The form a version row records and a restore fetches again: a GitHub
    * location keeps its ref, and a `gs://` or `s3://` location its whole key,
    * since a `?` or `#` in one is part of the object's name (only a location
    * that was fetched is recorded). Userinfo is dropped either way.
    */
   recorded?: boolean;
   /** Name text the parser rejects by its host and path, for a message the author reads (see {@link unparsedHostAndPath}); the default is its scheme alone. */
   showUnparsed?: boolean;
}

/**
 * Text the URL parser rejects, by what follows its opener (`scheme://`, or the
 * `//` of a scheme-relative one): past the LAST `@` anywhere in it, cut at the
 * first `?` or `#` after that. A password can hold any of `/`, `\\`, `?`, `#`
 * and `@`, so nothing short of the last `@` is known not to be userinfo; but
 * when that `@` comes after a `?` or `#` it may be a query's or a fragment's
 * (`?cred=a@b&sig=…`) as well as a password's, and the text cannot be told
 * apart, so only the opener is shown.
 */
function unparsedHostAndPath(text: string, opener: string): string {
   const after = text.slice(opener.length);
   const lastAt = /^[^]*@/.exec(after)?.[0].length;
   const query = after.search(/[?#]/);
   if (lastAt !== undefined && query >= 0 && lastAt - 1 > query) {
      return `${opener}<unparsed>`;
   }
   const tail = lastAt === undefined ? after : after.slice(lastAt);
   // By index: a `.` stops at a line terminator, and what follows a query's break is still the query.
   const cut = tail.search(/[?#]/);
   return opener + (cut >= 0 ? tail.slice(0, cut) : tail);
}

/** The schemes the URL parser treats as special: it skips extra `/` and `\\` after one and reads `\\` as `/`. */
const SPECIAL_SCHEME = /^(?:https?|wss?|ftp|file)$/i;

/**
 * A URL of a scheme the parser does not treat as special (`gs://`, `s3://`,
 * `abfss://`, `ssh://`), cut from the text as written so a bucket key the
 * parser would percent-encode survives: the userinfo of a `scheme://`
 * authority (up to its last `@`) is dropped, and so are the query and the
 * fragment (a `gs://` or `s3://` key is kept whole in the `recorded` form).
 * Any other form (`scheme:///…`, `scheme:…`) is cut as unparsed text is,
 * past its last `@`.
 */
function nonSpecialLocation(
   text: string,
   scheme: string,
   recorded: boolean,
): string {
   const lowered = scheme.toLowerCase();
   const rest = text.slice(scheme.length + 1);
   if (!/^\/\/[^/]/.test(rest)) {
      const slashes = /^\/*/.exec(rest)![0];
      return unparsedHostAndPath(`${lowered}:${rest}`, `${lowered}:${slashes}`);
   }
   const afterSlashes = rest.slice(2);
   const authorityEnd = afterSlashes.search(/[/?#]/);
   const authority =
      authorityEnd < 0 ? afterSlashes : afterSlashes.slice(0, authorityEnd);
   // The userinfo runs to the authority's last `@`.
   const host = authority.replace(/^[^]*@/, "");
   const tail = authorityEnd < 0 ? "" : afterSlashes.slice(authorityEnd);
   if (recorded && /^(?:gs|s3)$/.test(lowered)) {
      return `${lowered}://${host}${tail}`;
   }
   const pathEnd = tail.search(/[?#]/);
   return `${lowered}://${host}${pathEnd < 0 ? tail : tail.slice(0, pathEnd)}`;
}

/**
 * A location as an error, a log line, a stored row or an answer may name it:
 * any URL without its userinfo, query and fragment. A special scheme's
 * (`https:`, `file:`) is read as the URL parser reads it (it skips extra `/`
 * and `\\` after one, and drops tabs and newlines), so a textual cut misses
 * `https:///u:pw@h/`, and unparsed text shows its scheme alone; any other
 * scheme's is cut from the text ({@link nonSpecialLocation}). A path, a
 * Windows drive path and a scp-style git address (`git@host:o/r`) stay as
 * written unless they could hold a credential.
 */
export function redactLocation(
   location: string,
   {
      userinfoOnly = false,
      recorded = false,
      showUnparsed = false,
   }: LocationScope = {},
): string {
   const unspaced = location.replace(/[\t\n\r]/g, "");
   let lead = 0;
   // The parser also drops any leading C0 control or space.
   while (lead < unspaced.length && unspaced.charCodeAt(lead) <= 0x20) lead++;
   const text = unspaced.slice(lead);
   // Two letters at least: `D:\\pkgs` is a Windows drive path, not a URL.
   const scheme = /^[a-z][a-z0-9+.-]+(?=:)/i.exec(text)?.[0];
   if (scheme !== undefined && !SPECIAL_SCHEME.test(scheme)) {
      return nonSpecialLocation(text, scheme, recorded);
   }
   if (scheme === undefined) {
      // A drive path holds a credential only where a URL would: past an `@`, `?` or `#`.
      if (/^[a-z]:/i.test(text)) {
         return /[@?#]/.test(text)
            ? unparsedHostAndPath(text, text.slice(0, 2))
            : location;
      }
      // Text with no scheme at all but an authority (`ht!tp://u:p@h/x?s=1`, `//u:p@h/x?s=1`) is cut as unparsed text is.
      // A `://` after a `/`, `?`, `#` or `@` is inside a path, query or userinfo, not an opener.
      const opener = /^[^/?@#]*:\/\//.exec(text)?.[0];
      if (opener !== undefined) return unparsedHostAndPath(text, opener);
      if (text.startsWith("//")) return unparsedHostAndPath(text, "//");
      // A POSIX path holds a credential only where a URL would: past an `@`, `?` or `#`.
      if (text.startsWith("/") && !/[@?#]/.test(text)) return location;
      return text.includes("://") ? "<unparsed>" : location;
   }
   let url: URL;
   try {
      url = new URL(text);
   } catch {
      return showUnparsed && text.slice(scheme.length).startsWith("://")
         ? unparsedHostAndPath(text, `${scheme.toLowerCase()}://`)
         : `${scheme.toLowerCase()}://<unparsed>`;
   }
   const github = url.protocol === "https:" && url.hostname === "github.com";
   if (
      /^https?:$/.test(url.protocol) &&
      (userinfoOnly || (recorded && github))
   ) {
      // The authority starts after the scheme and the slashes the parser skips; the path onward is kept as written.
      const open = /^[a-z][a-z0-9+.-]*:[/\\]*/i.exec(text)![0].length;
      const end = text.slice(open).search(/[/\\?#]/);
      const rest = end < 0 ? "" : text.slice(open + end);
      return `${url.protocol}//${url.host}${
         userinfoOnly ? rest : rest.replace(/^([^?#]*)\?[^#]*/, "$1")
      }`;
   }
   url.username = "";
   url.password = "";
   url.search = "";
   url.hash = "";
   return url.toString();
}

/** The fields and query parameters that hold a package, manifest or contract location. */
export const LOCATION_FIELDS: ReadonlySet<string> = new Set([
   "location",
   "manifestLocation",
   "sourceLocation",
   "contractLocation",
]);

/**
 * A request's target (`/path?query`) with each location-bearing query
 * parameter ({@link LOCATION_FIELDS}) shown as {@link redactLocation} shows
 * it; its path and any other parameter stay as written.
 */
export function redactRequestTarget(target: string): string {
   const at = target.indexOf("?");
   if (at < 0) return target;
   const query = redactLocationParams(target.slice(at + 1));
   return query === undefined ? target : `${target.slice(0, at + 1)}${query}`;
}

/** A query string (no leading `?`) with its location parameters redacted, or undefined when it holds none. */
function redactLocationParams(query: string): string | undefined {
   const hash = query.indexOf("#");
   const params = new URLSearchParams(hash < 0 ? query : query.slice(0, hash));
   if (![...params.keys()].some((name) => LOCATION_FIELDS.has(name))) {
      return undefined;
   }
   const out = new URLSearchParams();
   for (const [name, value] of params) {
      out.append(
         name,
         LOCATION_FIELDS.has(name) ? redactLocation(value) : value,
      );
   }
   return out.toString();
}

/** The passes {@link redactSecrets} composes, for their specs only. */
export const REDACTION_PASSES_FOR_TESTS = {
   redactPgSecrets,
   DIGEST_URL_OPENER,
   redactConnectionSecretShapes,
   redactStorageUrls,
   redactSignedUrlParams,
   REDACTED_STORAGE_URL,
};
