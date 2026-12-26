// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import os from "os";
import path from "path";
export const API_PREFIX = "/api/v0";
export const README_NAME = "README.md";
export const PUBLISHER_CONFIG_NAME = "publisher.config.json";
export const PACKAGE_MANIFEST_NAME = "publisher.json";
/**
 * `<environment>/.install-records/<package>.json`: where the server recorded
 * installing each package from. Kept outside every package directory so
 * package content cannot plant one, since a reload trusts it as the source to
 * re-fetch (an author's `location` in `publisher.json` is never read as one).
 */
export const PACKAGE_INSTALL_RECORDS_DIR = ".install-records";

export function installRecordPath(
   environmentPath: string,
   packageName: string,
): string {
   return path.join(
      environmentPath,
      PACKAGE_INSTALL_RECORDS_DIR,
      `${packageName}.json`,
   );
}
export const MODEL_FILE_SUFFIX = ".malloy";
export const NOTEBOOK_FILE_SUFFIX = ".malloynb";
/** The guide to migrating from deprecated `#(filter)` annotations to `given:` parameters. */
export const GIVENS_DOCS_URL =
   "https://github.com/malloydata/publisher/blob/main/docs/givens.md";
/** The configuration reference: every setting's flag, variable and file key. */
export const CONFIGURATION_DOCS_URL =
   "https://github.com/malloydata/publisher/blob/main/docs/configuration.md";
/** The reports guide, whose legacy `.malloynb` section gives each refusal's fix. */
export const REPORTS_DOCS_URL =
   "https://github.com/malloydata/publisher/blob/main/docs/reports.md";

/**
 * The model file that declares a package's published surface. With no
 * `explores` in publisher.json, what it `export { ... }`s is what the package
 * lists and serves. Fixed rather than configurable, so a reader can predict a
 * package's entry point without opening its manifest. See
 * {@link resolveExplores}.
 */
export const INDEX_MODEL_NAME = "index.malloy";

/**
 * Normalize a package-relative model path (forward slashes, no leading "./")
 * so author-written `explores` compare equal to `listPackageFiles` output,
 * whether the manifest came from disk or the API.
 */
export function normalizeModelPath(p: string): string {
   return p.replace(/\\/g, "/").replace(/^\.\//, "");
}

/**
 * Row limit for a Malloy model query that carries no `LIMIT` of its own
 * (`PUBLISHER_DEFAULT_QUERY_ROW_LIMIT`). A default, not a ceiling: the hard
 * ceiling is {@link DEFAULT_MAX_QUERY_ROWS}. Conservative because UIs mostly
 * render tabular previews.
 */
export const DEFAULT_QUERY_ROW_LIMIT = 1000;
/**
 * Hard row ceiling for one query response before a 413
 * (`PUBLISHER_MAX_QUERY_ROWS`). 100k narrow rows is tens of MB buffered plus
 * a same-order JSON copy; wide rows are bounded by
 * {@link DEFAULT_MAX_RESPONSE_BYTES}.
 */
export const DEFAULT_MAX_QUERY_ROWS = 100_000;
/**
 * Maximum JSON-serialized size of an ad-hoc connection SQL response before a
 * 413 (`PUBLISHER_MAX_RESPONSE_BYTES`). This is the real memory bound, since
 * one wide column defeats a row cap. Enforced only on a `StreamingConnection`:
 * a non-streaming driver has already buffered the whole result.
 */
export const DEFAULT_MAX_RESPONSE_BYTES = 50_000_000;
/** Files one compile or query request may overlay with `files`; more is a 413. */
export const MAX_OVERLAY_FILES = 500;
/**
 * Bytes of file text one compile or query request may overlay, summed over its
 * files; more is a 413. The two routes accept a request body this much larger
 * than the server's usual limit.
 */
export const MAX_OVERLAY_BYTES = 8 * 1024 * 1024;
/**
 * Dry-run publishes a server runs at once; more are refused with 503. Each
 * holds a whole download and load.
 */
export const MAX_CONCURRENT_DRY_RUNS = 2;
/**
 * Wall-clock timeout (ms) for one query, SQL or Malloy
 * (`PUBLISHER_QUERY_TIMEOUT_MS`; `0` disables). Kept under the 10-minute
 * socket timeout so the caller gets a clean 504 rather than a dropped
 * connection.
 */
export const DEFAULT_QUERY_TIMEOUT_MS = 300_000;
/**
 * Concurrent query requests per pod; excess requests get a 503 so the load
 * balancer can shed load (`PUBLISHER_MAX_CONCURRENT_QUERIES`; `0` disables).
 * Bounds aggregate memory at ~32x {@link DEFAULT_MAX_RESPONSE_BYTES}.
 */
export const DEFAULT_MAX_CONCURRENT_QUERIES = 32;
/**
 * Default size of a connection's `query` pool (`sessions.queryPoolSize`):
 * the most statement sessions its queries hold at once, in one process. Its
 * catalog connection's `query` pool takes the same size.
 */
export const DEFAULT_QUERY_POOL_SIZE = 4;
/**
 * Default size of a connection's `build` pool (`sessions.buildPoolSize`):
 * a federated build holds two, its DuckDB attach and its own statement, so
 * one fits.
 */
export const DEFAULT_BUILD_POOL_SIZE = 2;
/**
 * Default `statement_timeout` of a session lent to a catalog read
 * (`sessions.metadataStatementTimeoutMs`): shorter than a query's.
 */
export const DEFAULT_METADATA_STATEMENT_TIMEOUT_MS = 30_000;
/**
 * Default request header the per-query access record copies as `caller`.
 * Override at startup via `PUBLISHER_CALLER_HEADER`.
 */
export const DEFAULT_CALLER_HEADER = "x-publisher-caller";
/** The most characters a tool result carries, which every reader holds to: `get_skill`, `get_skill_set`, `get_workflow`, `get_context` (its field lists and descriptions), a search page's cards, and the load check on skill files. */
export const FCJ_MAX_CHARS = 35_000;
/** What `get_skill`'s last reply that still carries a file's text adds to it besides the skill's name, at the worst the other names allow: 641 characters of wrapper, id and notes, and two 255-character names in the URI (a reference file's 200-character path costs less than the notes of a SKILL.md reply). `fitsReply` adds the name's length; held by `get_skill_tool.spec.ts`. */
export const GET_SKILL_ENVELOPE_RESERVE_CHARS = 641 + 2 * 255;
export const TEMP_DIR_PATH = os.tmpdir();
export const PUBLISHER_DATA_DIR = "publisher_data";

/**
 * Default cosine-similarity floor for semantic retrieval. Tunable because
 * cosine similarity is not calibrated across embedding models; deliberately
 * permissive, preferring a weak match to a lost real one. See
 * docs/configuration.md.
 */
export const DEFAULT_EMBEDDING_MIN_SIMILARITY = 0.2;

/** Default for `packageLoad.modelCacheMaxBytes`: 512 MiB of compiled models. */
export const DEFAULT_PACKAGE_LOAD_MODEL_CACHE_MAX_BYTES = 512 * 1024 * 1024;

/** Default for `packageLoad.schemaCacheBytes`: 16 MiB of serialized schema per worker. */
export const DEFAULT_PACKAGE_LOAD_SCHEMA_CACHE_BYTES = 16 * 1024 * 1024;

/** One bearer token as RFC 6750 spells it, at least 16 characters. */
const BEARER_TOKEN = "[A-Za-z0-9\\-._~+/]{16,}=*";

/**
 * The whole value of `auth.bearerTokens` (listener_auth.ts): one token, or
 * several separated by commas.
 */
export const BEARER_TOKENS_PATTERN = new RegExp(
   `^${BEARER_TOKEN}(?:\\s*,\\s*${BEARER_TOKEN})*$`,
);

/**
 * A store secrets key (`store.secretsKey`, storage/secret_cipher.ts): 32 bytes
 * as 64 hex digits or as base64, standard or url-safe.
 */
export const STORE_SECRETS_KEY_PATTERN =
   /^(?:[0-9a-fA-F]{64}|[A-Za-z0-9+/]{43}=|[A-Za-z0-9_-]{43})$/;
