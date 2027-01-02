// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import os from "os";
import path from "path";
import { REGISTRY, Settings } from ".";
import { availableCpus } from "./registry/storage";
import { defaultSessionsPerDestination } from "../service/duckdb/destination_sessions";
import { nativePoolSize } from "../service/duckdb/statement_timing";
import { assertServerApis } from "../boot/server_apis";
import { getServerApiSettings } from "../config";
import { withSettings, type SettingsInput } from "../test_helpers/settings_env";
import { PROBES } from "../test_helpers/settings_probes";
import { keyId } from "../storage/secret_cipher";

/**
 * What each setting gives for each way an operator can set it, today. One
 * entry per setting, under its key in the configuration design
 * (docs/publisher-v1.md, Appendix C), with today's variable, flag and file key as
 * the sources. Every row is a case a deployment can hit: unset, each source
 * read today, a blank variable, and values that are wrong. The expected result
 * is today's, quirks included, so a change to how a setting is read shows up
 * here as a changed row. Step 1's rules (#1477) are such rows: a value of
 * another type fails startup, a blank variable is unset, and an unreadable
 * file fails startup. So are step 2's: one precedence, flag then variable then
 * file, and an old name and a new one given different values fail. And step
 * 3's: what steps 1 and 2 only warned about fails startup, including a boolean
 * today's name reads differently from every other boolean. The rows still use
 * today's names, which step 2 deprecates; settings.spec.ts covers the derived
 * names.
 *
 * A row expects a value, read with no warning but a deprecation or a removed
 * setting's, or a failure whose message names the setting. A failure is at
 * startup, as server.ts reports it, or where the server reads the setting.
 */
type Expected = { value: unknown; warns?: string } | { fails: string };

interface Case extends SettingsInput {
   name: string;
   expect: Expected;
}

const value = (v: unknown): Expected => ({ value: v });
/**
 * A value read beside a removed setting's name, which is ignored with a
 * warning and never fails startup: the one warning a row can expect.
 */
const warned = (v: unknown, warning: string): Expected => ({
   value: v,
   warns: warning,
});
const fails = (name: string): Expected => ({ fails: name });

/** Embedding settings are off without a key, so their rows set one. */
const KEY = { EMBEDDING_API_KEY: "sk-test" };

/** Two made-up store secrets keys: 32 bytes counting up from 0, and from 32. */
const [STORE_KEY, STORE_KEY_PREVIOUS] = [0, 32].map((from) =>
   Buffer.from(Array.from({ length: 32 }, (_, i) => from + i)).toString("hex"),
) as [string, string];

/**
 * A `retrieval` block settings/retrieval_config.ts rejects (an unknown LLM provider),
 * holding these embedding keys. The server runs retrieval on its defaults.
 */
const REJECTED_RETRIEVAL = (embedding: Record<string, unknown>) => ({
   // Vertex without projectId and location: the block's own check refuses
   // it, where every leaf alone reads.
   retrieval: { llm: { provider: "vertex", model: "m" }, embedding },
});
/** An `llm` block the file holds whole. */
const LLM = (fields: Record<string, unknown> = {}) => ({
   retrieval: { llm: { provider: "anthropic", model: "m", ...fields } },
});
const VERTEX_LLM = {
   provider: "vertex",
   model: "m",
   projectId: "p",
   location: "l",
};
/** An `embedding` block the file holds whole. */
const EMBEDDING = (fields: Record<string, unknown> = {}) => ({
   retrieval: { embedding: { ...fields } },
});
/** The memory governor's tunables are read only with a ceiling set. */
const CEILING = { PUBLISHER_MAX_MEMORY_BYTES: "1000000" };
/** The scheduler's tunables are read only with the scheduler on. */
const SCHEDULER = { PUBLISHER_LOCAL_MATERIALIZATION_SCHEDULER: "true" };
/** The admin API's storage is read only with a catalog database set. */
const CATALOG = { PUBLISHER_ADMIN_CATALOG_DATABASE: "postgresql://h/catalog" };
const S3 = {
   ...CATALOG,
   PUBLISHER_ADMIN_STORAGE_PROVIDER: "s3",
   PUBLISHER_ADMIN_STORAGE_KEY_ID: "AKID",
   PUBLISHER_ADMIN_STORAGE_SECRET: "SECRET",
};
/** A spill directory the DuckDB check can create. */
const SPILL = path.join(os.tmpdir(), "publisher-contract-spill");
const ONE_ENVIRONMENT = [
   { name: "e", packages: [{ name: "p", location: "./p" }] },
];

export const CONTRACT: Record<string, Case[]> = {
   // ── Server (top level) ────────────────────────────────────────────────
   frozenConfig: [
      { name: "unset", expect: value(false) },
      {
         name: "true in the file",
         file: { frozenConfig: true },
         expect: value(true),
      },
      {
         name: "false in the file",
         file: { frozenConfig: false },
         expect: value(false),
      },
      {
         name: 'the string "false" fails: it froze the server, where every other boolean reads it as off',
         file: { frozenConfig: "false" },
         expect: fails('"frozenConfig": "false"'),
      },
      {
         name: "a ${VAR} fails: it read as a string, so any value froze the server",
         env: { FROZEN: "false" },
         file: { frozenConfig: "${FROZEN}" },
         expect: fails('"frozenConfig": "${FROZEN}"'),
      },
      {
         name: "a string of only whitespace is unset, where it used to freeze",
         file: { frozenConfig: " " },
         expect: value(false),
      },
      {
         name: "a number fails, where 1 used to freeze the server",
         file: { frozenConfig: 1 },
         expect: fails("expected true or false, got 1"),
      },
      {
         name: "and is told the file's spelling, for 0 as for 1",
         file: { frozenConfig: 0 },
         expect: fails("expected true or false, got 0"),
      },
      {
         name: "an unreadable file fails startup",
         file: "{",
         expect: fails("Failed to parse"),
      },
   ],
   role: [
      { name: "unset", expect: value("serve") },
      {
         name: "PUBLISHER_ROLE",
         env: { PUBLISHER_ROLE: "build" },
         expect: value("build"),
      },
      {
         name: "--role",
         argv: ["--role", "admin"],
         expect: value("admin"),
      },
      {
         name: "--role wins over the variable",
         env: { PUBLISHER_ROLE: "build" },
         argv: ["--role", "admin"],
         expect: value("admin"),
      },
      {
         name: "the file",
         file: { role: "build" },
         expect: value("build"),
      },
      {
         name: "the variable wins over the file",
         env: { PUBLISHER_ROLE: "serve" },
         file: { role: "build" },
         expect: value("serve"),
      },
      {
         name: "the retired PUBLISHER_SERVING_API_ENABLED=true is ignored with its warning, and never fails",
         env: { PUBLISHER_SERVING_API_ENABLED: "true" },
         expect: warned(
            "serve",
            "PUBLISHER_SERVING_API_ENABLED is ignored: servingApiEnabled is deprecated",
         ),
      },
      {
         name: "a retired value flag with nothing after it is ignored with its warning, and never fails",
         argv: ["--workload-log-store"],
         expect: warned("serve", "--workload-log-store is ignored"),
      },
      {
         name: "a ${VAR} in the file",
         env: { ROLE: "admin" },
         file: { role: "${ROLE}" },
         expect: value("admin"),
      },
      {
         name: "any case",
         env: { PUBLISHER_ROLE: " Build " },
         expect: value("build"),
      },
      {
         name: "blank",
         env: { PUBLISHER_ROLE: "" },
         expect: value("serve"),
      },
      {
         name: "an unknown role",
         env: { PUBLISHER_ROLE: "worker" },
         expect: fails("PUBLISHER_ROLE"),
      },
      {
         name: "a boolean in the file",
         file: { role: true },
         expect: fails("role"),
      },
      {
         name: "an unreadable file fails startup",
         file: "{",
         expect: fails("Failed to parse"),
      },
   ],
   adminApiEnabled: [
      { name: "unset", expect: value(true) },
      {
         name: "PUBLISHER_ADMIN_API_ENABLED",
         env: { PUBLISHER_ADMIN_API_ENABLED: "0" },
         expect: value(false),
      },
      {
         name: "--no-admin-api-enabled",
         argv: ["--no-admin-api-enabled"],
         expect: value(false),
      },
      {
         name: "--admin-api-enabled wins over the variable",
         env: { PUBLISHER_ADMIN_API_ENABLED: "false" },
         argv: ["--admin-api-enabled"],
         expect: value(true),
      },
      {
         name: "the file",
         file: { adminApiEnabled: false },
         expect: value(false),
      },
      {
         name: "blank",
         env: { PUBLISHER_ADMIN_API_ENABLED: "" },
         expect: value(true),
      },
      {
         name: "an invalid variable",
         env: { PUBLISHER_ADMIN_API_ENABLED: "maybe" },
         expect: fails("PUBLISHER_ADMIN_API_ENABLED"),
      },
   ],
   port: [
      { name: "unset", expect: value(4000) },
      {
         name: "PUBLISHER_PORT",
         env: { PUBLISHER_PORT: "4100" },
         expect: value(4100),
      },
      { name: "--port", argv: ["--port", "4200"], expect: value(4200) },
      {
         name: "--port wins over the variable",
         env: { PUBLISHER_PORT: "4100" },
         argv: ["--port", "4200"],
         expect: value(4200),
      },
      {
         name: "--port with no value fails",
         argv: ["--port"],
         expect: fails("--port has no value after it"),
      },
      { name: "blank", env: { PUBLISHER_PORT: "" }, expect: value(4000) },
      {
         name: "whitespace only is unset, where it used to be port 0",
         env: { PUBLISHER_PORT: "  " },
         expect: value(4000),
      },
      {
         name: "not a number fails",
         env: { PUBLISHER_PORT: "40a0" },
         expect: fails("PUBLISHER_PORT"),
      },
   ],
   host: [
      { name: "unset", expect: value("0.0.0.0") },
      {
         name: "PUBLISHER_HOST",
         env: { PUBLISHER_HOST: "127.0.0.1" },
         expect: value("127.0.0.1"),
      },
      {
         name: "--host",
         argv: ["--host", "10.0.0.1"],
         expect: value("10.0.0.1"),
      },
      {
         name: "--host wins over the variable",
         env: { PUBLISHER_HOST: "127.0.0.1" },
         argv: ["--host", "10.0.0.1"],
         expect: value("10.0.0.1"),
      },
      { name: "blank", env: { PUBLISHER_HOST: "" }, expect: value("0.0.0.0") },
      {
         name: "whitespace only is unset",
         env: { PUBLISHER_HOST: "   " },
         expect: value("0.0.0.0"),
      },
   ],
   rateLimit: [
      { name: "unset is unlimited", expect: value(0) },
      {
         name: "PUBLISHER_RATE_LIMIT",
         env: { PUBLISHER_RATE_LIMIT: "120" },
         expect: value(120),
      },
      {
         name: "0 is unlimited",
         env: { PUBLISHER_RATE_LIMIT: "0" },
         expect: value(0),
      },
      { name: "blank", env: { PUBLISHER_RATE_LIMIT: "" }, expect: value(0) },
      {
         name: "negative",
         env: { PUBLISHER_RATE_LIMIT: "-1" },
         expect: fails("PUBLISHER_RATE_LIMIT"),
      },
      {
         name: "not a number",
         env: { PUBLISHER_RATE_LIMIT: "lots" },
         expect: fails("PUBLISHER_RATE_LIMIT"),
      },
      {
         name: "an exponent, which Number() read, fails",
         env: { PUBLISHER_RATE_LIMIT: "1e2" },
         expect: fails("PUBLISHER_RATE_LIMIT"),
      },
   ],
   contractLocationRoots: [
      { name: "unset is none", expect: value([]) },
      {
         name: "PUBLISHER_CONTRACT_LOCATION_ROOTS",
         env: {
            PUBLISHER_CONTRACT_LOCATION_ROOTS:
               "gs://host/contracts, s3://host/, /srv/contracts",
         },
         expect: value(["gs://host/contracts", "s3://host/", "/srv/contracts"]),
      },
      {
         name: "a Windows drive path, with either separator",
         env: {
            PUBLISHER_CONTRACT_LOCATION_ROOTS: "C:\\host\\contracts, d:/kept/",
         },
         expect: value(["C:\\host\\contracts", "d:/kept/"]),
      },
      {
         name: "an Azure container and a prefix in it",
         env: {
            PUBLISHER_CONTRACT_LOCATION_ROOTS:
               "https://acct.blob.core.windows.net/contracts/, https://acct.blob.core.windows.net/contracts/v1",
         },
         expect: value([
            "https://acct.blob.core.windows.net/contracts/",
            "https://acct.blob.core.windows.net/contracts/v1",
         ]),
      },
      {
         name: "a prefix of any other https host",
         env: {
            PUBLISHER_CONTRACT_LOCATION_ROOTS: "https://files.example.com/c/v1",
         },
         expect: value(["https://files.example.com/c/v1"]),
      },
      {
         name: "a relative path fails",
         env: { PUBLISHER_CONTRACT_LOCATION_ROOTS: "contracts" },
         expect: fails("PUBLISHER_CONTRACT_LOCATION_ROOTS"),
      },
      {
         name: "another scheme fails",
         env: { PUBLISHER_CONTRACT_LOCATION_ROOTS: "http://host/c" },
         expect: fails("PUBLISHER_CONTRACT_LOCATION_ROOTS"),
      },
      {
         name: "a bucket with no / after it fails",
         env: { PUBLISHER_CONTRACT_LOCATION_ROOTS: "gs://host" },
         expect: fails("PUBLISHER_CONTRACT_LOCATION_ROOTS"),
      },
      {
         name: "a .. segment fails",
         env: { PUBLISHER_CONTRACT_LOCATION_ROOTS: "/srv/../etc" },
         expect: fails("PUBLISHER_CONTRACT_LOCATION_ROOTS"),
      },
      ...[
         "gs://host//",
         "gs://host/a//b",
         // An Azure container with no / after it, a SAS token, a user name, a
         // host with no / after it, a container name Azure refuses.
         "https://acct.blob.core.windows.net/contracts",
         "https://acct.blob.core.windows.net/contracts/?sig=x",
         "https://example.com/contracts/?sig=x",
         "https://user@example.com/contracts/",
         "https://example.com",
         "abfss://Contracts@acct.dfs.core.windows.net/",
         // The ADLS Gen2 form is DuckLake storage's, not a contract's.
         "abfss://contracts@acct.dfs.core.windows.net/v1",
         "/",
         "//srv",
         "/srv?x",
         "/srv#x",
         "/srv/\u0001x",
         "/srv\\x",
         "gs://host/a\\b",
         "C:\\",
         "C:",
         "C:contracts",
         "C:\\a\\..\\b",
         "C:\\a\\\\b",
      ].map((root) => ({
         name: `${JSON.stringify(root)} fails`,
         env: { PUBLISHER_CONTRACT_LOCATION_ROOTS: root },
         expect: fails("PUBLISHER_CONTRACT_LOCATION_ROOTS"),
      })),
   ],
   refuseOnDrift: [
      { name: "unset is on", expect: value(true) },
      {
         name: "PUBLISHER_REFUSE_ON_DRIFT=false is observe mode",
         env: { PUBLISHER_REFUSE_ON_DRIFT: "false" },
         expect: value(false),
      },
      {
         name: "--no-refuse-on-drift",
         argv: ["--no-refuse-on-drift"],
         expect: value(false),
      },
      {
         name: "false in the file",
         file: { refuseOnDrift: false },
         expect: value(false),
      },
   ],
   strictPublish: [
      { name: "unset is on", expect: value(true) },
      {
         name: "PUBLISHER_STRICT_PUBLISH=false",
         env: { PUBLISHER_STRICT_PUBLISH: "false" },
         expect: value(false),
      },
      {
         name: "--no-strict-publish",
         argv: ["--no-strict-publish"],
         expect: value(false),
      },
   ],
   contractLargeColumns: [
      { name: "unset is 5000", expect: value(5000) },
      {
         name: "PUBLISHER_CONTRACT_LARGE_COLUMNS",
         env: { PUBLISHER_CONTRACT_LARGE_COLUMNS: "200" },
         expect: value(200),
      },
      {
         name: "0 is refused",
         env: { PUBLISHER_CONTRACT_LARGE_COLUMNS: "0" },
         expect: fails("PUBLISHER_CONTRACT_LARGE_COLUMNS"),
      },
      {
         name: "not a number",
         env: { PUBLISHER_CONTRACT_LARGE_COLUMNS: "many" },
         expect: fails("PUBLISHER_CONTRACT_LARGE_COLUMNS"),
      },
   ],
   "inputs.checkIntervalSeconds": [
      { name: "unset is 15 minutes", expect: value(900) },
      {
         name: "PUBLISHER_INPUTS_CHECK_INTERVAL_SECONDS",
         env: { PUBLISHER_INPUTS_CHECK_INTERVAL_SECONDS: "0" },
         expect: value(0),
      },
      {
         name: "--inputs-check-interval-seconds",
         argv: ["--inputs-check-interval-seconds", "600"],
         expect: value(600),
      },
      {
         name: "the file key",
         file: { inputs: { checkIntervalSeconds: 300 } },
         expect: value(300),
      },
      {
         name: "a negative value is refused",
         env: { PUBLISHER_INPUTS_CHECK_INTERVAL_SECONDS: "-1" },
         expect: fails("PUBLISHER_INPUTS_CHECK_INTERVAL_SECONDS"),
      },
   ],
   "inputs.policy": [
      { name: "unset is standalone", expect: value("standalone") },
      {
         name: "PUBLISHER_INPUTS_POLICY",
         env: { PUBLISHER_INPUTS_POLICY: "host" },
         expect: value("host"),
      },
      {
         name: "--inputs-policy",
         argv: ["--inputs-policy", "require"],
         expect: value("require"),
      },
      {
         name: "the file key",
         file: { inputs: { policy: "host" } },
         expect: value("host"),
      },
      {
         name: "any other value fails",
         env: { PUBLISHER_INPUTS_POLICY: "strict" },
         expect: fails("PUBLISHER_INPUTS_POLICY"),
      },
   ],

   frameAncestors: [
      { name: "unset", expect: value("'self'") },
      {
         name: "PUBLISHER_FRAME_ANCESTORS",
         env: { PUBLISHER_FRAME_ANCESTORS: "https://a.example" },
         expect: value("https://a.example"),
      },
      {
         name: "blank",
         env: { PUBLISHER_FRAME_ANCESTORS: "" },
         expect: value("'self'"),
      },
      {
         name: "whitespace only is unset",
         env: { PUBLISHER_FRAME_ANCESTORS: "   " },
         expect: value("'self'"),
      },
   ],
   callerHeader: [
      { name: "unset", expect: value("x-publisher-caller") },
      {
         name: "PUBLISHER_CALLER_HEADER, lowercased",
         env: { PUBLISHER_CALLER_HEADER: "X-Gateway-User" },
         expect: value("x-gateway-user"),
      },
      {
         name: "surrounding space is dropped",
         env: { PUBLISHER_CALLER_HEADER: " x-gateway-user " },
         expect: value("x-gateway-user"),
      },
      {
         name: "blank",
         env: { PUBLISHER_CALLER_HEADER: "" },
         expect: value("x-publisher-caller"),
      },
      {
         name: "whitespace only is unset",
         env: { PUBLISHER_CALLER_HEADER: "   " },
         expect: value("x-publisher-caller"),
      },
   ],
   versionPromotion: [
      { name: "unset", expect: value("on-publish") },
      {
         name: "PUBLISHER_VERSION_PROMOTION",
         env: { PUBLISHER_VERSION_PROMOTION: "explicit" },
         expect: value("explicit"),
      },
      {
         name: "any case, with surrounding space",
         env: { PUBLISHER_VERSION_PROMOTION: " Explicit " },
         expect: value("explicit"),
      },
      {
         name: "the file",
         file: { versionPromotion: "explicit" },
         expect: value("explicit"),
      },
      {
         name: "the variable wins over the file",
         env: { PUBLISHER_VERSION_PROMOTION: "on-publish" },
         file: { versionPromotion: "explicit" },
         expect: value("on-publish"),
      },
      {
         name: "a blank variable leaves the file's value",
         env: { PUBLISHER_VERSION_PROMOTION: "" },
         file: { versionPromotion: "explicit" },
         expect: value("explicit"),
      },
      {
         name: "a ${VAR} in the file",
         env: { PROMOTION: "explicit" },
         file: { versionPromotion: "${PROMOTION}" },
         expect: value("explicit"),
      },
      {
         name: "null in the file is unset",
         file: { versionPromotion: null },
         expect: value("on-publish"),
      },
      {
         name: "an unknown mode in the variable fails",
         env: { PUBLISHER_VERSION_PROMOTION: "later" },
         expect: fails("versionPromotion from PUBLISHER_VERSION_PROMOTION"),
      },
      {
         name: "an unknown mode in the file fails",
         file: { versionPromotion: "manual" },
         expect: fails(
            'expected one of "on-publish" or "explicit", got "manual"',
         ),
      },
      {
         name: "a number in the file fails",
         file: { versionPromotion: 1 },
         expect: fails('expected one of "on-publish" or "explicit", got 1'),
      },
      {
         name: "a file that cannot be parsed fails startup, where it gave the default",
         file: "{ not json",
         expect: fails("Failed to parse"),
      },
   ],
   modelPage: [
      { name: "unset", expect: value("explorer") },
      {
         name: "PUBLISHER_MODEL_PAGE",
         env: { PUBLISHER_MODEL_PAGE: "viewer" },
         expect: value("viewer"),
      },
      {
         name: "any case, with surrounding space",
         env: { PUBLISHER_MODEL_PAGE: " Viewer " },
         expect: value("viewer"),
      },
      {
         name: "blank",
         env: { PUBLISHER_MODEL_PAGE: " " },
         expect: value("explorer"),
      },
      {
         name: "a value outside the set fails",
         env: { PUBLISHER_MODEL_PAGE: "both" },
         expect: fails(
            'modelPage from PUBLISHER_MODEL_PAGE: expected one of "explorer" or "viewer", got "both"',
         ),
      },
      {
         name: "the file, under its key",
         file: { modelPage: "viewer" },
         expect: value("viewer"),
      },
   ],
   theme: [
      { name: "unset", expect: value(undefined) },
      {
         name: "the file",
         file: { theme: { defaultMode: "dark" } },
         expect: value({ defaultMode: "dark" }),
      },
      {
         name: "a theme that is not an object is ignored",
         file: { theme: "dark" },
         expect: value(undefined),
      },
   ],
   environments: [
      { name: "unset", expect: value([]) },
      {
         name: "the file",
         file: { environments: ONE_ENVIRONMENT },
         expect: value(["e"]),
      },
      {
         name: 'the old "projects" key is still read',
         file: { projects: ONE_ENVIRONMENT },
         expect: value(["e"]),
      },
      {
         name: "environments that are not a list are none",
         file: { environments: { e: {} } },
         expect: value([]),
      },
   ],

   // ── Launch settings ───────────────────────────────────────────────────
   root: [
      { name: "unset", expect: value(".") },
      {
         name: "SERVER_ROOT",
         env: { SERVER_ROOT: "/srv/models" },
         expect: value("/srv/models"),
      },
      {
         name: "--server_root",
         argv: ["--server_root", "/x"],
         expect: value("/x"),
      },
      {
         name: "--server_root wins over the variable",
         env: { SERVER_ROOT: "/srv/models" },
         argv: ["--server_root", "/x"],
         expect: value("/x"),
      },
      { name: "blank", env: { SERVER_ROOT: "" }, expect: value(".") },
      {
         name: "whitespace only is unset",
         env: { SERVER_ROOT: "   " },
         expect: value("."),
      },
   ],
   config: [
      { name: "unset", expect: value(undefined) },
      {
         name: "PUBLISHER_CONFIG_PATH",
         env: { PUBLISHER_CONFIG_PATH: "/nonexistent/a.json" },
         expect: value("/nonexistent/a.json"),
      },
      {
         name: "--config",
         argv: ["--config", "/nonexistent/b.json"],
         expect: value("/nonexistent/b.json"),
      },
      {
         name: "--config and an old PUBLISHER_CONFIG_PATH that differ fail",
         env: { PUBLISHER_CONFIG_PATH: "/nonexistent/a.json" },
         argv: ["--config", "/nonexistent/b.json"],
         expect: fails("given different values under its old and new names"),
      },
      {
         name: "blank",
         env: { PUBLISHER_CONFIG_PATH: "" },
         expect: value(undefined),
      },
      {
         name: "whitespace only is unset",
         env: { PUBLISHER_CONFIG_PATH: "   " },
         expect: value(undefined),
      },
   ],
   useBundledDefault: [
      { name: "never in tests", expect: value(false) },
      {
         name: "on with no flags",
         env: { NODE_ENV: "production" },
         expect: value(true),
      },
      {
         name: "--server_root turns it off",
         env: { NODE_ENV: "production" },
         argv: ["--server_root", "/x"],
         expect: value(false),
      },
      {
         name: "SERVER_ROOT turns it off too",
         env: { NODE_ENV: "production", SERVER_ROOT: "/x" },
         expect: value(false),
      },
      {
         name: "the variable turns it off",
         env: {
            NODE_ENV: "production",
            PUBLISHER_USE_BUNDLED_DEFAULT: "false",
         },
         expect: value(false),
      },
      {
         name: "the variable turns it on despite a flag",
         env: { NODE_ENV: "production", PUBLISHER_USE_BUNDLED_DEFAULT: "true" },
         argv: ["--server_root", "/x"],
         expect: value(true),
      },
      {
         name: '"1" fails: only exactly "true" turned it on',
         env: { NODE_ENV: "production", PUBLISHER_USE_BUNDLED_DEFAULT: "1" },
         argv: ["--server_root", "/x"],
         expect: fails("PUBLISHER_USE_BUNDLED_DEFAULT=1 is refused"),
      },
      {
         name: "the variable turns it on in tests",
         env: { PUBLISHER_USE_BUNDLED_DEFAULT: "true" },
         expect: value(true),
      },
   ],
   initializeStorage: [
      { name: "unset", expect: value(false) },
      {
         name: "INITIALIZE_STORAGE",
         env: { INITIALIZE_STORAGE: "true" },
         expect: value(true),
      },
      { name: "--init", argv: ["--init"], expect: value(true) },
      {
         name: '"1" fails: it was read as off',
         env: { INITIALIZE_STORAGE: "1" },
         expect: fails("INITIALIZE_STORAGE=1 is refused"),
      },
      {
         name: '"TRUE" fails: it was read as off',
         env: { INITIALIZE_STORAGE: "TRUE" },
         expect: fails("INITIALIZE_STORAGE=TRUE is refused"),
      },
      {
         name: '"yes" fails: it was read as off',
         env: { INITIALIZE_STORAGE: "yes" },
         expect: fails("INITIALIZE_STORAGE=yes is refused"),
      },
      { name: "blank", env: { INITIALIZE_STORAGE: "" }, expect: value(false) },
      {
         name: "not a boolean fails",
         env: { INITIALIZE_STORAGE: "enabled" },
         expect: fails("INITIALIZE_STORAGE"),
      },
   ],
   watchEnvironments: [
      { name: "unset", expect: value([]) },
      {
         name: "PUBLISHER_WATCH",
         env: { PUBLISHER_WATCH: "a,b" },
         expect: value(["a", "b"]),
      },
      { name: "--watch-env", argv: ["--watch-env", "c"], expect: value(["c"]) },
      {
         name: "--watch-env and an old PUBLISHER_WATCH that differ fail",
         env: { PUBLISHER_WATCH: "a" },
         argv: ["--watch-env", "c"],
         expect: fails("given different values under its old and new names"),
      },
      {
         name: "--watch-env repeats",
         argv: ["--watch-env", "c", "--watch-env", "d"],
         expect: value(["c", "d"]),
      },
      { name: "blank", env: { PUBLISHER_WATCH: "" }, expect: value([]) },
      {
         name: "spaces and empty items",
         env: { PUBLISHER_WATCH: " a , ,b" },
         expect: value(["a", "b"]),
      },
      {
         name: "--watch-env with no value fails",
         argv: ["--watch-env"],
         expect: fails("--watch-env has no value after it"),
      },
   ],

   check: [
      { name: "unset", expect: value(false) },
      { name: "--check", argv: ["--check"], expect: value(true) },
      {
         name: "PUBLISHER_CHECK",
         env: { PUBLISHER_CHECK: "true" },
         expect: value(true),
      },
      {
         name: "--no-check wins over the variable",
         env: { PUBLISHER_CHECK: "true" },
         argv: ["--no-check"],
         expect: value(false),
      },
      {
         name: "not a boolean fails",
         env: { PUBLISHER_CHECK: "maybe" },
         expect: fails("PUBLISHER_CHECK"),
      },
      {
         name: "in the file fails: it decides which file is read",
         file: { check: true },
         expect: fails('"check" in'),
      },
   ],
   checkFailOnWarnings: [
      { name: "unset", expect: value(false) },
      {
         name: "--check-fail-on-warnings",
         argv: ["--check-fail-on-warnings"],
         expect: value(true),
      },
      {
         name: "PUBLISHER_CHECK_FAIL_ON_WARNINGS",
         env: { PUBLISHER_CHECK_FAIL_ON_WARNINGS: "true" },
         expect: value(true),
      },
   ],

   // ── mcp ───────────────────────────────────────────────────────────────
   "mcp.port": [
      { name: "unset", expect: value(4040) },
      { name: "MCP_PORT", env: { MCP_PORT: "4141" }, expect: value(4141) },
      { name: "--mcp_port", argv: ["--mcp_port", "4242"], expect: value(4242) },
      {
         name: "--mcp_port wins over the variable",
         env: { MCP_PORT: "4141" },
         argv: ["--mcp_port", "4242"],
         expect: value(4242),
      },
      {
         name: "0 is an ephemeral port",
         env: { MCP_PORT: "0" },
         expect: value(0),
      },
      { name: "blank", env: { MCP_PORT: "" }, expect: value(4040) },
      {
         name: "not a number fails",
         env: { MCP_PORT: "40a0" },
         expect: fails("MCP_PORT"),
      },
   ],
   "mcp.host": [
      { name: "unset is loopback", expect: value("127.0.0.1") },
      {
         name: "MCP_HOST",
         env: { MCP_HOST: "0.0.0.0" },
         expect: value("0.0.0.0"),
      },
      {
         name: "--mcp_host",
         argv: ["--mcp_host", "10.0.0.2"],
         expect: value("10.0.0.2"),
      },
      {
         name: "follows PUBLISHER_HOST",
         env: { PUBLISHER_HOST: "10.0.0.1" },
         expect: value("10.0.0.1"),
      },
      {
         name: "follows --host",
         argv: ["--host", "10.0.0.3"],
         expect: value("10.0.0.3"),
      },
      {
         name: "MCP_HOST wins over PUBLISHER_HOST",
         env: { PUBLISHER_HOST: "10.0.0.1", MCP_HOST: "10.0.0.2" },
         expect: value("10.0.0.2"),
      },
      {
         name: "blank follows PUBLISHER_HOST",
         env: { PUBLISHER_HOST: "10.0.0.1", MCP_HOST: "" },
         expect: value("10.0.0.1"),
      },
      {
         name: "whitespace only is unset",
         env: { MCP_HOST: "   " },
         expect: value("127.0.0.1"),
      },
   ],
   "mcp.corsOrigins": [
      { name: "unset denies", expect: value(false) },
      {
         name: "* allows any",
         env: { MCP_CORS_ORIGINS: "*" },
         expect: value("*"),
      },
      {
         name: "a list",
         env: { MCP_CORS_ORIGINS: "https://a.example, https://b.example" },
         expect: value(["https://a.example", "https://b.example"]),
      },
      {
         name: "a list of nothing denies",
         env: { MCP_CORS_ORIGINS: "," },
         expect: value(false),
      },
      { name: "blank", env: { MCP_CORS_ORIGINS: "" }, expect: value(false) },
   ],
   "dlt.command": [
      { name: "unset", expect: value(null) },
      {
         name: "PUBLISHER_DLT_COMMAND splits on commas and trims",
         env: { PUBLISHER_DLT_COMMAND: "uv, run ,dlt_sync.py" },
         expect: value(["uv", "run", "dlt_sync.py"]),
      },
      {
         name: "the flag, repeated",
         argv: ["--dlt-command", "uv", "--dlt-command", "run"],
         expect: value(["uv", "run"]),
      },
      {
         name: "in the file fails",
         file: { dlt: { command: ["uv", "run"] } },
         expect: fails("it is a variable or a flag only"),
      },
      {
         name: "blank is none",
         env: { PUBLISHER_DLT_COMMAND: "" },
         expect: value(null),
      },
   ],
   "dlt.stagingMaxBytes": [
      { name: "unset is 20 GiB", expect: value(21_474_836_480) },
      {
         name: "PUBLISHER_DLT_STAGING_MAX_BYTES",
         env: { PUBLISHER_DLT_STAGING_MAX_BYTES: "1048576" },
         expect: value(1_048_576),
      },
      {
         name: "the flag",
         argv: ["--dlt-staging-max-bytes", "1048576"],
         expect: value(1_048_576),
      },
      {
         name: "in the file fails",
         file: { dlt: { stagingMaxBytes: 1048576 } },
         expect: fails("it is a variable or a flag only"),
      },
      {
         name: "not a count",
         env: { PUBLISHER_DLT_STAGING_MAX_BYTES: "lots" },
         expect: fails("PUBLISHER_DLT_STAGING_MAX_BYTES"),
      },
   ],
   "dlt.workDir": [
      {
         name: "unset is under publisher_data",
         expect: value(path.join("publisher_data", ".dlt")),
      },
      {
         name: "PUBLISHER_DLT_WORK_DIR",
         env: { PUBLISHER_DLT_WORK_DIR: "/data/sync" },
         expect: value("/data/sync"),
      },
      {
         name: "the flag",
         argv: ["--dlt-work-dir", "/data/sync"],
         expect: value("/data/sync"),
      },
      {
         name: "in the file fails",
         file: { dlt: { workDir: "/data/sync" } },
         expect: fails("it is a variable or a flag only"),
      },
   ],
   "logs.enabled": [
      { name: "unset", expect: value(false) },
      {
         name: "true",
         env: { PUBLISHER_LOGS_ENABLED: "true" },
         expect: value(true),
      },
      {
         name: "the flag",
         argv: ["--logs-enabled"],
         expect: value(true),
      },
      {
         name: "a misspelling fails",
         env: { PUBLISHER_LOGS_ENABLED: "flase" },
         expect: fails("PUBLISHER_LOGS_ENABLED"),
      },
   ],
   "logs.retentionDays": [
      { name: "unset", expect: value(30) },
      {
         name: "set",
         env: { PUBLISHER_LOGS_RETENTION_DAYS: "7" },
         expect: value(7),
      },
      {
         name: "the flag",
         argv: ["--logs-retention-days", "90"],
         expect: value(90),
      },
      {
         name: "zero fails",
         env: { PUBLISHER_LOGS_RETENTION_DAYS: "0" },
         expect: fails("PUBLISHER_LOGS_RETENTION_DAYS"),
      },
      {
         name: "a fraction fails",
         env: { PUBLISHER_LOGS_RETENTION_DAYS: "1.5" },
         expect: fails("PUBLISHER_LOGS_RETENTION_DAYS"),
      },
   ],
   "logs.package.enabled": [
      { name: "unset", expect: value(true) },
      {
         name: "false",
         env: { PUBLISHER_LOGS_PACKAGE_ENABLED: "false" },
         expect: value(false),
      },
   ],
   "logs.toolArguments.enabled": [
      { name: "unset", expect: value(true) },
      {
         name: "false",
         env: { PUBLISHER_LOGS_TOOL_ARGUMENTS_ENABLED: "false" },
         expect: value(false),
      },
   ],
   "mcp.configFileEnabled": [
      { name: "unset", expect: value(true) },
      {
         name: "PUBLISHER_NO_MCP_CONFIG=1",
         env: { PUBLISHER_NO_MCP_CONFIG: "1" },
         expect: value(false),
      },
      {
         name: "PUBLISHER_NO_MCP_CONFIG=false",
         env: { PUBLISHER_NO_MCP_CONFIG: "false" },
         expect: value(true),
      },
      {
         name: "--no-mcp-config",
         argv: ["--no-mcp-config"],
         expect: value(false),
      },
      {
         name: "blank",
         env: { PUBLISHER_NO_MCP_CONFIG: "" },
         expect: value(true),
      },
      {
         name: "not a boolean",
         env: { PUBLISHER_NO_MCP_CONFIG: "maybe" },
         expect: fails("PUBLISHER_NO_MCP_CONFIG"),
      },
   ],
   "mcp.includeHiddenFilesAndSources": [
      { name: "unset", expect: value(false) },
      {
         name: "the file",
         file: { mcp: { includeHiddenFilesAndSources: true } },
         expect: value(true),
      },
      {
         name: "a string in the file fails",
         file: { mcp: { includeHiddenFilesAndSources: "yes" } },
         expect: fails(
            'expected true or false as a JSON boolean, not a string, got "yes"',
         ),
      },
      {
         name: "a value no boolean reader accepts fails",
         file: { mcp: { includeHiddenFilesAndSources: "maybe" } },
         expect: fails("mcp.includeHiddenFilesAndSources"),
      },
      {
         name: "a number fails, and is told the file's spelling",
         file: { mcp: { includeHiddenFilesAndSources: 1 } },
         expect: fails("expected true or false, got 1"),
      },
      {
         name: "an mcp that is not an object fails",
         file: { mcp: "on" },
         expect: fails('Invalid "mcp"'),
      },
      {
         name: "an unreadable file fails startup",
         file: "{",
         expect: fails("Failed to parse"),
      },
   ],
   "mcp.appOrigin": [
      {
         name: "unset is localhost on the REST port",
         expect: value("http://localhost:4000"),
      },
      {
         name: "follows PUBLISHER_PORT",
         env: { PUBLISHER_PORT: "4100" },
         expect: value("http://localhost:4100"),
      },
      {
         name: "MCP_APP_ORIGIN",
         env: { MCP_APP_ORIGIN: "https://publisher.example.com" },
         expect: value("https://publisher.example.com"),
      },
      {
         name: "a path is cut to the origin",
         env: { MCP_APP_ORIGIN: "https://publisher.example.com/base/" },
         expect: value("https://publisher.example.com"),
      },
   ],
   "mcp.trace": [
      { name: "unset", expect: value(false) },
      {
         name: "retrieval",
         env: { PUBLISHER_MCP_TRACE: "retrieval" },
         expect: value(true),
      },
      {
         name: "any case",
         env: { PUBLISHER_MCP_TRACE: " Retrieval " },
         expect: value(true),
      },
      {
         name: "another value fails",
         env: { PUBLISHER_MCP_TRACE: "summary" },
         expect: fails("PUBLISHER_MCP_TRACE"),
      },
      { name: "blank", env: { PUBLISHER_MCP_TRACE: "" }, expect: value(false) },
   ],

   // ── admin ─────────────────────────────────────────────────────────────
   "admin.port": [
      { name: "unset is off", expect: value(null) },
      {
         name: "PUBLISHER_ADMIN_PORT",
         env: { PUBLISHER_ADMIN_PORT: "4100" },
         expect: value(4100),
      },
      {
         name: "--admin_port",
         argv: ["--admin_port", "4200"],
         expect: value(4200),
      },
      {
         name: "an old --admin_port and PUBLISHER_ADMIN_PORT that differ fail",
         env: { PUBLISHER_ADMIN_PORT: "4100" },
         argv: ["--admin_port", "4200"],
         expect: fails("given different values under its old and new names"),
      },
      { name: "blank", env: { PUBLISHER_ADMIN_PORT: "" }, expect: value(null) },
      {
         name: "not a port",
         env: { PUBLISHER_ADMIN_PORT: "abc" },
         expect: fails("PUBLISHER_ADMIN_PORT"),
      },
      {
         name: "out of range",
         env: { PUBLISHER_ADMIN_PORT: "70000" },
         expect: fails("PUBLISHER_ADMIN_PORT"),
      },
      {
         name: "a decimal point, which Number() read, fails",
         env: { PUBLISHER_ADMIN_PORT: "8080.0" },
         expect: fails("PUBLISHER_ADMIN_PORT"),
      },
   ],
   "admin.host": [
      { name: "unset is loopback", expect: value("127.0.0.1") },
      {
         name: "PUBLISHER_ADMIN_HOST",
         env: { PUBLISHER_ADMIN_HOST: "0.0.0.0" },
         expect: value("0.0.0.0"),
      },
      {
         name: "--admin_host",
         argv: ["--admin_host", "10.0.0.4"],
         expect: value("10.0.0.4"),
      },
      {
         name: "does not follow PUBLISHER_HOST",
         env: { PUBLISHER_HOST: "0.0.0.0" },
         expect: value("127.0.0.1"),
      },
      {
         name: "blank",
         env: { PUBLISHER_ADMIN_HOST: "" },
         expect: value("127.0.0.1"),
      },
      {
         name: "whitespace only is unset",
         env: { PUBLISHER_ADMIN_HOST: "   " },
         expect: value("127.0.0.1"),
      },
   ],
   "admin.allowedHosts": [
      { name: "unset is empty", expect: value([]) },
      {
         name: "PUBLISHER_ADMIN_ALLOWED_HOSTS",
         env: {
            PUBLISHER_ADMIN_ALLOWED_HOSTS:
               "publisher-admin, host.docker.internal",
         },
         expect: value(["publisher-admin", "host.docker.internal"]),
      },
      {
         name: "--admin-allowed-hosts",
         argv: ["--admin-allowed-hosts", "publisher-admin"],
         expect: value(["publisher-admin"]),
      },
      {
         name: "blank",
         env: { PUBLISHER_ADMIN_ALLOWED_HOSTS: "" },
         expect: value([]),
      },
   ],
   "admin.requestTimeoutMs": [
      { name: "unset is ten minutes (600000 ms)", expect: value(600_000) },
      {
         name: "PUBLISHER_ADMIN_REQUEST_TIMEOUT_MS",
         env: { PUBLISHER_ADMIN_REQUEST_TIMEOUT_MS: "3600000" },
         expect: value(3_600_000),
      },
      {
         name: "--admin-request-timeout-ms",
         argv: ["--admin-request-timeout-ms", "1800000"],
         expect: value(1_800_000),
      },
      {
         name: "the flag wins over the variable",
         env: { PUBLISHER_ADMIN_REQUEST_TIMEOUT_MS: "3600000" },
         argv: ["--admin-request-timeout-ms", "1800000"],
         expect: value(1_800_000),
      },
      {
         name: "blank",
         env: { PUBLISHER_ADMIN_REQUEST_TIMEOUT_MS: "" },
         expect: value(600_000),
      },
      {
         name: "zero fails",
         env: { PUBLISHER_ADMIN_REQUEST_TIMEOUT_MS: "0" },
         expect: fails("PUBLISHER_ADMIN_REQUEST_TIMEOUT_MS"),
      },
      {
         name: "not a number fails",
         env: { PUBLISHER_ADMIN_REQUEST_TIMEOUT_MS: "abc" },
         expect: fails("PUBLISHER_ADMIN_REQUEST_TIMEOUT_MS"),
      },
   ],
   "admin.loadSlots": [
      { name: "unset is one", env: CATALOG, expect: value(1) },
      {
         name: "PUBLISHER_ADMIN_LOAD_SLOTS",
         env: { ...CATALOG, PUBLISHER_ADMIN_LOAD_SLOTS: "3" },
         expect: value(3),
      },
      {
         name: "--admin-load-slots",
         env: CATALOG,
         argv: ["--admin-load-slots", "2"],
         expect: value(2),
      },
      {
         name: "the flag wins over the variable",
         env: { ...CATALOG, PUBLISHER_ADMIN_LOAD_SLOTS: "3" },
         argv: ["--admin-load-slots", "2"],
         expect: value(2),
      },
      {
         name: "blank",
         env: { ...CATALOG, PUBLISHER_ADMIN_LOAD_SLOTS: "" },
         expect: value(1),
      },
      {
         name: "zero fails",
         env: { ...CATALOG, PUBLISHER_ADMIN_LOAD_SLOTS: "0" },
         expect: fails("PUBLISHER_ADMIN_LOAD_SLOTS"),
      },
      {
         name: "not a number fails",
         env: { ...CATALOG, PUBLISHER_ADMIN_LOAD_SLOTS: "many" },
         expect: fails("PUBLISHER_ADMIN_LOAD_SLOTS"),
      },
   ],
   "admin.memoryLimit": [
      { name: "unset is 1.5GB", expect: value("1.5GB") },
      {
         name: "PUBLISHER_ADMIN_MEMORY_LIMIT",
         env: { PUBLISHER_ADMIN_MEMORY_LIMIT: "3GB" },
         expect: value("3GB"),
      },
      {
         name: "blank",
         env: { PUBLISHER_ADMIN_MEMORY_LIMIT: "" },
         expect: value("1.5GB"),
      },
      {
         name: "not a size",
         env: { PUBLISHER_ADMIN_MEMORY_LIMIT: "lots" },
         expect: fails("PUBLISHER_ADMIN_MEMORY_LIMIT"),
      },
   ],
   "admin.maxTempDirectorySize": [
      { name: "unset is 6GiB", expect: value("6GiB") },
      {
         name: "PUBLISHER_ADMIN_MAX_TEMP_DIRECTORY_SIZE",
         env: { PUBLISHER_ADMIN_MAX_TEMP_DIRECTORY_SIZE: "20GB" },
         expect: value("20GB"),
      },
      {
         name: "blank",
         env: { PUBLISHER_ADMIN_MAX_TEMP_DIRECTORY_SIZE: "" },
         expect: value("6GiB"),
      },
      {
         name: "not a size",
         env: { PUBLISHER_ADMIN_MAX_TEMP_DIRECTORY_SIZE: "lots" },
         expect: fails("PUBLISHER_ADMIN_MAX_TEMP_DIRECTORY_SIZE"),
      },
   ],
   "admin.catalogDatabase": [
      { name: "unset is off", expect: value(null) },
      {
         name: "PUBLISHER_ADMIN_CATALOG_DATABASE",
         env: CATALOG,
         expect: value("postgresql://h/catalog"),
      },
      {
         name: "blank",
         env: { PUBLISHER_ADMIN_CATALOG_DATABASE: "" },
         expect: value(null),
      },
      {
         name: "libpq options are refused",
         env: {
            PUBLISHER_ADMIN_CATALOG_DATABASE: "postgresql://h/db?options=-c",
         },
         expect: fails("PUBLISHER_ADMIN_CATALOG_DATABASE"),
      },
   ],
   "admin.storage.provider": [
      { name: "unset", env: CATALOG, expect: value(undefined) },
      {
         name: "s3",
         env: S3,
         expect: value({
            s3Connection: {
               provider: "config",
               accessKeyId: "AKID",
               secretAccessKey: "SECRET",
            },
         }),
      },
      {
         name: "s3_credential_chain",
         env: {
            ...CATALOG,
            PUBLISHER_ADMIN_STORAGE_PROVIDER: "s3_credential_chain",
         },
         expect: value({ s3Connection: { provider: "credential_chain" } }),
      },
      {
         name: "gcs",
         env: { ...S3, PUBLISHER_ADMIN_STORAGE_PROVIDER: "gcs" },
         expect: value({ gcsConnection: { keyId: "AKID", secret: "SECRET" } }),
      },
      {
         name: "blank",
         env: { ...CATALOG, PUBLISHER_ADMIN_STORAGE_PROVIDER: "" },
         expect: value(undefined),
      },
      {
         name: "an unknown provider",
         env: { ...CATALOG, PUBLISHER_ADMIN_STORAGE_PROVIDER: "azure" },
         expect: fails("PUBLISHER_ADMIN_STORAGE_PROVIDER"),
      },
   ],
   "admin.storage.keyId": [
      {
         name: "s3 needs one",
         env: { ...S3, PUBLISHER_ADMIN_STORAGE_KEY_ID: "" },
         expect: fails("PUBLISHER_ADMIN_STORAGE_KEY_ID"),
      },
   ],
   "admin.storage.secret": [
      {
         name: "gcs needs one",
         env: {
            ...S3,
            PUBLISHER_ADMIN_STORAGE_PROVIDER: "gcs",
            PUBLISHER_ADMIN_STORAGE_SECRET: "",
         },
         expect: fails("PUBLISHER_ADMIN_STORAGE_SECRET"),
      },
   ],
   "admin.storage.region": [
      {
         name: "s3",
         env: { ...S3, PUBLISHER_ADMIN_STORAGE_REGION: "us-east-1" },
         expect: value({
            s3Connection: {
               provider: "config",
               accessKeyId: "AKID",
               secretAccessKey: "SECRET",
               region: "us-east-1",
            },
         }),
      },
      {
         name: "s3_credential_chain",
         env: {
            ...CATALOG,
            PUBLISHER_ADMIN_STORAGE_PROVIDER: "s3_credential_chain",
            PUBLISHER_ADMIN_STORAGE_REGION: "us-west-2",
         },
         expect: value({
            s3Connection: { provider: "credential_chain", region: "us-west-2" },
         }),
      },
      {
         name: "ignored without a provider",
         env: { ...CATALOG, PUBLISHER_ADMIN_STORAGE_REGION: "us-east-1" },
         expect: value(undefined),
      },
   ],
   "admin.storage.accountName": [
      {
         name: "azure_credential_chain",
         env: {
            ...CATALOG,
            PUBLISHER_ADMIN_STORAGE_PROVIDER: "azure_credential_chain",
            PUBLISHER_ADMIN_STORAGE_ACCOUNT_NAME: "credibledevlake",
         },
         expect: value({
            azureConnection: {
               provider: "credential_chain",
               accountName: "credibledevlake",
            },
         }),
      },
      {
         name: "missing under azure_credential_chain fails",
         env: {
            ...CATALOG,
            PUBLISHER_ADMIN_STORAGE_PROVIDER: "azure_credential_chain",
         },
         expect: fails("PUBLISHER_ADMIN_STORAGE_ACCOUNT_NAME"),
      },
      {
         name: "not an account name fails",
         env: {
            ...CATALOG,
            PUBLISHER_ADMIN_STORAGE_PROVIDER: "azure_credential_chain",
            PUBLISHER_ADMIN_STORAGE_ACCOUNT_NAME: "Credible-Dev",
         },
         expect: fails("PUBLISHER_ADMIN_STORAGE_ACCOUNT_NAME"),
      },
   ],
   "admin.storage.endpoint": [
      {
         name: "s3",
         env: { ...S3, PUBLISHER_ADMIN_STORAGE_ENDPOINT: "http://minio:9000" },
         expect: value({
            s3Connection: {
               provider: "config",
               accessKeyId: "AKID",
               secretAccessKey: "SECRET",
               endpoint: "http://minio:9000",
            },
         }),
      },
      {
         name: "ignored without a provider",
         env: {
            ...CATALOG,
            PUBLISHER_ADMIN_STORAGE_ENDPOINT: "http://minio:9000",
         },
         expect: value(undefined),
      },
   ],

   // ── query, postgres, memory, packageLoad ──────────────────────────────
   "query.maxRows": [
      { name: "unset", expect: value(100_000) },
      {
         name: "PUBLISHER_MAX_QUERY_ROWS",
         env: { PUBLISHER_MAX_QUERY_ROWS: "500" },
         expect: value(500),
      },
      {
         name: "0 turns the cap off",
         env: { PUBLISHER_MAX_QUERY_ROWS: "0" },
         expect: value(0),
      },
      {
         name: "blank",
         env: { PUBLISHER_MAX_QUERY_ROWS: "" },
         expect: value(100_000),
      },
      {
         name: "negative",
         env: { PUBLISHER_MAX_QUERY_ROWS: "-1" },
         expect: fails("PUBLISHER_MAX_QUERY_ROWS"),
      },
      {
         name: "an exponent",
         env: { PUBLISHER_MAX_QUERY_ROWS: "1e3" },
         expect: fails("PUBLISHER_MAX_QUERY_ROWS"),
      },
      {
         name: "not a number",
         env: { PUBLISHER_MAX_QUERY_ROWS: "many" },
         expect: fails("PUBLISHER_MAX_QUERY_ROWS"),
      },
   ],
   "query.maxResponseBytes": [
      { name: "unset", expect: value(50_000_000) },
      {
         name: "PUBLISHER_MAX_RESPONSE_BYTES",
         env: { PUBLISHER_MAX_RESPONSE_BYTES: "1000" },
         expect: value(1000),
      },
      {
         name: "blank",
         env: { PUBLISHER_MAX_RESPONSE_BYTES: "" },
         expect: value(50_000_000),
      },
      {
         name: "negative",
         env: { PUBLISHER_MAX_RESPONSE_BYTES: "-5" },
         expect: fails("PUBLISHER_MAX_RESPONSE_BYTES"),
      },
   ],
   "query.defaultRowLimit": [
      { name: "unset", expect: value(1000) },
      {
         name: "PUBLISHER_DEFAULT_QUERY_ROW_LIMIT",
         env: { PUBLISHER_DEFAULT_QUERY_ROW_LIMIT: "50" },
         expect: value(50),
      },
      {
         name: "blank",
         env: { PUBLISHER_DEFAULT_QUERY_ROW_LIMIT: "" },
         expect: value(1000),
      },
      {
         name: "0 is refused",
         env: { PUBLISHER_DEFAULT_QUERY_ROW_LIMIT: "0" },
         expect: fails("PUBLISHER_DEFAULT_QUERY_ROW_LIMIT"),
      },
   ],
   "query.timeoutMs": [
      { name: "unset", expect: value(300_000) },
      {
         name: "PUBLISHER_QUERY_TIMEOUT_MS",
         env: { PUBLISHER_QUERY_TIMEOUT_MS: "1000" },
         expect: value(1000),
      },
      {
         name: "0 turns it off",
         env: { PUBLISHER_QUERY_TIMEOUT_MS: "0" },
         expect: value(0),
      },
      {
         name: "blank",
         env: { PUBLISHER_QUERY_TIMEOUT_MS: "" },
         expect: value(300_000),
      },
      {
         name: "negative",
         env: { PUBLISHER_QUERY_TIMEOUT_MS: "-1" },
         expect: fails("PUBLISHER_QUERY_TIMEOUT_MS"),
      },
   ],
   "query.maxTimeoutMs": [
      { name: "unset: query.timeoutMs", expect: value(300_000) },
      {
         name: "follows query.timeoutMs",
         env: { PUBLISHER_QUERY_TIMEOUT_MS: "60000" },
         expect: value(60_000),
      },
      {
         name: "PUBLISHER_QUERY_MAX_TIMEOUT_MS",
         env: { PUBLISHER_QUERY_MAX_TIMEOUT_MS: "1200000" },
         expect: value(1_200_000),
      },
   ],
   "query.maxConcurrent": [
      { name: "unset", expect: value(32) },
      {
         name: "PUBLISHER_MAX_CONCURRENT_QUERIES",
         env: { PUBLISHER_MAX_CONCURRENT_QUERIES: "4" },
         expect: value(4),
      },
      {
         name: "0 turns it off",
         env: { PUBLISHER_MAX_CONCURRENT_QUERIES: "0" },
         expect: value(0),
      },
      {
         name: "blank",
         env: { PUBLISHER_MAX_CONCURRENT_QUERIES: "" },
         expect: value(32),
      },
      {
         name: "negative",
         env: { PUBLISHER_MAX_CONCURRENT_QUERIES: "-1" },
         expect: fails("PUBLISHER_MAX_CONCURRENT_QUERIES"),
      },
   ],
   "query.metadataEnabled": [
      { name: "unset", expect: value("off") },
      {
         name: "on",
         env: { PUBLISHER_QUERY_METADATA: "on" },
         expect: value("on"),
      },
      {
         name: "any case",
         env: { PUBLISHER_QUERY_METADATA: " On " },
         expect: value("on"),
      },
      {
         name: "off",
         env: { PUBLISHER_QUERY_METADATA: "OFF" },
         expect: value("off"),
      },
      {
         name: "blank",
         env: { PUBLISHER_QUERY_METADATA: "" },
         expect: value("off"),
      },
      {
         name: '"true" is refused',
         env: { PUBLISHER_QUERY_METADATA: "true" },
         expect: fails("PUBLISHER_QUERY_METADATA"),
      },
   ],
   "sessions.queryPoolSize": [
      { name: "unset", expect: value(4) },
      {
         name: "PUBLISHER_SESSIONS_QUERY_POOL_SIZE",
         env: { PUBLISHER_SESSIONS_QUERY_POOL_SIZE: "6" },
         expect: value(6),
      },
      {
         // Retired, not translated: it sizes nothing.
         name: "the retired PUBLISHER_POSTGRES_POOL_MAX=10",
         env: { PUBLISHER_POSTGRES_POOL_MAX: "10" },
         expect: warned(4, "PUBLISHER_POSTGRES_POOL_MAX is ignored"),
      },
      {
         name: "0 is refused",
         env: { PUBLISHER_SESSIONS_QUERY_POOL_SIZE: "0" },
         expect: fails("PUBLISHER_SESSIONS_QUERY_POOL_SIZE"),
      },
   ],
   "sessions.buildPoolSize": [
      { name: "unset", expect: value(2) },
      {
         name: "PUBLISHER_SESSIONS_BUILD_POOL_SIZE",
         env: { PUBLISHER_SESSIONS_BUILD_POOL_SIZE: "3" },
         expect: value(3),
      },
      {
         name: "the retired PUBLISHER_SESSIONS_PER_DATABASE=10",
         env: { PUBLISHER_SESSIONS_PER_DATABASE: "10" },
         expect: warned(2, "PUBLISHER_SESSIONS_PER_DATABASE is ignored"),
      },
   ],
   "sessions.total": [
      { name: "unset", expect: value(64) },
      {
         name: "PUBLISHER_SESSIONS_TOTAL",
         env: { PUBLISHER_SESSIONS_TOTAL: "20" },
         expect: value(20),
      },
      {
         name: "0 is refused",
         env: { PUBLISHER_SESSIONS_TOTAL: "0" },
         expect: fails("PUBLISHER_SESSIONS_TOTAL"),
      },
   ],
   "sessions.waitMs": [
      { name: "unset", expect: value(10_000) },
      {
         name: "PUBLISHER_SESSIONS_WAIT_MS",
         env: { PUBLISHER_SESSIONS_WAIT_MS: "2500" },
         expect: value(2500),
      },
   ],
   "sessions.queueMax": [
      { name: "unset", expect: value(100) },
      {
         name: "0 lets none wait",
         env: { PUBLISHER_SESSIONS_QUEUE_MAX: "0" },
         expect: value(0),
      },
   ],
   "sessions.idleMs": [
      { name: "unset", expect: value(10_000) },
      {
         name: "PUBLISHER_SESSIONS_IDLE_MS",
         env: { PUBLISHER_SESSIONS_IDLE_MS: "0" },
         expect: value(0),
      },
   ],
   "sessions.maxLifetimeMs": [
      { name: "unset", expect: value(1_800_000) },
      {
         name: "PUBLISHER_SESSIONS_MAX_LIFETIME_MS",
         env: { PUBLISHER_SESSIONS_MAX_LIFETIME_MS: "60000" },
         expect: value(60_000),
      },
   ],
   "sessions.loginsPerSecond": [
      { name: "unset", expect: value(5) },
      {
         name: "a fraction",
         env: { PUBLISHER_SESSIONS_LOGINS_PER_SECOND: "0.5" },
         expect: value(0.5),
      },
      {
         name: "0 is refused",
         env: { PUBLISHER_SESSIONS_LOGINS_PER_SECOND: "0" },
         expect: fails("PUBLISHER_SESSIONS_LOGINS_PER_SECOND"),
      },
   ],
   "sessions.loginBurst": [
      { name: "unset", expect: value(5) },
      {
         name: "PUBLISHER_SESSIONS_LOGIN_BURST",
         env: { PUBLISHER_SESSIONS_LOGIN_BURST: "2" },
         expect: value(2),
      },
   ],
   "sessions.breaker": [
      { name: "unset", expect: value(true) },
      {
         name: "false",
         env: { PUBLISHER_SESSIONS_BREAKER: "false" },
         expect: value(false),
      },
   ],
   "sessions.queryStatementTimeoutMs": [
      {
         name: "unset: query.timeoutMs less 30 s",
         expect: value(
            "SET statement_timeout = 270000; SET idle_in_transaction_session_timeout = 60000; SET application_name = 'malloy-publisher/query/probe'",
         ),
      },
      {
         name: "follows query.timeoutMs, at least 1 s",
         env: { PUBLISHER_QUERY_TIMEOUT_MS: "1000" },
         expect: value(
            "SET statement_timeout = 1000; SET idle_in_transaction_session_timeout = 60000; SET application_name = 'malloy-publisher/query/probe'",
         ),
      },
      {
         name: "PUBLISHER_SESSIONS_QUERY_STATEMENT_TIMEOUT_MS",
         env: { PUBLISHER_SESSIONS_QUERY_STATEMENT_TIMEOUT_MS: "2000" },
         expect: value(
            "SET statement_timeout = 2000; SET idle_in_transaction_session_timeout = 60000; SET application_name = 'malloy-publisher/query/probe'",
         ),
      },
   ],
   "sessions.buildStatementTimeoutMs": [
      { name: "unset: 60 min", expect: value(3_600_000) },
      {
         name: "PUBLISHER_SESSIONS_BUILD_STATEMENT_TIMEOUT_MS",
         env: { PUBLISHER_SESSIONS_BUILD_STATEMENT_TIMEOUT_MS: "0" },
         expect: value(0),
      },
   ],
   "sessions.metadataStatementTimeoutMs": [
      {
         name: "unset",
         expect: value(
            "SET statement_timeout = 30000; " +
               "SET lock_timeout = 5000; SET default_transaction_read_only = on; SET idle_in_transaction_session_timeout = 60000; SET application_name = 'malloy-publisher/catalog/probe'",
         ),
      },
      {
         name: "0 sets none",
         env: { PUBLISHER_SESSIONS_METADATA_STATEMENT_TIMEOUT_MS: "0" },
         expect: value(
            "SET lock_timeout = 5000; SET default_transaction_read_only = on; SET idle_in_transaction_session_timeout = 60000; SET application_name = 'malloy-publisher/catalog/probe'",
         ),
      },
   ],
   "snowflake.applicationName": [
      { name: "unset", expect: value(undefined) },
      {
         name: "PUBLISHER_SNOWFLAKE_APPLICATION_NAME",
         env: { PUBLISHER_SNOWFLAKE_APPLICATION_NAME: "Credible_Credible" },
         expect: value("Credible_Credible"),
      },
      {
         name: "blank",
         env: { PUBLISHER_SNOWFLAKE_APPLICATION_NAME: "" },
         expect: value(undefined),
      },
      {
         name: "a space is refused, as snowflake-sdk refuses it",
         env: { PUBLISHER_SNOWFLAKE_APPLICATION_NAME: "Credible Data" },
         expect: fails("PUBLISHER_SNOWFLAKE_APPLICATION_NAME"),
      },
      {
         name: "a trailing newline is refused, as the shim refuses it",
         env: { PUBLISHER_SNOWFLAKE_APPLICATION_NAME: "Credible_Credible\n" },
         expect: fails("PUBLISHER_SNOWFLAKE_APPLICATION_NAME"),
      },
      {
         name: "whitespace only is unset, as in the shim",
         env: { PUBLISHER_SNOWFLAKE_APPLICATION_NAME: " \t " },
         expect: value(undefined),
      },
      {
         name: "a leading digit is refused",
         env: { PUBLISHER_SNOWFLAKE_APPLICATION_NAME: "1Credible" },
         expect: fails("PUBLISHER_SNOWFLAKE_APPLICATION_NAME"),
      },
      {
         name: "52 characters is refused",
         env: { PUBLISHER_SNOWFLAKE_APPLICATION_NAME: "A" + "b".repeat(51) },
         expect: fails("PUBLISHER_SNOWFLAKE_APPLICATION_NAME"),
      },
      {
         name: "the file fails: the ADBC driver reads only the environment",
         file: { snowflake: { applicationName: "Credible_Credible" } },
         expect: fails(
            "cannot be set there: it is never read from a config file, so it is a variable only (PUBLISHER_SNOWFLAKE_APPLICATION_NAME).",
         ),
      },
   ],
   "memory.maxBytes": [
      { name: "unset turns the governor off", expect: value(null) },
      {
         name: "0 turns the governor off",
         env: { PUBLISHER_MAX_MEMORY_BYTES: "0" },
         expect: value(null),
      },
      {
         name: "PUBLISHER_MAX_MEMORY_BYTES",
         env: CEILING,
         expect: value(1_000_000),
      },
      {
         name: "blank",
         env: { PUBLISHER_MAX_MEMORY_BYTES: "" },
         expect: value(null),
      },
      {
         name: "negative",
         env: { PUBLISHER_MAX_MEMORY_BYTES: "-1" },
         expect: fails("PUBLISHER_MAX_MEMORY_BYTES"),
      },
   ],
   "memory.highWaterFraction": [
      { name: "unset", env: CEILING, expect: value(0.8) },
      {
         name: "PUBLISHER_MEMORY_HIGH_WATER_FRACTION",
         env: { ...CEILING, PUBLISHER_MEMORY_HIGH_WATER_FRACTION: "0.9" },
         expect: value(0.9),
      },
      {
         name: "blank",
         env: { ...CEILING, PUBLISHER_MEMORY_HIGH_WATER_FRACTION: "" },
         expect: value(0.8),
      },
      {
         name: "1 or more",
         env: { ...CEILING, PUBLISHER_MEMORY_HIGH_WATER_FRACTION: "1.5" },
         expect: fails("PUBLISHER_MEMORY_HIGH_WATER_FRACTION"),
      },
      {
         name: "not a number",
         env: { ...CEILING, PUBLISHER_MEMORY_HIGH_WATER_FRACTION: "high" },
         expect: fails("PUBLISHER_MEMORY_HIGH_WATER_FRACTION"),
      },
      {
         name: "at or below the low-water mark",
         env: { ...CEILING, PUBLISHER_MEMORY_HIGH_WATER_FRACTION: "0.6" },
         expect: fails("PUBLISHER_MEMORY_HIGH_WATER_FRACTION"),
      },
   ],
   "memory.lowWaterFraction": [
      { name: "unset", env: CEILING, expect: value(0.7) },
      {
         name: "PUBLISHER_MEMORY_LOW_WATER_FRACTION",
         env: { ...CEILING, PUBLISHER_MEMORY_LOW_WATER_FRACTION: "0.5" },
         expect: value(0.5),
      },
      {
         name: "blank",
         env: { ...CEILING, PUBLISHER_MEMORY_LOW_WATER_FRACTION: "" },
         expect: value(0.7),
      },
      {
         name: "0 is refused",
         env: { ...CEILING, PUBLISHER_MEMORY_LOW_WATER_FRACTION: "0" },
         expect: fails("PUBLISHER_MEMORY_LOW_WATER_FRACTION"),
      },
   ],
   "memory.checkIntervalMs": [
      { name: "unset", env: CEILING, expect: value(5000) },
      {
         name: "PUBLISHER_MEMORY_CHECK_INTERVAL_MS",
         env: { ...CEILING, PUBLISHER_MEMORY_CHECK_INTERVAL_MS: "1000" },
         expect: value(1000),
      },
      {
         name: "blank",
         env: { ...CEILING, PUBLISHER_MEMORY_CHECK_INTERVAL_MS: "" },
         expect: value(5000),
      },
      {
         name: "below 100",
         env: { ...CEILING, PUBLISHER_MEMORY_CHECK_INTERVAL_MS: "50" },
         expect: fails("PUBLISHER_MEMORY_CHECK_INTERVAL_MS"),
      },
   ],
   "memory.backpressureEnabled": [
      { name: "unset", env: CEILING, expect: value(true) },
      {
         name: "PUBLISHER_MEMORY_BACKPRESSURE",
         env: { ...CEILING, PUBLISHER_MEMORY_BACKPRESSURE: "false" },
         expect: value(false),
      },
      {
         name: "blank",
         env: { ...CEILING, PUBLISHER_MEMORY_BACKPRESSURE: "" },
         expect: value(true),
      },
      {
         name: "not a boolean",
         env: { ...CEILING, PUBLISHER_MEMORY_BACKPRESSURE: "maybe" },
         expect: fails("PUBLISHER_MEMORY_BACKPRESSURE"),
      },
   ],
   "memory.stuckReadinessAfterMs": [
      { name: "unset is 10 minutes", env: CEILING, expect: value(600_000) },
      { name: "read only with a ceiling", expect: value(undefined) },
      {
         name: "PUBLISHER_MEMORY_STUCK_READINESS_AFTER_MS",
         env: {
            ...CEILING,
            PUBLISHER_MEMORY_STUCK_READINESS_AFTER_MS: "60000",
         },
         expect: value(60_000),
      },
      {
         name: "0 turns the rule off",
         env: { ...CEILING, PUBLISHER_MEMORY_STUCK_READINESS_AFTER_MS: "0" },
         expect: value(0),
      },
      {
         name: "negative",
         env: { ...CEILING, PUBLISHER_MEMORY_STUCK_READINESS_AFTER_MS: "-1" },
         expect: fails("PUBLISHER_MEMORY_STUCK_READINESS_AFTER_MS"),
      },
      {
         name: "not an integer",
         env: { ...CEILING, PUBLISHER_MEMORY_STUCK_READINESS_AFTER_MS: "1.5" },
         expect: fails("PUBLISHER_MEMORY_STUCK_READINESS_AFTER_MS"),
      },
   ],
   "memory.stuckExitAfterMs": [
      { name: "unset is 20 minutes", env: CEILING, expect: value(1_200_000) },
      {
         name: "PUBLISHER_MEMORY_STUCK_EXIT_AFTER_MS",
         env: { ...CEILING, PUBLISHER_MEMORY_STUCK_EXIT_AFTER_MS: "30000" },
         expect: value(30_000),
      },
      {
         name: "0 keeps the process running",
         env: { ...CEILING, PUBLISHER_MEMORY_STUCK_EXIT_AFTER_MS: "0" },
         expect: value(0),
      },
      {
         name: "negative",
         env: { ...CEILING, PUBLISHER_MEMORY_STUCK_EXIT_AFTER_MS: "-5" },
         expect: fails("PUBLISHER_MEMORY_STUCK_EXIT_AFTER_MS"),
      },
      {
         name: "not a number",
         env: { ...CEILING, PUBLISHER_MEMORY_STUCK_EXIT_AFTER_MS: "soon" },
         expect: fails("PUBLISHER_MEMORY_STUCK_EXIT_AFTER_MS"),
      },
   ],
   "packageLoad.workers": [
      { name: "unset", expect: value(1) },
      {
         name: "PACKAGE_LOAD_WORKERS",
         env: { PACKAGE_LOAD_WORKERS: "4" },
         expect: value(4),
      },
      {
         name: "blank is unset",
         env: { PACKAGE_LOAD_WORKERS: "" },
         expect: value(1),
      },
      {
         name: "0 is refused",
         env: { PACKAGE_LOAD_WORKERS: "0" },
         expect: fails("PACKAGE_LOAD_WORKERS"),
      },
      {
         name: "a number then text fails",
         env: { PACKAGE_LOAD_WORKERS: "5abc" },
         expect: fails("PACKAGE_LOAD_WORKERS"),
      },
   ],
   "packageLoad.jobsAfterReady": [
      { name: "unset", expect: value(2) },
      {
         name: "PUBLISHER_PACKAGE_LOAD_JOBS_AFTER_READY",
         env: { PUBLISHER_PACKAGE_LOAD_JOBS_AFTER_READY: "3" },
         expect: value(3),
      },
      {
         name: "blank is unset",
         env: { PUBLISHER_PACKAGE_LOAD_JOBS_AFTER_READY: "" },
         expect: value(2),
      },
      {
         name: "0 is refused",
         env: { PUBLISHER_PACKAGE_LOAD_JOBS_AFTER_READY: "0" },
         expect: fails("PUBLISHER_PACKAGE_LOAD_JOBS_AFTER_READY"),
      },
      {
         name: "a negative number is refused",
         env: { PUBLISHER_PACKAGE_LOAD_JOBS_AFTER_READY: "-1" },
         expect: fails("PUBLISHER_PACKAGE_LOAD_JOBS_AFTER_READY"),
      },
      {
         name: "a fraction is refused",
         env: { PUBLISHER_PACKAGE_LOAD_JOBS_AFTER_READY: "1.5" },
         expect: fails("PUBLISHER_PACKAGE_LOAD_JOBS_AFTER_READY"),
      },
      {
         name: "a number then text is refused",
         env: { PUBLISHER_PACKAGE_LOAD_JOBS_AFTER_READY: "3abc" },
         expect: fails("PUBLISHER_PACKAGE_LOAD_JOBS_AFTER_READY"),
      },
      {
         name: "--package-load-jobs-after-ready",
         argv: ["--package-load-jobs-after-ready", "3"],
         expect: value(3),
      },
      {
         name: "the file's packageLoad.jobsAfterReady",
         file: { packageLoad: { jobsAfterReady: 3 } },
         expect: value(3),
      },
      {
         name: "0 in the file is refused",
         file: { packageLoad: { jobsAfterReady: 0 } },
         expect: fails("packageLoad.jobsAfterReady"),
      },
   ],
   "packageLoad.jobTimeoutMs": [
      { name: "unset", expect: value(120_000) },
      {
         name: "PACKAGE_LOAD_JOB_TIMEOUT_MS",
         env: { PACKAGE_LOAD_JOB_TIMEOUT_MS: "5000" },
         expect: value(5000),
      },
      {
         name: "blank",
         env: { PACKAGE_LOAD_JOB_TIMEOUT_MS: "" },
         expect: value(120_000),
      },
      {
         name: "0 is refused",
         env: { PACKAGE_LOAD_JOB_TIMEOUT_MS: "0" },
         expect: fails("PACKAGE_LOAD_JOB_TIMEOUT_MS"),
      },
      {
         name: "not a number fails",
         env: { PACKAGE_LOAD_JOB_TIMEOUT_MS: "soon" },
         expect: fails("PACKAGE_LOAD_JOB_TIMEOUT_MS"),
      },
   ],
   "rest.includeHiddenFilesAndSources": [
      { name: "unset", expect: value(false) },
      {
         name: "PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES",
         env: { PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES: "true" },
         expect: value(true),
      },
      {
         name: "--rest-include-hidden-files-and-sources",
         argv: ["--rest-include-hidden-files-and-sources"],
         expect: value(true),
      },
      {
         name: "the file",
         file: { rest: { includeHiddenFilesAndSources: true } },
         expect: value(true),
      },
      {
         name: "not a boolean",
         env: { PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES: "maybe" },
         expect: fails("PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES"),
      },
   ],
   "packageLoad.timeoutMs": [
      { name: "unset: twice packageLoad.jobTimeoutMs", expect: value(240_000) },
      {
         name: "follows packageLoad.jobTimeoutMs",
         env: { PACKAGE_LOAD_JOB_TIMEOUT_MS: "5000" },
         expect: value(10_000),
      },
      {
         name: "PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS",
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "600000" },
         expect: value(600_000),
      },
      {
         name: "0 is refused",
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "0" },
         expect: fails("PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS"),
      },
   ],
   "packageLoad.modelCacheMaxBytes": [
      // A quarter of the memory, at most 1 GiB.
      ...[
         [1, 256],
         [2, 512],
         [4, 1024],
         [64, 1024],
      ].map(([gibibytes, mebibytes]) => ({
         name: `unset with ${gibibytes} GiB of memory: ${mebibytes} MiB`,
         env: { PUBLISHER_MEMORY_MAX_BYTES: String(gibibytes! * 2 ** 30) },
         expect: value(mebibytes! * 2 ** 20),
      })),
      ...[0, 1024, 4 * 2 ** 30].map((bytes) => ({
         name: `PUBLISHER_PACKAGE_LOAD_MODEL_CACHE_MAX_BYTES=${bytes} wins over the memory`,
         env: {
            PUBLISHER_MEMORY_MAX_BYTES: String(2 * 2 ** 30),
            PUBLISHER_PACKAGE_LOAD_MODEL_CACHE_MAX_BYTES: String(bytes),
         },
         expect: value(bytes),
      })),
      {
         name: "less than 0 is refused",
         env: { PUBLISHER_PACKAGE_LOAD_MODEL_CACHE_MAX_BYTES: "-1" },
         expect: fails("PUBLISHER_PACKAGE_LOAD_MODEL_CACHE_MAX_BYTES"),
      },
   ],
   "packageLoad.rebuildCompiledModels": [
      { name: "unset", expect: value(false) },
      {
         name: "PUBLISHER_PACKAGE_LOAD_REBUILD_COMPILED_MODELS",
         env: { PUBLISHER_PACKAGE_LOAD_REBUILD_COMPILED_MODELS: "true" },
         expect: value(true),
      },
      {
         name: "no boolean",
         env: { PUBLISHER_PACKAGE_LOAD_REBUILD_COMPILED_MODELS: "again" },
         expect: fails("PUBLISHER_PACKAGE_LOAD_REBUILD_COMPILED_MODELS"),
      },
   ],
   "packageLoad.schemaCacheBytes": [
      { name: "unset", expect: value(16 * 1024 * 1024) },
      {
         name: "0 turns the cache off",
         env: { PACKAGE_LOAD_SCHEMA_CACHE_BYTES: "0" },
         expect: value(0),
      },
      {
         name: "PACKAGE_LOAD_SCHEMA_CACHE_BYTES",
         env: { PACKAGE_LOAD_SCHEMA_CACHE_BYTES: "1024" },
         expect: value(1024),
      },
      {
         name: "blank",
         env: { PACKAGE_LOAD_SCHEMA_CACHE_BYTES: "" },
         expect: value(16 * 1024 * 1024),
      },
      {
         name: "a fraction",
         env: { PACKAGE_LOAD_SCHEMA_CACHE_BYTES: "1.5" },
         expect: fails("PACKAGE_LOAD_SCHEMA_CACHE_BYTES"),
      },
      {
         name: "an exponent, which Number() read, fails",
         env: { PACKAGE_LOAD_SCHEMA_CACHE_BYTES: "16e6" },
         expect: fails("PACKAGE_LOAD_SCHEMA_CACHE_BYTES"),
      },
   ],

   // ── duckdb, ducklake, persist, materialization ────────────────────────
   "duckdb.extensionFetchPolicy": [
      { name: "unset", expect: value("on-demand") },
      {
         name: "EXTENSION_FETCH_POLICY",
         env: { EXTENSION_FETCH_POLICY: "local-only" },
         expect: value("local-only"),
      },
      {
         name: "any case",
         env: { EXTENSION_FETCH_POLICY: " LOCAL-ONLY " },
         expect: value("local-only"),
      },
      {
         name: "blank",
         env: { EXTENSION_FETCH_POLICY: "" },
         expect: value("on-demand"),
      },
      {
         name: "an unknown policy",
         env: { EXTENSION_FETCH_POLICY: "never" },
         expect: fails("EXTENSION_FETCH_POLICY"),
      },
   ],
   "duckdb.memoryLimit": [
      {
         name: "unset: half the ceiling over memoryBudgetInstances",
         env: { PUBLISHER_MEMORY_MAX_BYTES: String(8 * 2 ** 30) },
         expect: value("512MiB"),
      },
      {
         name: "PUBLISHER_DUCKDB_MEMORY_LIMIT",
         env: { PUBLISHER_DUCKDB_MEMORY_LIMIT: "1GB" },
         expect: value("1GB"),
      },
      {
         name: "off",
         env: { PUBLISHER_DUCKDB_MEMORY_LIMIT: "OFF" },
         expect: value("off"),
      },
      {
         name: "blank derives one",
         env: {
            PUBLISHER_DUCKDB_MEMORY_LIMIT: "",
            PUBLISHER_MEMORY_MAX_BYTES: String(8 * 2 ** 30),
         },
         expect: value("512MiB"),
      },
      {
         name: "not a size",
         env: { PUBLISHER_DUCKDB_MEMORY_LIMIT: "lots" },
         expect: fails("PUBLISHER_DUCKDB_MEMORY_LIMIT"),
      },
   ],
   "duckdb.memoryBudgetInstances": [
      {
         name: "unset: 8",
         env: { PUBLISHER_MEMORY_MAX_BYTES: String(8 * 2 ** 30) },
         expect: value("512MiB"),
      },
      {
         name: "PUBLISHER_DUCKDB_MEMORY_BUDGET_INSTANCES",
         env: {
            PUBLISHER_MEMORY_MAX_BYTES: String(8 * 2 ** 30),
            PUBLISHER_DUCKDB_MEMORY_BUDGET_INSTANCES: "4",
         },
         expect: value("1024MiB"),
      },
      {
         name: "never below 128MiB",
         env: {
            PUBLISHER_MEMORY_MAX_BYTES: String(8 * 2 ** 30),
            PUBLISHER_DUCKDB_MEMORY_BUDGET_INSTANCES: "1000",
         },
         expect: value("128MiB"),
      },
      {
         name: "ignored when the limit is set",
         env: {
            PUBLISHER_DUCKDB_MEMORY_LIMIT: "1GB",
            PUBLISHER_DUCKDB_MEMORY_BUDGET_INSTANCES: "4",
         },
         expect: value("1GB"),
      },
      {
         name: "0 is refused",
         env: { PUBLISHER_DUCKDB_MEMORY_BUDGET_INSTANCES: "0" },
         expect: fails("PUBLISHER_DUCKDB_MEMORY_BUDGET_INSTANCES"),
      },
   ],
   "duckdb.sessionsPerDestination": [
      {
         name: "unset: half the native pool, capped by query.maxConcurrent",
         expect: value(defaultSessionsPerDestination(nativePoolSize(), 32)),
      },
      {
         name: "query.maxConcurrent caps the default",
         env: { PUBLISHER_MAX_CONCURRENT_QUERIES: "1" },
         expect: value(1),
      },
      {
         name: "query.maxConcurrent 0 does not cap it",
         env: { PUBLISHER_MAX_CONCURRENT_QUERIES: "0" },
         expect: value(defaultSessionsPerDestination(nativePoolSize(), 0)),
      },
      {
         name: "PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION",
         env: { PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION: "3" },
         expect: value(3),
      },
      {
         name: "1 restores one session",
         env: { PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION: "1" },
         expect: value(1),
      },
      {
         name: "0 is refused",
         env: { PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION: "0" },
         expect: fails("PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION"),
      },
      {
         name: "not a count",
         env: { PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION: "many" },
         expect: fails("PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION"),
      },
   ],
   "duckdb.destinationMemoryLimit": [
      {
         name: "unset, with the general limit derived: half the ceiling",
         env: { PUBLISHER_MEMORY_MAX_BYTES: String(8 * 2 ** 30) },
         expect: value("4096MiB"),
      },
      {
         name: "unset, with the general limit off",
         env: { PUBLISHER_DUCKDB_MEMORY_LIMIT: "off" },
         expect: value(undefined),
      },
      {
         name: "unset: takes PUBLISHER_DUCKDB_MEMORY_LIMIT",
         env: { PUBLISHER_DUCKDB_MEMORY_LIMIT: "768MB" },
         expect: value("768MB"),
      },
      {
         name: "PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT",
         env: {
            PUBLISHER_DUCKDB_MEMORY_LIMIT: "768MB",
            PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT: "2GB",
         },
         expect: value("2GB"),
      },
      {
         name: "set while the general limit is off",
         env: {
            PUBLISHER_DUCKDB_MEMORY_LIMIT: "off",
            PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT: "2GB",
         },
         expect: value("2GB"),
      },
      {
         name: "blank takes the general limit",
         env: {
            PUBLISHER_DUCKDB_MEMORY_LIMIT: "768MB",
            PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT: "",
         },
         expect: value("768MB"),
      },
      {
         name: "off is refused",
         env: { PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT: "off" },
         expect: fails("PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT"),
      },
      {
         name: "zero is refused",
         env: { PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT: "0GB" },
         expect: fails("PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT"),
      },
      {
         name: "not a size",
         env: { PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT: "lots" },
         expect: fails("PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT"),
      },
   ],
   "duckdb.destinationThreads": [
      { name: "unset", expect: value(undefined) },
      {
         name: "PUBLISHER_DUCKDB_DESTINATION_THREADS",
         env: { PUBLISHER_DUCKDB_DESTINATION_THREADS: "16" },
         expect: value("16"),
      },
      {
         name: "blank",
         env: { PUBLISHER_DUCKDB_DESTINATION_THREADS: "" },
         expect: value(undefined),
      },
      {
         name: "0 is refused",
         env: { PUBLISHER_DUCKDB_DESTINATION_THREADS: "0" },
         expect: fails("PUBLISHER_DUCKDB_DESTINATION_THREADS"),
      },
      {
         name: "above 1024 is refused",
         env: { PUBLISHER_DUCKDB_DESTINATION_THREADS: "1025" },
         expect: fails("PUBLISHER_DUCKDB_DESTINATION_THREADS"),
      },
      {
         name: "not a count",
         env: { PUBLISHER_DUCKDB_DESTINATION_THREADS: "many" },
         expect: fails("PUBLISHER_DUCKDB_DESTINATION_THREADS"),
      },
   ],
   "duckdb.destinationCacheValidation": [
      { name: "unset", expect: value(undefined) },
      {
         name: "PUBLISHER_DUCKDB_DESTINATION_CACHE_VALIDATION",
         env: {
            PUBLISHER_DUCKDB_DESTINATION_CACHE_VALIDATION: "NO_VALIDATION",
         },
         expect: value("NO_VALIDATION"),
      },
      {
         name: "any case",
         env: {
            PUBLISHER_DUCKDB_DESTINATION_CACHE_VALIDATION: "validate_remote",
         },
         expect: value("VALIDATE_REMOTE"),
      },
      {
         name: "not a mode",
         env: { PUBLISHER_DUCKDB_DESTINATION_CACHE_VALIDATION: "never" },
         expect: fails("PUBLISHER_DUCKDB_DESTINATION_CACHE_VALIDATION"),
      },
   ],
   "duckdb.streamStallTimeoutMs": [
      { name: "unset is 10 minutes", expect: value(600_000) },
      {
         name: "PUBLISHER_DUCKDB_STREAM_STALL_TIMEOUT_MS",
         env: { PUBLISHER_DUCKDB_STREAM_STALL_TIMEOUT_MS: "10000" },
         expect: value(10_000),
      },
      {
         name: "--duckdb-stream-stall-timeout-ms",
         argv: ["--duckdb-stream-stall-timeout-ms", "5000"],
         expect: value(5000),
      },
      {
         name: "0 turns it off",
         env: { PUBLISHER_DUCKDB_STREAM_STALL_TIMEOUT_MS: "0" },
         expect: value(0),
      },
      {
         name: "negative",
         env: { PUBLISHER_DUCKDB_STREAM_STALL_TIMEOUT_MS: "-1" },
         expect: fails("PUBLISHER_DUCKDB_STREAM_STALL_TIMEOUT_MS"),
      },
      {
         name: "the longest timer",
         env: { PUBLISHER_DUCKDB_STREAM_STALL_TIMEOUT_MS: "2147483647" },
         expect: value(2_147_483_647),
      },
      {
         name: "past the longest timer, which would fire at once",
         env: { PUBLISHER_DUCKDB_STREAM_STALL_TIMEOUT_MS: "2147483648" },
         expect: fails("PUBLISHER_DUCKDB_STREAM_STALL_TIMEOUT_MS"),
      },
   ],
   "duckdb.bulkDeallocationFlushThreshold": [
      { name: "unset is 64MB", expect: value("64MB") },
      {
         name: "PUBLISHER_DUCKDB_BULK_DEALLOCATION_FLUSH_THRESHOLD",
         env: { PUBLISHER_DUCKDB_BULK_DEALLOCATION_FLUSH_THRESHOLD: "256MiB" },
         expect: value("256MiB"),
      },
      {
         name: "short unit",
         env: { PUBLISHER_DUCKDB_BULK_DEALLOCATION_FLUSH_THRESHOLD: "64M" },
         expect: value("64M"),
      },
      {
         name: "non-breaking space is refused",
         env: {
            PUBLISHER_DUCKDB_BULK_DEALLOCATION_FLUSH_THRESHOLD: "64\u00a0MB",
         },
         expect: fails("PUBLISHER_DUCKDB_BULK_DEALLOCATION_FLUSH_THRESHOLD"),
      },
      {
         name: "blank",
         env: { PUBLISHER_DUCKDB_BULK_DEALLOCATION_FLUSH_THRESHOLD: "" },
         expect: value("64MB"),
      },
      {
         name: "zero is refused",
         env: { PUBLISHER_DUCKDB_BULK_DEALLOCATION_FLUSH_THRESHOLD: "0MB" },
         expect: fails("PUBLISHER_DUCKDB_BULK_DEALLOCATION_FLUSH_THRESHOLD"),
      },
      {
         name: "not a size",
         env: { PUBLISHER_DUCKDB_BULK_DEALLOCATION_FLUSH_THRESHOLD: "often" },
         expect: fails("PUBLISHER_DUCKDB_BULK_DEALLOCATION_FLUSH_THRESHOLD"),
      },
   ],
   "duckdb.threads": [
      {
         name: "unset: 4, or fewer on a smaller host",
         expect: value(String(Math.min(4, availableCpus()))),
      },
      {
         name: "PUBLISHER_DUCKDB_THREADS",
         env: { PUBLISHER_DUCKDB_THREADS: "8" },
         expect: value("8"),
      },
      {
         name: "off leaves DuckDB's default",
         env: { PUBLISHER_DUCKDB_THREADS: "OFF" },
         expect: value(undefined),
      },
      {
         name: "blank",
         env: { PUBLISHER_DUCKDB_THREADS: "" },
         expect: value(String(Math.min(4, availableCpus()))),
      },
      {
         name: "0 is refused",
         env: { PUBLISHER_DUCKDB_THREADS: "0" },
         expect: fails("PUBLISHER_DUCKDB_THREADS"),
      },
      {
         name: "not a count",
         env: { PUBLISHER_DUCKDB_THREADS: "many" },
         expect: fails("PUBLISHER_DUCKDB_THREADS"),
      },
   ],
   "store.secretsKey": [
      { name: "unset stores secrets as plaintext", expect: value(undefined) },
      {
         name: "PUBLISHER_STORE_SECRETS_KEY, 64 hex digits",
         env: {
            PUBLISHER_STORE_SECRETS_KEY: STORE_KEY,
         },
         expect: value(keyId(Buffer.from(STORE_KEY, "hex"))),
      },
      {
         name: "the same key as base64",
         env: {
            PUBLISHER_STORE_SECRETS_KEY: Buffer.from(STORE_KEY, "hex").toString(
               "base64",
            ),
         },
         expect: value(keyId(Buffer.from(STORE_KEY, "hex"))),
      },
      {
         name: "16 bytes is too short",
         env: {
            PUBLISHER_STORE_SECRETS_KEY: "11111111111111111111111111111111",
         },
         expect: fails("PUBLISHER_STORE_SECRETS_KEY"),
      },
      {
         name: "one repeated byte is refused, saying how to make a key",
         env: { PUBLISHER_STORE_SECRETS_KEY: "0".repeat(64) },
         expect: fails(
            "not a repeated byte or pattern (make one with: openssl rand -base64 32), got (set)",
         ),
      },
      {
         name: "a repeated character as base64 is refused",
         env: { PUBLISHER_STORE_SECRETS_KEY: "a".repeat(43) },
         expect: fails("openssl rand -base64 32"),
      },
      {
         name: "the file refuses the key itself: a secret there is a ${VAR} reference",
         file: {
            store: {
               secretsKey: STORE_KEY,
            },
         },
         expect: fails("a secret in the file must be one ${VAR} reference"),
      },
      {
         name: "the file, as a ${VAR} reference",
         env: {
            MY_KEY: STORE_KEY,
         },
         file: { store: { secretsKey: "${MY_KEY}" } },
         expect: value(keyId(Buffer.from(STORE_KEY, "hex"))),
      },
   ],
   "store.secretsKeyPrevious": [
      { name: "unset reads with the current key alone", expect: value([]) },
      {
         name: "both keys read",
         env: {
            PUBLISHER_STORE_SECRETS_KEY: STORE_KEY,
            PUBLISHER_STORE_SECRETS_KEY_PREVIOUS: STORE_KEY_PREVIOUS,
         },
         expect: value(
            [
               keyId(Buffer.from(STORE_KEY, "hex")),
               keyId(Buffer.from(STORE_KEY_PREVIOUS, "hex")),
            ].sort(),
         ),
      },
      {
         name: "one repeated byte is refused",
         env: { PUBLISHER_STORE_SECRETS_KEY_PREVIOUS: "0".repeat(64) },
         expect: fails("PUBLISHER_STORE_SECRETS_KEY_PREVIOUS"),
      },
      {
         name: "read alone, for decrypting back to plaintext",
         env: {
            PUBLISHER_STORE_SECRETS_KEY_PREVIOUS: STORE_KEY_PREVIOUS,
         },
         expect: value([keyId(Buffer.from(STORE_KEY_PREVIOUS, "hex"))]),
      },
   ],
   "store.postgresUrl": [
      {
         name: "unset keeps the catalog in publisher.db",
         expect: value(undefined),
      },
      {
         name: "PUBLISHER_STORE_POSTGRES_URL",
         env: { PUBLISHER_STORE_POSTGRES_URL: "postgres://u:p@h:5432/catalog" },
         expect: value("postgres://u:p@h:5432/catalog"),
      },
      {
         name: "blank",
         env: { PUBLISHER_STORE_POSTGRES_URL: " " },
         expect: value(undefined),
      },
      {
         name: "the file refuses the URL itself: a secret there is a ${VAR} reference",
         file: { store: { postgresUrl: "postgres://h/catalog" } },
         expect: fails("a secret in the file must be one ${VAR} reference"),
      },
      {
         name: "the file, as a ${VAR} reference",
         env: { CATALOG_DB_URL: "postgres://h/catalog" },
         file: { store: { postgresUrl: "${CATALOG_DB_URL}" } },
         expect: value("postgres://h/catalog"),
      },
   ],
   "store.backend": [
      {
         name: "unset keeps the store in publisher.db",
         expect: value("duckdb"),
      },
      {
         name: "PUBLISHER_STORE_BACKEND",
         env: { PUBLISHER_STORE_BACKEND: "postgres" },
         expect: value("postgres"),
      },
      {
         name: "the file, under its key",
         file: { store: { backend: "postgres" } },
         expect: value("postgres"),
      },
      {
         name: "a value outside the set fails",
         env: { PUBLISHER_STORE_BACKEND: "mysql" },
         expect: fails(
            'store.backend from PUBLISHER_STORE_BACKEND: expected one of "duckdb" or "postgres", got "mysql"',
         ),
      },
   ],
   "store.onUnusable": [
      { name: "unset", expect: value("refuse") },
      {
         name: "PUBLISHER_STORE_ON_UNUSABLE",
         env: { PUBLISHER_STORE_ON_UNUSABLE: "recreate" },
         expect: value("recreate"),
      },
      {
         name: "any case, with surrounding space",
         env: { PUBLISHER_STORE_ON_UNUSABLE: " Recreate " },
         expect: value("recreate"),
      },
      {
         name: "blank",
         env: { PUBLISHER_STORE_ON_UNUSABLE: " " },
         expect: value("refuse"),
      },
      {
         name: "a value outside the set fails",
         env: { PUBLISHER_STORE_ON_UNUSABLE: "rebuild" },
         expect: fails(
            'store.onUnusable from PUBLISHER_STORE_ON_UNUSABLE: expected one of "refuse" or "recreate", got "rebuild"',
         ),
      },
      {
         name: "the flag",
         argv: ["--store-on-unusable", "recreate"],
         expect: value("recreate"),
      },
      {
         name: "the file, under its key",
         file: { store: { onUnusable: "recreate" } },
         expect: value("recreate"),
      },
   ],
   "store.directory": [
      { name: "unset", expect: value(undefined) },
      {
         name: "PUBLISHER_STORE_DIRECTORY",
         env: { PUBLISHER_STORE_DIRECTORY: "/mnt/store" },
         expect: value("/mnt/store"),
      },
      {
         name: "blank",
         env: { PUBLISHER_STORE_DIRECTORY: "" },
         expect: value(undefined),
      },
      {
         name: "the flag",
         argv: ["--store-directory", "/mnt/store"],
         expect: value("/mnt/store"),
      },
      {
         name: "the file, under its key",
         file: { store: { directory: "publisher_data/.store" } },
         expect: value("publisher_data/.store"),
      },
   ],
   "duckdb.tempDirectory": [
      { name: "unset", expect: value(undefined) },
      {
         name: "PUBLISHER_DUCKDB_TEMP_DIRECTORY",
         env: { PUBLISHER_DUCKDB_TEMP_DIRECTORY: SPILL },
         expect: value(SPILL),
      },
      {
         name: "blank",
         env: { PUBLISHER_DUCKDB_TEMP_DIRECTORY: "" },
         expect: value(undefined),
      },
      {
         name: "a directory that cannot be made fails",
         // Under a file, where no OS can make a directory.
         env: {
            PUBLISHER_DUCKDB_TEMP_DIRECTORY: path.join(
               import.meta.path,
               "spill",
            ),
         },
         expect: fails("PUBLISHER_DUCKDB_TEMP_DIRECTORY"),
      },
   ],
   "ducklake.rowGroupSizeBytes": [
      { name: "unset", expect: value(undefined) },
      {
         name: "PUBLISHER_DUCKLAKE_ROW_GROUP_SIZE_BYTES",
         env: { PUBLISHER_DUCKLAKE_ROW_GROUP_SIZE_BYTES: "16MB" },
         expect: value("16MB"),
      },
      {
         name: "blank",
         env: { PUBLISHER_DUCKLAKE_ROW_GROUP_SIZE_BYTES: "" },
         expect: value(undefined),
      },
      {
         name: "no unit",
         env: { PUBLISHER_DUCKLAKE_ROW_GROUP_SIZE_BYTES: "16" },
         expect: fails("PUBLISHER_DUCKLAKE_ROW_GROUP_SIZE_BYTES"),
      },
   ],
   "ducklake.targetFileSizeBytes": [
      { name: "unset", expect: value(undefined) },
      {
         name: "PUBLISHER_DUCKLAKE_TARGET_FILE_SIZE_BYTES",
         env: { PUBLISHER_DUCKLAKE_TARGET_FILE_SIZE_BYTES: "256MB" },
         expect: value("256MB"),
      },
      {
         name: "blank",
         env: { PUBLISHER_DUCKLAKE_TARGET_FILE_SIZE_BYTES: "" },
         expect: value(undefined),
      },
      {
         name: "not a size",
         env: { PUBLISHER_DUCKLAKE_TARGET_FILE_SIZE_BYTES: "big" },
         expect: fails("PUBLISHER_DUCKLAKE_TARGET_FILE_SIZE_BYTES"),
      },
   ],
   "ducklake.newCatalogFormat": [
      { name: "unset", expect: value("1.1") },
      {
         name: "PUBLISHER_DUCKLAKE_NEW_CATALOG_FORMAT",
         env: { PUBLISHER_DUCKLAKE_NEW_CATALOG_FORMAT: "1.0" },
         expect: value("1.0"),
      },
      {
         name: "blank",
         env: { PUBLISHER_DUCKLAKE_NEW_CATALOG_FORMAT: "" },
         expect: value("1.1"),
      },
      {
         name: "an unknown format",
         env: { PUBLISHER_DUCKLAKE_NEW_CATALOG_FORMAT: "2.0" },
         expect: fails("PUBLISHER_DUCKLAKE_NEW_CATALOG_FORMAT"),
      },
   ],
   "duckdb.storageReadStats": [
      { name: "unset", expect: value(true) },
      {
         name: "PUBLISHER_DUCKDB_STORAGE_READ_STATS",
         env: { PUBLISHER_DUCKDB_STORAGE_READ_STATS: "false" },
         expect: value(false),
      },
      {
         name: "--no-duckdb-storage-read-stats",
         argv: ["--no-duckdb-storage-read-stats"],
         expect: value(false),
      },
      {
         name: "not a boolean",
         env: { PUBLISHER_DUCKDB_STORAGE_READ_STATS: "sometimes" },
         expect: fails("PUBLISHER_DUCKDB_STORAGE_READ_STATS"),
      },
   ],
   "materialize.simulate": [
      { name: "unset", expect: value(false) },
      {
         name: "PUBLISHER_MATERIALIZE_SIMULATE",
         env: { PUBLISHER_MATERIALIZE_SIMULATE: "true" },
         expect: value(true),
      },
      {
         name: "--materialize-simulate",
         argv: ["--materialize-simulate"],
         expect: value(true),
      },
      {
         name: "--no-materialize-simulate over the variable",
         env: { PUBLISHER_MATERIALIZE_SIMULATE: "true" },
         argv: ["--no-materialize-simulate"],
         expect: value(false),
      },
      {
         name: "in the file fails",
         file: { materialize: { simulate: true } },
         expect: fails("it is a variable or a flag only"),
      },
      {
         name: "not a boolean",
         env: { PUBLISHER_MATERIALIZE_SIMULATE: "sometimes" },
         expect: fails("PUBLISHER_MATERIALIZE_SIMULATE"),
      },
   ],
   "materialization.schedulerEnabled": [
      { name: "unset", expect: value(false) },
      {
         name: "PUBLISHER_LOCAL_MATERIALIZATION_SCHEDULER",
         env: SCHEDULER,
         expect: value(true),
      },
      {
         name: "blank",
         env: { PUBLISHER_LOCAL_MATERIALIZATION_SCHEDULER: "" },
         expect: value(false),
      },
      {
         name: "not a boolean",
         env: { PUBLISHER_LOCAL_MATERIALIZATION_SCHEDULER: "local" },
         expect: fails("PUBLISHER_LOCAL_MATERIALIZATION_SCHEDULER"),
      },
   ],
   "materialization.schedulerIntervalMs": [
      { name: "unset", env: SCHEDULER, expect: value(60_000) },
      {
         name: "PUBLISHER_MATERIALIZATION_SCHEDULER_INTERVAL_MS",
         env: {
            ...SCHEDULER,
            PUBLISHER_MATERIALIZATION_SCHEDULER_INTERVAL_MS: "5000",
         },
         expect: value(5000),
      },
      {
         name: "blank",
         env: {
            ...SCHEDULER,
            PUBLISHER_MATERIALIZATION_SCHEDULER_INTERVAL_MS: "",
         },
         expect: value(60_000),
      },
      {
         name: "below a second",
         env: {
            ...SCHEDULER,
            PUBLISHER_MATERIALIZATION_SCHEDULER_INTERVAL_MS: "500",
         },
         expect: fails("PUBLISHER_MATERIALIZATION_SCHEDULER_INTERVAL_MS"),
      },
   ],
   "materialization.runTimeoutSeconds": [
      { name: "unset", expect: value(0) },
      {
         name: "PUBLISHER_MATERIALIZATION_RUN_TIMEOUT_SECONDS",
         env: { PUBLISHER_MATERIALIZATION_RUN_TIMEOUT_SECONDS: "21600" },
         expect: value(21_600),
      },
      {
         name: "blank",
         env: { PUBLISHER_MATERIALIZATION_RUN_TIMEOUT_SECONDS: "" },
         expect: value(0),
      },
      {
         name: "past the longest timer",
         env: { PUBLISHER_MATERIALIZATION_RUN_TIMEOUT_SECONDS: "2147484" },
         expect: fails("PUBLISHER_MATERIALIZATION_RUN_TIMEOUT_SECONDS"),
      },
   ],
   "materialization.schedulerMaxRuns": [
      { name: "unset", env: SCHEDULER, expect: value(4) },
      {
         name: "PUBLISHER_MATERIALIZATION_SCHEDULER_MAX_RUNS",
         env: {
            ...SCHEDULER,
            PUBLISHER_MATERIALIZATION_SCHEDULER_MAX_RUNS: "8",
         },
         expect: value(8),
      },
      {
         name: "0 is no cap",
         env: {
            ...SCHEDULER,
            PUBLISHER_MATERIALIZATION_SCHEDULER_MAX_RUNS: "0",
         },
         expect: value(0),
      },
      {
         name: "blank",
         env: {
            ...SCHEDULER,
            PUBLISHER_MATERIALIZATION_SCHEDULER_MAX_RUNS: "",
         },
         expect: value(4),
      },
      {
         name: "negative",
         env: {
            ...SCHEDULER,
            PUBLISHER_MATERIALIZATION_SCHEDULER_MAX_RUNS: "-1",
         },
         expect: fails("PUBLISHER_MATERIALIZATION_SCHEDULER_MAX_RUNS"),
      },
   ],
   "materialization.resumeOnBoot": [
      { name: "unset", expect: value(true) },
      {
         name: "PUBLISHER_MATERIALIZATION_RESUME_ON_BOOT=false",
         env: { PUBLISHER_MATERIALIZATION_RESUME_ON_BOOT: "false" },
         expect: value(false),
      },
      {
         name: "--no-materialization-resume-on-boot",
         argv: ["--no-materialization-resume-on-boot"],
         expect: value(false),
      },
      {
         name: "in the file",
         file: { materialization: { resumeOnBoot: false } },
         expect: value(false),
      },
      {
         name: "not a boolean",
         env: { PUBLISHER_MATERIALIZATION_RESUME_ON_BOOT: "sometimes" },
         expect: fails("PUBLISHER_MATERIALIZATION_RESUME_ON_BOOT"),
      },
   ],

   // ── allow, authorize, logging, shutdown ───────────────────────────────
   "allow.proxyConnections": [
      { name: "unset", expect: value(false) },
      {
         name: "PUBLISHER_ALLOW_PROXY_CONNECTIONS",
         env: { PUBLISHER_ALLOW_PROXY_CONNECTIONS: "true" },
         expect: value(true),
      },
      {
         name: '"1" fails: it was read as off',
         env: { PUBLISHER_ALLOW_PROXY_CONNECTIONS: "1" },
         expect: fails("PUBLISHER_ALLOW_PROXY_CONNECTIONS=1 is refused"),
      },
      {
         name: '"yes" fails: it was read as off',
         env: { PUBLISHER_ALLOW_PROXY_CONNECTIONS: "yes" },
         expect: fails("PUBLISHER_ALLOW_PROXY_CONNECTIONS=yes is refused"),
      },
      {
         name: "blank",
         env: { PUBLISHER_ALLOW_PROXY_CONNECTIONS: "" },
         expect: value(false),
      },
   ],
   "allow.duckdbSetupSql": [
      { name: "unset", expect: value(false) },
      {
         name: "PUBLISHER_ALLOW_DUCKDB_SETUP_SQL",
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "yes" },
         expect: value(true),
      },
      {
         name: "blank",
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "" },
         expect: value(false),
      },
      {
         name: "not a boolean",
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "sure" },
         expect: fails("PUBLISHER_ALLOW_DUCKDB_SETUP_SQL"),
      },
   ],
   "allow.unverifiedSshHostKey": [
      {
         name: "unset",
         expect: value({ atConnect: false, atConfigLoad: "accepted" }),
      },
      {
         name: "PUBLISHER_ALLOW_UNVERIFIED_SSH_HOST_KEY",
         env: { PUBLISHER_ALLOW_UNVERIFIED_SSH_HOST_KEY: "yes" },
         expect: value({ atConnect: true, atConfigLoad: "accepted" }),
      },
      {
         name: "blank",
         env: { PUBLISHER_ALLOW_UNVERIFIED_SSH_HOST_KEY: "" },
         expect: value({ atConnect: false, atConfigLoad: "accepted" }),
      },
      {
         name: "a typo fails",
         env: { PUBLISHER_ALLOW_UNVERIFIED_SSH_HOST_KEY: "ture" },
         expect: fails("PUBLISHER_ALLOW_UNVERIFIED_SSH_HOST_KEY"),
      },
   ],
   "allow.s3CredentialChain": [
      { name: "unset", expect: value("any") },
      {
         name: "S3_CREDENTIAL_CHAIN_POLICY",
         env: { S3_CREDENTIAL_CHAIN_POLICY: "off" },
         expect: value("off"),
      },
      {
         name: "any case",
         env: { S3_CREDENTIAL_CHAIN_POLICY: " Destinations-Only " },
         expect: value("destinations-only"),
      },
      {
         name: "blank",
         env: { S3_CREDENTIAL_CHAIN_POLICY: "" },
         expect: value("any"),
      },
      {
         name: "an unknown policy",
         env: { S3_CREDENTIAL_CHAIN_POLICY: "none" },
         expect: fails("S3_CREDENTIAL_CHAIN_POLICY"),
      },
   ],
   "allow.azureCredentialChain": [
      { name: "unset", expect: value("any") },
      {
         name: "PUBLISHER_ALLOW_AZURE_CREDENTIAL_CHAIN",
         env: { PUBLISHER_ALLOW_AZURE_CREDENTIAL_CHAIN: "destinations-only" },
         expect: value("destinations-only"),
      },
      {
         name: "an unknown policy",
         env: { PUBLISHER_ALLOW_AZURE_CREDENTIAL_CHAIN: "none" },
         expect: fails("PUBLISHER_ALLOW_AZURE_CREDENTIAL_CHAIN"),
      },
   ],
   "auth.bearerTokens": [
      { name: "unset asks for no token", expect: value([]) },
      {
         name: "PUBLISHER_AUTH_BEARER_TOKENS, one token",
         env: { PUBLISHER_AUTH_BEARER_TOKENS: "tok_0123456789abcdef" },
         expect: value(["tok_0123456789abcdef"]),
      },
      {
         name: "several, separated by commas",
         env: {
            PUBLISHER_AUTH_BEARER_TOKENS:
               "tok_0123456789abcdef , other-0123456789abcd==",
         },
         expect: value(["tok_0123456789abcdef", "other-0123456789abcd=="]),
      },
      {
         name: "blank",
         env: { PUBLISHER_AUTH_BEARER_TOKENS: " " },
         expect: value([]),
      },
      {
         name: "a token under 16 characters",
         env: { PUBLISHER_AUTH_BEARER_TOKENS: "short" },
         expect: fails("PUBLISHER_AUTH_BEARER_TOKENS"),
      },
      {
         name: "a character outside the token alphabet",
         env: { PUBLISHER_AUTH_BEARER_TOKENS: "tok_0123456789abcdef!" },
         expect: fails("PUBLISHER_AUTH_BEARER_TOKENS"),
      },
      {
         name: "the file refuses the token itself: a secret there is a ${VAR} reference",
         file: { auth: { bearerTokens: "tok_0123456789abcdef" } },
         expect: fails("a secret in the file must be one ${VAR} reference"),
      },
      {
         name: "the file, as a ${VAR} reference",
         env: { MY_TOKENS: "tok_0123456789abcdef" },
         file: { auth: { bearerTokens: "${MY_TOKENS}" } },
         expect: value(["tok_0123456789abcdef"]),
      },
   ],
   "auth.metricsOpen": [
      { name: "unset: /metrics needs the token", expect: value(false) },
      {
         name: "PUBLISHER_AUTH_METRICS_OPEN",
         env: { PUBLISHER_AUTH_METRICS_OPEN: "true" },
         expect: value(true),
      },
      {
         name: "the file",
         file: { auth: { metricsOpen: true } },
         expect: value(true),
      },
      {
         name: "not a boolean",
         env: { PUBLISHER_AUTH_METRICS_OPEN: "sometimes" },
         expect: fails("PUBLISHER_AUTH_METRICS_OPEN"),
      },
   ],
   "authorize.bypassSecret": [
      { name: "unset turns the bypass off", expect: value(false) },
      {
         name: "PUBLISHER_BYPASS_AUTHORIZE_SECRET",
         env: { PUBLISHER_BYPASS_AUTHORIZE_SECRET: "s3cret" },
         expect: value(true),
      },
      {
         name: "the variable is trimmed",
         env: { PUBLISHER_BYPASS_AUTHORIZE_SECRET: " s3cret " },
         expect: value(true),
      },
      {
         name: "another secret does not match",
         env: { PUBLISHER_BYPASS_AUTHORIZE_SECRET: "other" },
         expect: value(false),
      },
      {
         name: "blank",
         env: { PUBLISHER_BYPASS_AUTHORIZE_SECRET: "" },
         expect: value(false),
      },
      {
         name: "whitespace only is unset",
         env: { PUBLISHER_BYPASS_AUTHORIZE_SECRET: "   " },
         expect: value(false),
      },
   ],
   "authorize.bypassSecretPrevious": [
      {
         name: "unset: only the current secret is accepted",
         env: { PUBLISHER_AUTHORIZE_BYPASS_SECRET: "new" },
         expect: value(false),
      },
      {
         name: "PUBLISHER_AUTHORIZE_BYPASS_SECRET_PREVIOUS",
         env: {
            PUBLISHER_AUTHORIZE_BYPASS_SECRET: "new",
            PUBLISHER_AUTHORIZE_BYPASS_SECRET_PREVIOUS: "old",
         },
         expect: value(true),
      },
      {
         name: "ignored while the current secret is unset",
         env: { PUBLISHER_AUTHORIZE_BYPASS_SECRET_PREVIOUS: "old" },
         expect: value(false),
      },
   ],
   "logging.level": [
      { name: "unset", expect: value("debug") },
      { name: "LOG_LEVEL", env: { LOG_LEVEL: "info" }, expect: value("info") },
      { name: "any case", env: { LOG_LEVEL: "WARN" }, expect: value("warn") },
      { name: "blank", env: { LOG_LEVEL: "" }, expect: value("debug") },
      {
         name: "surrounding whitespace is trimmed, where it used to be unknown",
         env: { LOG_LEVEL: " info" },
         expect: value("info"),
      },
      {
         name: "an unknown level fails",
         env: { LOG_LEVEL: "loud" },
         expect: fails("LOG_LEVEL"),
      },
   ],
   "logging.responseBodiesEnabled": [
      { name: "unset", expect: value(true) },
      {
         name: "DISABLE_RESPONSE_LOGGING=true",
         env: { DISABLE_RESPONSE_LOGGING: "true" },
         expect: value(false),
      },
      {
         name: "DISABLE_RESPONSE_LOGGING=1",
         env: { DISABLE_RESPONSE_LOGGING: "1" },
         expect: value(false),
      },
      {
         name: '"yes" fails: it did not disable',
         env: { DISABLE_RESPONSE_LOGGING: "yes" },
         expect: fails("DISABLE_RESPONSE_LOGGING=yes is refused"),
      },
      {
         name: "blank",
         env: { DISABLE_RESPONSE_LOGGING: "" },
         expect: value(true),
      },
   ],
   "tracing.sqlStatementsEnabled": [
      { name: "unset", expect: value(false) },
      {
         name: "true",
         env: { PUBLISHER_TRACING_SQL_STATEMENTS_ENABLED: "true" },
         expect: value(true),
      },
      {
         name: "the flag",
         argv: ["--tracing-sql-statements-enabled"],
         expect: value(true),
      },
      {
         name: "a misspelling fails",
         env: { PUBLISHER_TRACING_SQL_STATEMENTS_ENABLED: "flase" },
         expect: fails("PUBLISHER_TRACING_SQL_STATEMENTS_ENABLED"),
      },
   ],
   "shutdown.drainDurationSeconds": [
      { name: "unset", expect: value(0) },
      {
         name: "SHUTDOWN_DRAIN_DURATION_SECONDS",
         env: { SHUTDOWN_DRAIN_DURATION_SECONDS: "5" },
         expect: value(5),
      },
      {
         name: "--shutdown_drain_duration_seconds",
         argv: ["--shutdown_drain_duration_seconds", "7"],
         expect: value(7),
      },
      {
         name: "the flag wins over the variable",
         env: { SHUTDOWN_DRAIN_DURATION_SECONDS: "5" },
         argv: ["--shutdown_drain_duration_seconds", "7"],
         expect: value(7),
      },
      {
         name: "blank",
         env: { SHUTDOWN_DRAIN_DURATION_SECONDS: "" },
         expect: value(0),
      },
      {
         name: "not a number fails",
         env: { SHUTDOWN_DRAIN_DURATION_SECONDS: "abc" },
         expect: fails("SHUTDOWN_DRAIN_DURATION_SECONDS"),
      },
   ],
   "shutdown.gracefulCloseTimeoutSeconds": [
      { name: "unset", expect: value(0) },
      {
         name: "SHUTDOWN_GRACEFUL_CLOSE_TIMEOUT_SECONDS",
         env: { SHUTDOWN_GRACEFUL_CLOSE_TIMEOUT_SECONDS: "5" },
         expect: value(5),
      },
      {
         name: "--shutdown_graceful_close_timeout_seconds",
         argv: ["--shutdown_graceful_close_timeout_seconds", "7"],
         expect: value(7),
      },
      {
         name: "blank",
         env: { SHUTDOWN_GRACEFUL_CLOSE_TIMEOUT_SECONDS: "" },
         expect: value(0),
      },
      {
         name: "not a number fails",
         env: { SHUTDOWN_GRACEFUL_CLOSE_TIMEOUT_SECONDS: "abc" },
         expect: fails("SHUTDOWN_GRACEFUL_CLOSE_TIMEOUT_SECONDS"),
      },
   ],
   // In milliseconds: what the shutdown waits.
   "shutdown.runDrainSeconds": [
      { name: "unset waits for no run to finish", expect: value(0) },
      {
         name: "PUBLISHER_SHUTDOWN_RUN_DRAIN_SECONDS",
         env: { PUBLISHER_SHUTDOWN_RUN_DRAIN_SECONDS: "30" },
         expect: value(30_000),
      },
      {
         name: "--shutdown-run-drain-seconds",
         argv: ["--shutdown-run-drain-seconds", "45"],
         expect: value(45_000),
      },
      {
         name: "negative fails",
         env: { PUBLISHER_SHUTDOWN_RUN_DRAIN_SECONDS: "-1" },
         expect: fails("PUBLISHER_SHUTDOWN_RUN_DRAIN_SECONDS"),
      },
   ],
   "shutdown.runCancelSeconds": [
      { name: "unset waits 10 s for runs to unwind", expect: value(10_000) },
      {
         name: "PUBLISHER_SHUTDOWN_RUN_CANCEL_SECONDS",
         env: { PUBLISHER_SHUTDOWN_RUN_CANCEL_SECONDS: "0" },
         expect: value(0),
      },
      {
         name: "--shutdown-run-cancel-seconds",
         argv: ["--shutdown-run-cancel-seconds", "20"],
         expect: value(20_000),
      },
      {
         name: "not a number fails",
         env: { PUBLISHER_SHUTDOWN_RUN_CANCEL_SECONDS: "abc" },
         expect: fails("PUBLISHER_SHUTDOWN_RUN_CANCEL_SECONDS"),
      },
   ],

   // ── retrieval ─────────────────────────────────────────────────────────
   "retrieval.embedding.apiKey": [
      { name: "unset turns semantic search off", expect: value(null) },
      {
         name: "EMBEDDING_API_KEY",
         env: { EMBEDDING_API_KEY: "sk-1" },
         expect: value("sk-1"),
      },
      {
         name: "trimmed",
         env: { EMBEDDING_API_KEY: " sk-1 " },
         expect: value("sk-1"),
      },
      { name: "blank", env: { EMBEDDING_API_KEY: "" }, expect: value(null) },
      {
         name: "whitespace only is unset",
         env: { EMBEDDING_API_KEY: "   " },
         expect: value(null),
      },
   ],
   "retrieval.embedding.model": [
      { name: "unset", env: KEY, expect: value("text-embedding-3-small") },
      {
         name: "EMBEDDING_MODEL",
         env: { ...KEY, EMBEDDING_MODEL: "m1" },
         expect: value("m1"),
      },
      {
         name: "the file",
         env: KEY,
         file: { retrieval: { embedding: { model: "m2" } } },
         expect: value("m2"),
      },
      {
         name: "the file and an old EMBEDDING_MODEL that differ fail",
         env: { ...KEY, EMBEDDING_MODEL: "m1" },
         file: { retrieval: { embedding: { model: "m2" } } },
         expect: fails("given different values under its old and new names"),
      },
      {
         name: "blank",
         env: { ...KEY, EMBEDDING_MODEL: "" },
         expect: value("text-embedding-3-small"),
      },
      {
         name: "a model that is not a string fails",
         env: KEY,
         file: { retrieval: { embedding: { model: 5 } } },
         expect: fails("retrieval.embedding.model"),
      },
      {
         name: "a ${VAR} that is not set fails, like any value that cannot be read",
         env: KEY,
         file: {
            retrieval: { embedding: { model: "${UNSET_EMBEDDING_MODEL}" } },
         },
         expect: fails("${UNSET_EMBEDDING_MODEL} is not set"),
      },
      {
         name: "a rejected retrieval block's model is not used",
         env: KEY,
         file: REJECTED_RETRIEVAL({ model: "m2" }),
         expect: value("text-embedding-3-small"),
      },
   ],
   "retrieval.embedding.baseUrl": [
      { name: "unset", env: KEY, expect: value("https://api.openai.com/v1") },
      {
         name: "EMBEDDING_API_BASE, without its trailing slash",
         env: { ...KEY, EMBEDDING_API_BASE: "http://e.example/v1/" },
         expect: value("http://e.example/v1"),
      },
      {
         name: "the file and an old EMBEDDING_API_BASE that differ fail",
         env: { ...KEY, EMBEDDING_API_BASE: "http://e.example/v1" },
         file: { retrieval: { embedding: { baseUrl: "http://f.example/v1" } } },
         expect: fails("given different values under its old and new names"),
      },
      {
         name: "blank",
         env: { ...KEY, EMBEDDING_API_BASE: "" },
         expect: value("https://api.openai.com/v1"),
      },
      {
         name: "not a URL",
         env: { ...KEY, EMBEDDING_API_BASE: "not a url" },
         expect: fails("PUBLISHER_RETRIEVAL_EMBEDDING_BASE_URL"),
      },
      {
         name: "a rejected retrieval block's base URL is not used",
         env: KEY,
         file: REJECTED_RETRIEVAL({ baseUrl: "http://f.example/v1" }),
         expect: value("https://api.openai.com/v1"),
      },
   ],
   "retrieval.embedding.dimensions": [
      { name: "unset", env: KEY, expect: value(undefined) },
      {
         name: "EMBEDDING_DIMENSIONS",
         env: { ...KEY, EMBEDDING_DIMENSIONS: "256" },
         expect: value(256),
      },
      {
         name: "the file and an old EMBEDDING_DIMENSIONS that differ fail",
         env: { ...KEY, EMBEDDING_DIMENSIONS: "256" },
         file: { retrieval: { embedding: { dimensions: 512 } } },
         expect: fails("given different values under its old and new names"),
      },
      {
         name: "blank",
         env: { ...KEY, EMBEDDING_DIMENSIONS: "" },
         expect: value(undefined),
      },
      {
         name: "0 is refused",
         env: { ...KEY, EMBEDDING_DIMENSIONS: "0" },
         expect: fails("EMBEDDING_DIMENSIONS"),
      },
      {
         name: "not a number",
         env: { ...KEY, EMBEDDING_DIMENSIONS: "wide" },
         expect: fails("EMBEDDING_DIMENSIONS"),
      },
      {
         name: "a rejected retrieval block's dimensions are not used",
         env: KEY,
         file: REJECTED_RETRIEVAL({ dimensions: 512 }),
         expect: value(undefined),
      },
   ],
   "retrieval.embedding.minSimilarity": [
      { name: "unset", env: KEY, expect: value(0.2) },
      {
         name: "EMBEDDING_MIN_SIMILARITY",
         env: { ...KEY, EMBEDDING_MIN_SIMILARITY: "0.35" },
         expect: value(0.35),
      },
      {
         name: "blank",
         env: { ...KEY, EMBEDDING_MIN_SIMILARITY: "" },
         expect: value(0.2),
      },
      {
         name: "1 is refused",
         env: { ...KEY, EMBEDDING_MIN_SIMILARITY: "1" },
         expect: fails("EMBEDDING_MIN_SIMILARITY"),
      },
      {
         name: "not a number",
         env: { ...KEY, EMBEDDING_MIN_SIMILARITY: "close" },
         expect: fails("EMBEDDING_MIN_SIMILARITY"),
      },
   ],
   "retrieval.embedding.connectionSchemaIndexingEnabled": [
      { name: "unset", expect: value(false) },
      {
         name: "EMBEDDING_INDEX_CONNECTION_SCHEMA",
         env: { EMBEDDING_INDEX_CONNECTION_SCHEMA: "true" },
         expect: value(true),
      },
      {
         name: "blank",
         env: { EMBEDDING_INDEX_CONNECTION_SCHEMA: "" },
         expect: value(false),
      },
      {
         name: "not a boolean",
         env: { EMBEDDING_INDEX_CONNECTION_SCHEMA: "schemas" },
         expect: fails("EMBEDDING_INDEX_CONNECTION_SCHEMA"),
      },
   ],
   "retrieval.llm.apiKey": [
      { name: "unset turns the LLM off", expect: value(null) },
      {
         name: "LLM_API_KEY",
         env: { LLM_API_KEY: "sk-2" },
         expect: value("sk-2"),
      },
      {
         name: "trimmed",
         env: { LLM_API_KEY: " sk-2 " },
         expect: value("sk-2"),
      },
      { name: "blank", env: { LLM_API_KEY: "" }, expect: value(null) },
      {
         name: "whitespace only is unset",
         env: { LLM_API_KEY: "   " },
         expect: value(null),
      },
   ],
   "retrieval.llm.provider": [
      { name: "unset turns every LLM feature off", expect: value(null) },
      { name: "the file", file: LLM(), expect: value("anthropic") },
      {
         name: "PUBLISHER_RETRIEVAL_LLM_PROVIDER, with the file's model",
         env: { PUBLISHER_RETRIEVAL_LLM_PROVIDER: "openai" },
         file: { retrieval: { llm: { model: "m" } } },
         expect: value("openai"),
      },
      {
         name: "the variable over the file",
         env: { PUBLISHER_RETRIEVAL_LLM_PROVIDER: "ollama" },
         file: LLM(),
         expect: value("ollama"),
      },
      {
         name: "blank is unset",
         env: { PUBLISHER_RETRIEVAL_LLM_PROVIDER: "" },
         file: LLM(),
         expect: value("anthropic"),
      },
      {
         name: "a variable that switches the provider is checked against the file's other fields, naming each source",
         env: { PUBLISHER_RETRIEVAL_LLM_PROVIDER: "vertex" },
         file: LLM(),
         expect: fails(
            "Given: retrieval.llm.provider from PUBLISHER_RETRIEVAL_LLM_PROVIDER; retrieval.llm.model from ",
         ),
      },
      {
         name: "not a provider",
         env: { PUBLISHER_RETRIEVAL_LLM_PROVIDER: "cohere" },
         expect: fails(
            "retrieval.llm.provider from PUBLISHER_RETRIEVAL_LLM_PROVIDER",
         ),
      },
      {
         name: "not a provider, in the file",
         file: LLM({ provider: "cohere" }),
         expect: fails("retrieval.llm.provider from "),
      },
   ],
   "retrieval.llm.model": [
      { name: "the file", file: LLM(), expect: value("m") },
      {
         name: "PUBLISHER_RETRIEVAL_LLM_MODEL over the file",
         env: { PUBLISHER_RETRIEVAL_LLM_MODEL: "m2" },
         file: LLM(),
         expect: value("m2"),
      },
      {
         name: "from variables alone",
         env: {
            PUBLISHER_RETRIEVAL_LLM_PROVIDER: "anthropic",
            PUBLISHER_RETRIEVAL_LLM_MODEL: "m3",
         },
         expect: value("m3"),
      },
      {
         name: "a provider without one fails",
         file: { retrieval: { llm: { provider: "anthropic" } } },
         expect: fails("retrieval.llm.model"),
      },
   ],
   "retrieval.llm.baseUrl": [
      { name: "unset is the provider's", file: LLM(), expect: value(null) },
      {
         name: "the file, without its trailing slash",
         file: LLM({ baseUrl: "http://l.example/v1/" }),
         expect: value("http://l.example/v1"),
      },
      {
         name: "PUBLISHER_RETRIEVAL_LLM_BASE_URL over the file",
         env: { PUBLISHER_RETRIEVAL_LLM_BASE_URL: "http://v.example/v1" },
         file: LLM({ baseUrl: "http://l.example/v1" }),
         expect: value("http://v.example/v1"),
      },
      {
         name: "openai-compatible without one fails",
         file: LLM({ provider: "openai-compatible" }),
         expect: fails("retrieval.llm.baseUrl"),
      },
      {
         name: "openai-compatible with one from the variable",
         env: { PUBLISHER_RETRIEVAL_LLM_BASE_URL: "http://v.example/v1" },
         file: LLM({ provider: "openai-compatible" }),
         expect: value("http://v.example/v1"),
      },
      {
         name: "not a URL",
         env: { PUBLISHER_RETRIEVAL_LLM_BASE_URL: "nowhere" },
         file: LLM(),
         expect: fails("retrieval.llm.baseUrl"),
      },
   ],
   "retrieval.llm.projectId": [
      {
         name: "the file",
         file: { retrieval: { llm: VERTEX_LLM } },
         expect: value("p"),
      },
      {
         name: "PUBLISHER_RETRIEVAL_LLM_PROJECT_ID over the file",
         env: { PUBLISHER_RETRIEVAL_LLM_PROJECT_ID: "p2" },
         file: { retrieval: { llm: VERTEX_LLM } },
         expect: value("p2"),
      },
      {
         name: "vertex without one fails",
         file: LLM({ provider: "vertex", location: "l" }),
         expect: fails("needs projectId and location"),
      },
   ],
   "retrieval.llm.location": [
      {
         name: "the file",
         file: { retrieval: { llm: VERTEX_LLM } },
         expect: value("l"),
      },
      {
         name: "PUBLISHER_RETRIEVAL_LLM_LOCATION completes the file's vertex block",
         env: { PUBLISHER_RETRIEVAL_LLM_LOCATION: "europe-west4" },
         file: LLM({ provider: "vertex", projectId: "p" }),
         expect: value("europe-west4"),
      },
   ],
   "retrieval.llm.timeoutMs": [
      { name: "no provider, so no LLM", expect: value(null) },
      { name: "unset, with a provider", file: LLM(), expect: value(30000) },
      { name: "the file", file: LLM({ timeoutMs: 1000 }), expect: value(1000) },
      {
         name: "PUBLISHER_RETRIEVAL_LLM_TIMEOUT_MS over the file",
         env: { PUBLISHER_RETRIEVAL_LLM_TIMEOUT_MS: "2000" },
         file: LLM({ timeoutMs: 1000 }),
         expect: value(2000),
      },
      {
         name: "zero",
         env: { PUBLISHER_RETRIEVAL_LLM_TIMEOUT_MS: "0" },
         file: LLM(),
         expect: fails("PUBLISHER_RETRIEVAL_LLM_TIMEOUT_MS"),
      },
      {
         name: "not a number",
         env: { PUBLISHER_RETRIEVAL_LLM_TIMEOUT_MS: "soon" },
         file: LLM(),
         expect: fails("PUBLISHER_RETRIEVAL_LLM_TIMEOUT_MS"),
      },
   ],
   "retrieval.llm.concurrency": [
      { name: "unset, with a provider", file: LLM(), expect: value(4) },
      {
         name: "PUBLISHER_RETRIEVAL_LLM_CONCURRENCY",
         env: { PUBLISHER_RETRIEVAL_LLM_CONCURRENCY: "8" },
         file: LLM(),
         expect: value(8),
      },
      {
         name: "zero",
         file: LLM({ concurrency: 0 }),
         expect: fails("retrieval.llm.concurrency"),
      },
   ],
   "retrieval.llm.maxCallsPerSync": [
      { name: "unset, with a provider", file: LLM(), expect: value(300) },
      {
         name: "PUBLISHER_RETRIEVAL_LLM_MAX_CALLS_PER_SYNC",
         env: { PUBLISHER_RETRIEVAL_LLM_MAX_CALLS_PER_SYNC: "50" },
         file: LLM(),
         expect: value(50),
      },
      {
         name: "not a number",
         env: { PUBLISHER_RETRIEVAL_LLM_MAX_CALLS_PER_SYNC: "many" },
         file: LLM(),
         expect: fails("PUBLISHER_RETRIEVAL_LLM_MAX_CALLS_PER_SYNC"),
      },
   ],
   "retrieval.llm.maxCallsPerRequest": [
      { name: "unset, with a provider", file: LLM(), expect: value(20) },
      {
         name: "the file",
         file: LLM({ maxCallsPerRequest: 5 }),
         expect: value(5),
      },
      {
         name: "PUBLISHER_RETRIEVAL_LLM_MAX_CALLS_PER_REQUEST over the file",
         env: { PUBLISHER_RETRIEVAL_LLM_MAX_CALLS_PER_REQUEST: "10" },
         file: LLM({ maxCallsPerRequest: 5 }),
         expect: value(10),
      },
   ],
   "retrieval.embedding.provider": [
      { name: "unset", expect: value(null) },
      {
         name: "the file",
         file: EMBEDDING({ provider: "ollama", model: "nomic-embed-text" }),
         expect: value("ollama"),
      },
      {
         name: "PUBLISHER_RETRIEVAL_EMBEDDING_PROVIDER, with the file's model",
         env: { PUBLISHER_RETRIEVAL_EMBEDDING_PROVIDER: "google" },
         file: EMBEDDING({ model: "gemini-embedding-001" }),
         expect: value("google"),
      },
      {
         name: "a provider that needs a model, with only an old EMBEDDING_MODEL, fails naming it",
         env: {
            PUBLISHER_RETRIEVAL_EMBEDDING_PROVIDER: "google",
            EMBEDDING_MODEL: "text-embedding-3-small",
         },
         expect: fails(
            "retrieval.embedding.model from EMBEDDING_MODEL, which a google or vertex provider does not read",
         ),
      },
      {
         name: "anthropic has no embeddings API",
         env: { PUBLISHER_RETRIEVAL_EMBEDDING_PROVIDER: "anthropic" },
         expect: fails("PUBLISHER_RETRIEVAL_EMBEDDING_PROVIDER"),
      },
   ],
   "retrieval.embedding.projectId": [
      {
         name: "PUBLISHER_RETRIEVAL_EMBEDDING_PROJECT_ID completes the file's vertex block",
         env: { PUBLISHER_RETRIEVAL_EMBEDDING_PROJECT_ID: "p" },
         file: EMBEDDING({ provider: "vertex", model: "e", location: "l" }),
         expect: value("p"),
      },
      {
         name: "vertex without one fails",
         file: EMBEDDING({ provider: "vertex", model: "e", location: "l" }),
         expect: fails("needs projectId and location"),
      },
   ],
   "retrieval.embedding.location": [
      {
         name: "the file",
         file: EMBEDDING({
            provider: "vertex",
            model: "e",
            projectId: "p",
            location: "l",
         }),
         expect: value("l"),
      },
   ],
   "retrieval.embedding.credentialFile": [
      { name: "unset", expect: value(null) },
      {
         name: "the file",
         file: EMBEDDING({ credentialFile: "/run/secrets/retrieval.json" }),
         expect: value(path.resolve("/run/secrets/retrieval.json")),
      },
      {
         name: "PUBLISHER_RETRIEVAL_EMBEDDING_CREDENTIAL_FILE over the file",
         env: {
            PUBLISHER_RETRIEVAL_EMBEDDING_CREDENTIAL_FILE:
               "/run/secrets/b.json",
         },
         file: EMBEDDING({ credentialFile: "/run/secrets/a.json" }),
         expect: value(path.resolve("/run/secrets/b.json")),
      },
      {
         name: "the flag",
         argv: ["--retrieval-embedding-credential-file", "/run/secrets/c.json"],
         expect: value(path.resolve("/run/secrets/c.json")),
      },
      {
         name: "an empty one in the file fails",
         file: EMBEDDING({ credentialFile: "" }),
         expect: fails("retrieval.embedding.credentialFile"),
      },
   ],
   "retrieval.llm.credentialFile": [
      { name: "unset", file: LLM(), expect: value(null) },
      {
         name: "the file",
         file: LLM({ credentialFile: "/run/secrets/retrieval.json" }),
         expect: value(path.resolve("/run/secrets/retrieval.json")),
      },
      {
         name: "PUBLISHER_RETRIEVAL_LLM_CREDENTIAL_FILE over the file",
         env: {
            PUBLISHER_RETRIEVAL_LLM_CREDENTIAL_FILE: "/run/secrets/b.json",
         },
         file: LLM({ credentialFile: "/run/secrets/a.json" }),
         expect: value(path.resolve("/run/secrets/b.json")),
      },
      {
         name: "without a provider fails",
         env: {
            PUBLISHER_RETRIEVAL_LLM_CREDENTIAL_FILE: "/run/secrets/b.json",
         },
         expect: fails("retrieval.llm.provider"),
      },
   ],
   "retrieval.embedding.queryPrefix": [
      { name: "unset", expect: value("") },
      {
         name: "the file, its trailing space kept",
         file: EMBEDDING({ queryPrefix: "search_query: " }),
         expect: value("search_query: "),
      },
      {
         name: "PUBLISHER_RETRIEVAL_EMBEDDING_QUERY_PREFIX, its trailing space kept",
         env: { PUBLISHER_RETRIEVAL_EMBEDDING_QUERY_PREFIX: "q: " },
         expect: value("q: "),
      },
   ],
   "retrieval.embedding.documentPrefix": [
      { name: "unset", expect: value("") },
      {
         name: "PUBLISHER_RETRIEVAL_EMBEDDING_DOCUMENT_PREFIX over the file",
         env: { PUBLISHER_RETRIEVAL_EMBEDDING_DOCUMENT_PREFIX: "d: " },
         file: EMBEDDING({ documentPrefix: "search_document: " }),
         expect: value("d: "),
      },
   ],
   "retrieval.embedding.timeoutMs": [
      { name: "unset", expect: value(30000) },
      {
         name: "the file",
         file: EMBEDDING({ timeoutMs: 120000 }),
         expect: value(120000),
      },
      {
         name: "PUBLISHER_RETRIEVAL_EMBEDDING_TIMEOUT_MS over the file",
         env: { PUBLISHER_RETRIEVAL_EMBEDDING_TIMEOUT_MS: "90000" },
         file: EMBEDDING({ timeoutMs: 120000 }),
         expect: value(90000),
      },
      {
         name: "--retrieval-embedding-timeout-ms",
         argv: ["--retrieval-embedding-timeout-ms", "60000"],
         expect: value(60000),
      },
      {
         name: "zero",
         env: { PUBLISHER_RETRIEVAL_EMBEDDING_TIMEOUT_MS: "0" },
         expect: fails("PUBLISHER_RETRIEVAL_EMBEDDING_TIMEOUT_MS"),
      },
      {
         name: "not a number in the file",
         file: EMBEDDING({ timeoutMs: "soon" }),
         expect: fails("retrieval.embedding.timeoutMs"),
      },
   ],
   "retrieval.dimensionValues.enabled": [
      { name: "unset", expect: value(true) },
      {
         name: "the file",
         file: { retrieval: { dimensionValues: { enabled: false } } },
         expect: value(false),
      },
      {
         name: "PUBLISHER_RETRIEVAL_DIMENSION_VALUES_ENABLED over the file",
         env: { PUBLISHER_RETRIEVAL_DIMENSION_VALUES_ENABLED: "false" },
         file: { retrieval: { dimensionValues: { enabled: true } } },
         expect: value(false),
      },
      {
         name: "a string in the file is still refused, naming what the file takes",
         file: { retrieval: { dimensionValues: { enabled: "false" } } },
         expect: fails(
            'expected true or false as a JSON boolean, not a string, got "false"',
         ),
      },
   ],
   "retrieval.dimensionValues.givens": [
      { name: "unset", expect: value({}) },
      {
         name: "the file, one value read as a list of one",
         file: {
            retrieval: {
               dimensionValues: { givens: { reports: { REPORT_ID: 7 } } },
            },
         },
         expect: value({ reports: { REPORT_ID: [7] } }),
      },
      {
         name: "a given with no value is refused",
         file: {
            retrieval: {
               dimensionValues: { givens: { reports: { REPORT_ID: [] } } },
            },
         },
         expect: fails("retrieval.dimensionValues.givens.reports.REPORT_ID"),
      },
   ],
};

/** Read one case: its value and warnings, or the message it failed with. */
function outcome(
   key: string,
   input: SettingsInput,
):
   | { value: unknown; warns: string[]; refusable: string[] }
   | { fails: string } {
   try {
      return withSettings(input, (context) => {
         const current = Settings.current();
         const startup = current.fileError
            ? [current.fileError]
            : current.errors();
         if (startup.length > 0) {
            return { fails: startup.map((error) => error.message).join("\n") };
         }
         return {
            value: PROBES[key](context),
            // An old name in use is deprecated from step 2; settings.spec.ts
            // checks those warnings, so a row here names only the others: a
            // removed setting's, and any other, which step 3 makes a failure.
            warns: current.warnings
               .filter((warning) => warning.kind === "retired")
               .map((warning) => warning.message),
            refusable: current.warnings
               .filter((warning) => warning.kind === undefined)
               .map((warning) => warning.message),
         };
      });
   } catch (error) {
      return { fails: error instanceof Error ? error.message : String(error) };
   }
}

describe("settings contract", () => {
   it("has a probe for every row, and a row for every probe", () => {
      expect(Object.keys(CONTRACT).sort()).toEqual(Object.keys(PROBES).sort());
   });

   it("has rows for every registered setting", () => {
      // The retrieval block is parsed whole by settings/retrieval_config.ts, whose own
      // spec covers it; its leaves the registry reads have rows here.
      const unpinned = REGISTRY.map((entry) => entry.key).filter(
         (key) => !(key in CONTRACT),
      );
      expect(unpinned).toEqual(["retrieval"]);
   });

   for (const [key, cases] of Object.entries(CONTRACT)) {
      describe(key, () => {
         for (const { name, expect: expected, ...input } of cases) {
            it(name, () => {
               const actual = outcome(key, input);
               if ("fails" in expected) {
                  expect(actual).toHaveProperty("fails");
                  expect((actual as { fails: string }).fails).toContain(
                     expected.fails,
                  );
                  return;
               }
               expect(actual).toHaveProperty("value");
               const read = actual as {
                  value: unknown;
                  warns: string[];
                  refusable: string[];
               };
               expect(read.value).toEqual(expected.value);
               expect(read.refusable).toEqual([]);
               if (expected.warns === undefined) {
                  expect(read.warns).toEqual([]);
               } else {
                  expect(read.warns.join("\n")).toContain(expected.warns);
               }
            });
         }
      });
   }
});

/**
 * Rules that relate settings to each other stay where they are today
 * (server_apis.ts, the memory governor's check in config.ts); these rows pin
 * the server APIs' rules, which read two settings and the admin variables.
 */
describe("settings contract: the server APIs' cross-setting rules", () => {
   const check = (input: SettingsInput): Expected => {
      try {
         withSettings(input, () => assertServerApis(getServerApiSettings()));
         return { value: "starts" };
      } catch (error) {
         return {
            fails: error instanceof Error ? error.message : String(error),
         };
      }
   };

   it("role admin with the admin API off is refused", () => {
      expect(
         check({
            env: {
               PUBLISHER_ROLE: "admin",
               PUBLISHER_ADMIN_API_ENABLED: "false",
            },
         }),
      ).toEqual(
         fails(
            "role is admin and adminApiEnabled is false, so there is nothing to run.",
         ),
      );
   });

   it("an admin port with the admin API off is refused", () => {
      const result = check({
         env: {
            PUBLISHER_ADMIN_API_ENABLED: "false",
            PUBLISHER_ADMIN_PORT: "4100",
         },
      });
      expect((result as { fails: string }).fails).toContain(
         "PUBLISHER_ADMIN_PORT",
      );
   });

   it("role admin needs an admin port", () => {
      const result = check({ argv: ["--role", "admin"] });
      expect((result as { fails: string }).fails).toContain(
         "PUBLISHER_ADMIN_PORT is required",
      );
   });

   it("role admin with an admin port starts", () => {
      expect(
         check({ argv: ["--role", "admin", "--admin_port", "4100"] }),
      ).toEqual(value("starts"));
   });

   it("role build needs no admin port", () => {
      expect(check({ argv: ["--role", "build"] })).toEqual(value("starts"));
   });
});
