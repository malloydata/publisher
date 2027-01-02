// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { PROBES } from "../test_helpers/settings_probes";
import { withSettings } from "../test_helpers/settings_env";
import {
   derivedEnvName,
   derivedFlagName,
   REGISTRY,
   settings,
   Settings,
   type SettingKey,
} from ".";
import { RETIRED_SETTINGS } from "./registry/retired";
import { flagsTakingAValue, namesOf } from "./settings";
import {
   BooleanType,
   EnumType,
   IntegerType,
   ListType,
   NumberType,
} from "./types";

/** A key, for the settings that need one to be read at all. */
const KEY = { EMBEDDING_API_KEY: "sk-test" };

/**
 * The variable the configuration design (docs/publisher-v1.md, Appendix C, "The
 * mapping") gives each setting, read from step 2. A row the design marks
 * "unchanged" keeps today's name, which the derivation must reproduce.
 */
const DESIGN_VARIABLES: Partial<Record<SettingKey, string>> = {
   frozenConfig: "PUBLISHER_FROZEN_CONFIG",
   role: "PUBLISHER_ROLE",
   adminApiEnabled: "PUBLISHER_ADMIN_API_ENABLED",
   port: "PUBLISHER_PORT",
   host: "PUBLISHER_HOST",
   rateLimit: "PUBLISHER_RATE_LIMIT",
   contractLargeColumns: "PUBLISHER_CONTRACT_LARGE_COLUMNS",
   refuseOnDrift: "PUBLISHER_REFUSE_ON_DRIFT",
   "rest.includeHiddenFilesAndSources":
      "PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES",
   strictPublish: "PUBLISHER_STRICT_PUBLISH",
   contractLocationRoots: "PUBLISHER_CONTRACT_LOCATION_ROOTS",
   frameAncestors: "PUBLISHER_FRAME_ANCESTORS",
   // Not in the design's tables: a setting added since takes its derived name
   // from the start, as the design asks of a new setting.
   callerHeader: "PUBLISHER_CALLER_HEADER",
   modelPage: "PUBLISHER_MODEL_PAGE",
   versionPromotion: "PUBLISHER_VERSION_PROMOTION",
   "inputs.checkIntervalSeconds": "PUBLISHER_INPUTS_CHECK_INTERVAL_SECONDS",
   "inputs.policy": "PUBLISHER_INPUTS_POLICY",
   root: "PUBLISHER_ROOT",
   config: "PUBLISHER_CONFIG",
   useBundledDefault: "PUBLISHER_USE_BUNDLED_DEFAULT",
   initializeStorage: "PUBLISHER_INITIALIZE_STORAGE",
   watchEnvironments: "PUBLISHER_WATCH_ENVIRONMENTS",
   check: "PUBLISHER_CHECK",
   checkFailOnWarnings: "PUBLISHER_CHECK_FAIL_ON_WARNINGS",
   "logs.enabled": "PUBLISHER_LOGS_ENABLED",
   "logs.package.enabled": "PUBLISHER_LOGS_PACKAGE_ENABLED",
   "logs.retentionDays": "PUBLISHER_LOGS_RETENTION_DAYS",
   "logs.toolArguments.enabled": "PUBLISHER_LOGS_TOOL_ARGUMENTS_ENABLED",
   "mcp.port": "PUBLISHER_MCP_PORT",
   "mcp.host": "PUBLISHER_MCP_HOST",
   "mcp.corsOrigins": "PUBLISHER_MCP_CORS_ORIGINS",
   "mcp.appOrigin": "PUBLISHER_MCP_APP_ORIGIN",
   "mcp.configFileEnabled": "PUBLISHER_MCP_CONFIG_FILE_ENABLED",
   "mcp.includeHiddenFilesAndSources":
      "PUBLISHER_MCP_INCLUDE_HIDDEN_FILES_AND_SOURCES",
   "mcp.trace": "PUBLISHER_MCP_TRACE",
   "admin.port": "PUBLISHER_ADMIN_PORT",
   "admin.host": "PUBLISHER_ADMIN_HOST",
   "admin.allowedHosts": "PUBLISHER_ADMIN_ALLOWED_HOSTS",
   "admin.requestTimeoutMs": "PUBLISHER_ADMIN_REQUEST_TIMEOUT_MS",
   "admin.loadSlots": "PUBLISHER_ADMIN_LOAD_SLOTS",
   "admin.memoryLimit": "PUBLISHER_ADMIN_MEMORY_LIMIT",
   "admin.maxTempDirectorySize": "PUBLISHER_ADMIN_MAX_TEMP_DIRECTORY_SIZE",
   "admin.catalogDatabase": "PUBLISHER_ADMIN_CATALOG_DATABASE",
   "admin.storage.provider": "PUBLISHER_ADMIN_STORAGE_PROVIDER",
   "admin.storage.keyId": "PUBLISHER_ADMIN_STORAGE_KEY_ID",
   "admin.storage.secret": "PUBLISHER_ADMIN_STORAGE_SECRET",
   "admin.storage.region": "PUBLISHER_ADMIN_STORAGE_REGION",
   "admin.storage.endpoint": "PUBLISHER_ADMIN_STORAGE_ENDPOINT",
   "admin.storage.accountName": "PUBLISHER_ADMIN_STORAGE_ACCOUNT_NAME",
   "query.maxRows": "PUBLISHER_QUERY_MAX_ROWS",
   "query.maxResponseBytes": "PUBLISHER_QUERY_MAX_RESPONSE_BYTES",
   "query.defaultRowLimit": "PUBLISHER_QUERY_DEFAULT_ROW_LIMIT",
   "query.timeoutMs": "PUBLISHER_QUERY_TIMEOUT_MS",
   "query.maxTimeoutMs": "PUBLISHER_QUERY_MAX_TIMEOUT_MS",
   "query.maxConcurrent": "PUBLISHER_QUERY_MAX_CONCURRENT",
   "query.metadataEnabled": "PUBLISHER_QUERY_METADATA_ENABLED",
   "snowflake.applicationName": "PUBLISHER_SNOWFLAKE_APPLICATION_NAME",
   "dlt.command": "PUBLISHER_DLT_COMMAND",
   "dlt.stagingMaxBytes": "PUBLISHER_DLT_STAGING_MAX_BYTES",
   "dlt.workDir": "PUBLISHER_DLT_WORK_DIR",
   "memory.maxBytes": "PUBLISHER_MEMORY_MAX_BYTES",
   "memory.highWaterFraction": "PUBLISHER_MEMORY_HIGH_WATER_FRACTION",
   "memory.lowWaterFraction": "PUBLISHER_MEMORY_LOW_WATER_FRACTION",
   "memory.checkIntervalMs": "PUBLISHER_MEMORY_CHECK_INTERVAL_MS",
   "memory.backpressureEnabled": "PUBLISHER_MEMORY_BACKPRESSURE_ENABLED",
   "memory.stuckReadinessAfterMs": "PUBLISHER_MEMORY_STUCK_READINESS_AFTER_MS",
   "memory.stuckExitAfterMs": "PUBLISHER_MEMORY_STUCK_EXIT_AFTER_MS",
   "packageLoad.workers": "PUBLISHER_PACKAGE_LOAD_WORKERS",
   "packageLoad.jobsAfterReady": "PUBLISHER_PACKAGE_LOAD_JOBS_AFTER_READY",
   "packageLoad.jobTimeoutMs": "PUBLISHER_PACKAGE_LOAD_JOB_TIMEOUT_MS",
   "packageLoad.timeoutMs": "PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS",
   "packageLoad.rebuildCompiledModels":
      "PUBLISHER_PACKAGE_LOAD_REBUILD_COMPILED_MODELS",
   "packageLoad.schemaCacheBytes": "PUBLISHER_PACKAGE_LOAD_SCHEMA_CACHE_BYTES",
   "packageLoad.modelCacheMaxBytes":
      "PUBLISHER_PACKAGE_LOAD_MODEL_CACHE_MAX_BYTES",
   "sessions.queryPoolSize": "PUBLISHER_SESSIONS_QUERY_POOL_SIZE",
   "sessions.buildPoolSize": "PUBLISHER_SESSIONS_BUILD_POOL_SIZE",
   "sessions.total": "PUBLISHER_SESSIONS_TOTAL",
   "sessions.waitMs": "PUBLISHER_SESSIONS_WAIT_MS",
   "sessions.queueMax": "PUBLISHER_SESSIONS_QUEUE_MAX",
   "sessions.idleMs": "PUBLISHER_SESSIONS_IDLE_MS",
   "sessions.maxLifetimeMs": "PUBLISHER_SESSIONS_MAX_LIFETIME_MS",
   "sessions.loginsPerSecond": "PUBLISHER_SESSIONS_LOGINS_PER_SECOND",
   "sessions.loginBurst": "PUBLISHER_SESSIONS_LOGIN_BURST",
   "sessions.breaker": "PUBLISHER_SESSIONS_BREAKER",
   "sessions.queryStatementTimeoutMs":
      "PUBLISHER_SESSIONS_QUERY_STATEMENT_TIMEOUT_MS",
   "sessions.buildStatementTimeoutMs":
      "PUBLISHER_SESSIONS_BUILD_STATEMENT_TIMEOUT_MS",
   "sessions.metadataStatementTimeoutMs":
      "PUBLISHER_SESSIONS_METADATA_STATEMENT_TIMEOUT_MS",
   "duckdb.extensionFetchPolicy": "PUBLISHER_DUCKDB_EXTENSION_FETCH_POLICY",
   "duckdb.memoryBudgetInstances": "PUBLISHER_DUCKDB_MEMORY_BUDGET_INSTANCES",
   "duckdb.memoryLimit": "PUBLISHER_DUCKDB_MEMORY_LIMIT",
   "duckdb.sessionsPerDestination": "PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION",
   "duckdb.destinationMemoryLimit": "PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT",
   "duckdb.destinationThreads": "PUBLISHER_DUCKDB_DESTINATION_THREADS",
   "duckdb.destinationCacheValidation":
      "PUBLISHER_DUCKDB_DESTINATION_CACHE_VALIDATION",
   "duckdb.bulkDeallocationFlushThreshold":
      "PUBLISHER_DUCKDB_BULK_DEALLOCATION_FLUSH_THRESHOLD",
   "duckdb.threads": "PUBLISHER_DUCKDB_THREADS",
   "duckdb.tempDirectory": "PUBLISHER_DUCKDB_TEMP_DIRECTORY",
   "store.onUnusable": "PUBLISHER_STORE_ON_UNUSABLE",
   "store.directory": "PUBLISHER_STORE_DIRECTORY",
   "store.backend": "PUBLISHER_STORE_BACKEND",
   "store.postgresUrl": "PUBLISHER_STORE_POSTGRES_URL",
   "store.secretsKey": "PUBLISHER_STORE_SECRETS_KEY",
   "store.secretsKeyPrevious": "PUBLISHER_STORE_SECRETS_KEY_PREVIOUS",
   "ducklake.rowGroupSizeBytes": "PUBLISHER_DUCKLAKE_ROW_GROUP_SIZE_BYTES",
   "ducklake.targetFileSizeBytes": "PUBLISHER_DUCKLAKE_TARGET_FILE_SIZE_BYTES",
   "ducklake.newCatalogFormat": "PUBLISHER_DUCKLAKE_NEW_CATALOG_FORMAT",
   "duckdb.storageReadStats": "PUBLISHER_DUCKDB_STORAGE_READ_STATS",
   "duckdb.streamStallTimeoutMs": "PUBLISHER_DUCKDB_STREAM_STALL_TIMEOUT_MS",
   "materialize.simulate": "PUBLISHER_MATERIALIZE_SIMULATE",
   "materialization.schedulerEnabled":
      "PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED",
   "materialization.schedulerIntervalMs":
      "PUBLISHER_MATERIALIZATION_SCHEDULER_INTERVAL_MS",
   "materialization.schedulerMaxRuns":
      "PUBLISHER_MATERIALIZATION_SCHEDULER_MAX_RUNS",
   "materialization.runTimeoutSeconds":
      "PUBLISHER_MATERIALIZATION_RUN_TIMEOUT_SECONDS",
   "materialization.resumeOnBoot": "PUBLISHER_MATERIALIZATION_RESUME_ON_BOOT",
   "allow.proxyConnections": "PUBLISHER_ALLOW_PROXY_CONNECTIONS",
   "allow.duckdbSetupSql": "PUBLISHER_ALLOW_DUCKDB_SETUP_SQL",
   "allow.unverifiedSshHostKey": "PUBLISHER_ALLOW_UNVERIFIED_SSH_HOST_KEY",
   "allow.s3CredentialChain": "PUBLISHER_ALLOW_S3_CREDENTIAL_CHAIN",
   "allow.azureCredentialChain": "PUBLISHER_ALLOW_AZURE_CREDENTIAL_CHAIN",
   "auth.bearerTokens": "PUBLISHER_AUTH_BEARER_TOKENS",
   "auth.metricsOpen": "PUBLISHER_AUTH_METRICS_OPEN",
   "authorize.bypassSecret": "PUBLISHER_AUTHORIZE_BYPASS_SECRET",
   "authorize.bypassSecretPrevious":
      "PUBLISHER_AUTHORIZE_BYPASS_SECRET_PREVIOUS",
   "logging.level": "PUBLISHER_LOGGING_LEVEL",
   "logging.responseBodiesEnabled": "PUBLISHER_LOGGING_RESPONSE_BODIES_ENABLED",
   "tracing.sqlStatementsEnabled": "PUBLISHER_TRACING_SQL_STATEMENTS_ENABLED",
   "shutdown.drainDurationSeconds": "PUBLISHER_SHUTDOWN_DRAIN_DURATION_SECONDS",
   "shutdown.gracefulCloseTimeoutSeconds":
      "PUBLISHER_SHUTDOWN_GRACEFUL_CLOSE_TIMEOUT_SECONDS",
   "shutdown.runDrainSeconds": "PUBLISHER_SHUTDOWN_RUN_DRAIN_SECONDS",
   "shutdown.runCancelSeconds": "PUBLISHER_SHUTDOWN_RUN_CANCEL_SECONDS",
   "retrieval.embedding.apiKey": "PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY",
   "retrieval.embedding.model": "PUBLISHER_RETRIEVAL_EMBEDDING_MODEL",
   "retrieval.embedding.baseUrl": "PUBLISHER_RETRIEVAL_EMBEDDING_BASE_URL",
   "retrieval.embedding.dimensions": "PUBLISHER_RETRIEVAL_EMBEDDING_DIMENSIONS",
   "retrieval.embedding.minSimilarity":
      "PUBLISHER_RETRIEVAL_EMBEDDING_MIN_SIMILARITY",
   "retrieval.embedding.connectionSchemaIndexingEnabled":
      "PUBLISHER_RETRIEVAL_EMBEDDING_CONNECTION_SCHEMA_INDEXING_ENABLED",
   "retrieval.llm.apiKey": "PUBLISHER_RETRIEVAL_LLM_API_KEY",
   // "The other retrieval keys ... keep their file paths and gain derived
   // variables and flags."
   "retrieval.llm.provider": "PUBLISHER_RETRIEVAL_LLM_PROVIDER",
   "retrieval.llm.model": "PUBLISHER_RETRIEVAL_LLM_MODEL",
   "retrieval.llm.baseUrl": "PUBLISHER_RETRIEVAL_LLM_BASE_URL",
   "retrieval.llm.projectId": "PUBLISHER_RETRIEVAL_LLM_PROJECT_ID",
   "retrieval.llm.location": "PUBLISHER_RETRIEVAL_LLM_LOCATION",
   "retrieval.llm.timeoutMs": "PUBLISHER_RETRIEVAL_LLM_TIMEOUT_MS",
   "retrieval.llm.concurrency": "PUBLISHER_RETRIEVAL_LLM_CONCURRENCY",
   "retrieval.llm.maxCallsPerSync":
      "PUBLISHER_RETRIEVAL_LLM_MAX_CALLS_PER_SYNC",
   "retrieval.llm.maxCallsPerRequest":
      "PUBLISHER_RETRIEVAL_LLM_MAX_CALLS_PER_REQUEST",
   "retrieval.embedding.provider": "PUBLISHER_RETRIEVAL_EMBEDDING_PROVIDER",
   "retrieval.embedding.projectId": "PUBLISHER_RETRIEVAL_EMBEDDING_PROJECT_ID",
   "retrieval.embedding.location": "PUBLISHER_RETRIEVAL_EMBEDDING_LOCATION",
   "retrieval.embedding.queryPrefix":
      "PUBLISHER_RETRIEVAL_EMBEDDING_QUERY_PREFIX",
   "retrieval.embedding.documentPrefix":
      "PUBLISHER_RETRIEVAL_EMBEDDING_DOCUMENT_PREFIX",
   "retrieval.embedding.timeoutMs": "PUBLISHER_RETRIEVAL_EMBEDDING_TIMEOUT_MS",
   "retrieval.embedding.credentialFile":
      "PUBLISHER_RETRIEVAL_EMBEDDING_CREDENTIAL_FILE",
   "retrieval.llm.credentialFile": "PUBLISHER_RETRIEVAL_LLM_CREDENTIAL_FILE",
   "retrieval.dimensionValues.enabled":
      "PUBLISHER_RETRIEVAL_DIMENSION_VALUES_ENABLED",
};

/** The flags the design's tables name outright. */
const DESIGN_FLAGS: Partial<Record<SettingKey, string>> = {
   frozenConfig: "--frozen-config",
   rateLimit: "--rate-limit",
   root: "--root",
   config: "--config",
   initializeStorage: "--initialize-storage",
   watchEnvironments: "--watch-environments",
   check: "--check",
   checkFailOnWarnings: "--check-fail-on-warnings",
   "mcp.port": "--mcp-port",
   "mcp.configFileEnabled": "--mcp-config-file-enabled",
   "mcp.includeHiddenFilesAndSources": "--mcp-include-hidden-files-and-sources",
   "admin.port": "--admin-port",
   "admin.allowedHosts": "--admin-allowed-hosts",
   "admin.requestTimeoutMs": "--admin-request-timeout-ms",
   "admin.storage.keyId": "--admin-storage-key-id",
   "query.maxRows": "--query-max-rows",
   versionPromotion: "--version-promotion",
};

const named = REGISTRY.filter((entry) => entry.kind !== "structured");

describe("the registry", () => {
   it("derives the names the configuration design gives", () => {
      const derived = Object.fromEntries(
         named.map((entry) => [entry.key, derivedEnvName(entry.key)]),
      );
      expect(derived).toEqual(DESIGN_VARIABLES);
      for (const [key, flag] of Object.entries(DESIGN_FLAGS)) {
         expect(derivedFlagName(key)).toBe(flag);
      }
   });

   it("has one entry per key", () => {
      const keys = REGISTRY.map((entry) => entry.key);
      expect(new Set(keys).size).toBe(keys.length);
   });

   it("derives no variable or flag twice, and none that is another setting's alias", () => {
      const owners = new Map<string, string>();
      const claim = (name: string, key: string) => {
         const owner = owners.get(name);
         expect(
            owner === undefined || owner === key,
            `${name}: ${owner} and ${key}`,
         ).toBe(true);
         owners.set(name, key);
      };
      for (const entry of named) {
         for (const alias of [
            ...(entry.aliases.env ?? []),
            ...(entry.aliases.flags ?? []),
         ]) {
            claim(alias, entry.key);
         }
      }
      for (const entry of named) {
         claim(derivedEnvName(entry.key), entry.key);
         claim(derivedFlagName(entry.key), entry.key);
      }
   });

   it("gives a secret no flag, a launch setting no file key, and a structured one only a file key", () => {
      for (const entry of REGISTRY) {
         if (entry.secret || entry.noFlag) {
            expect(entry.aliases.flags ?? []).toEqual([]);
         }
         if (entry.kind === "launch" || entry.fileForbidden) {
            expect(entry.aliases.file ?? []).toEqual([]);
            expect(namesOf(entry).file, entry.key).toEqual([]);
         }
         if (entry.kind === "structured") {
            expect(entry.aliases.env ?? []).toEqual([]);
            expect(entry.aliases.flags ?? []).toEqual([]);
         }
      }
   });

   it("has defaults its own types accept", () => {
      for (const entry of REGISTRY) {
         const fallback: unknown = entry.default;
         if (fallback === undefined || typeof fallback === "function") continue;
         const read: unknown = entry.type.fromJson(fallback);
         expect(read, entry.key).toEqual(fallback);
      }
   });

   it("reads every variable it names, and only those, when nothing else is set", () => {
      // With the aliases gone, today's names must change nothing: no code
      // outside the registry reads one.
      const stripped = REGISTRY.map((entry) => ({ ...entry, aliases: {} }));
      // Today's names the design renamed; an unchanged one is a current name.
      const variables = named.flatMap((entry) =>
         (entry.aliases.env ?? []).filter(
            (name) => name !== derivedEnvName(entry.key),
         ),
      );
      const saved = { ...process.env };
      const observe = () =>
         Object.fromEntries(
            Object.entries(PROBES).map(([key, probe]) => {
               try {
                  return [key, probe({ serverRoot: "/nonexistent" })];
               } catch (error) {
                  return [key, `fails: ${(error as Error).message}`];
               }
            }),
         );
      const install = (env: Record<string, string | undefined>) =>
         Settings.install(
            Settings.load({ env, cwd: "/nonexistent", registry: stripped }),
         );
      // The baseline is this process's own variables without today's names,
      // so the comparison isolates them: a derived name the build process sets for
      // every suite is in both loads.
      const previous = install(
         Object.fromEntries(
            Object.entries(process.env).filter(
               ([name]) => !variables.includes(name),
            ),
         ),
      );
      try {
         const quiet = observe();
         for (const name of variables) process.env[name] = "1";
         install({ ...process.env });
         expect(observe()).toEqual(quiet);
      } finally {
         for (const name of variables) {
            if (name in saved) process.env[name] = saved[name];
            else delete process.env[name];
         }
         Settings.install(previous);
      }
   });
});

describe("settings.get", () => {
   it("is typed by the registry", () => {
      withSettings({}, () => {
         const port: number = settings.get("mcp.port");
         const adminPort: number | undefined = settings.get("admin.port");
         const mode: "on-demand" | "local-only" = settings.get(
            "duckdb.extensionFetchPolicy",
         );
         // @ts-expect-error an admin port may be unset
         const strict: number = settings.get("admin.port");
         // @ts-expect-error not a setting
         expect(() => settings.get("mcp.prot")).toThrow("No setting");
         expect([port, adminPort, mode, strict]).toEqual([
            4040,
            undefined,
            "on-demand",
            undefined,
         ]);
      });
   });

   it("throws a value's error when the setting is read, naming where it came from", () => {
      withSettings({ env: { PUBLISHER_MAX_QUERY_ROWS: "-1" } }, () => {
         expect(() => settings.get("query.maxRows")).toThrow(
            'query.maxRows from PUBLISHER_MAX_QUERY_ROWS: expected an integer of at least 0, got "-1"',
         );
         expect(settings.source("query.maxRows")).toEqual({
            kind: "env",
            name: "PUBLISHER_MAX_QUERY_ROWS",
         });
      });
   });

   it("fails the setting whose file value names a variable that is not set", () => {
      withSettings({ file: { frozenConfig: "${UNSET_VAR}" } }, () => {
         expect(() => settings.get("frozenConfig")).toThrow(
            "${UNSET_VAR} is not set",
         );
      });
   });

   it("says where each value came from, and what a higher source hid", () => {
      withSettings(
         {
            env: { PUBLISHER_RETRIEVAL_EMBEDDING_MODEL: "from-env" },
            argv: ["--port", "4200"],
            file: { retrieval: { embedding: { model: "from-file" } } },
         },
         ({ serverRoot }) => {
            expect(settings.source("port")).toEqual({
               kind: "flag",
               name: "--port",
            });
            expect(settings.get("retrieval.embedding.model")).toBe("from-env");
            expect(settings.source("retrieval.embedding.model")).toEqual({
               kind: "env",
               name: "PUBLISHER_RETRIEVAL_EMBEDDING_MODEL",
            });
            expect(settings.shadowed("retrieval.embedding.model")).toEqual([
               {
                  source: {
                     kind: "file",
                     name: path.join(serverRoot, "publisher.config.json"),
                  },
                  value: "from-file",
               },
            ]);
            expect(settings.isSet("port")).toBe(true);
            expect(settings.isSet("host")).toBe(false);
         },
      );
   });
});

describe("defaults that depend on another setting", () => {
   it("moves the MCP host with an explicit host, but not the admin host", () => {
      withSettings({ argv: ["--host", "10.0.0.1"] }, () => {
         expect(settings.get("mcp.host")).toBe("10.0.0.1");
         expect(settings.get("admin.host")).toBe("127.0.0.1");
      });
      withSettings({}, () => {
         expect(settings.get("mcp.host")).toBe("127.0.0.1");
      });
   });

   it("serves the bundled config only when nothing names a root or config, outside tests", () => {
      const bundled = (input: {
         env?: Record<string, string>;
         argv?: string[];
      }) =>
         withSettings(
            { ...input, env: { NODE_ENV: "production", ...input.env } },
            () => settings.get("useBundledDefault"),
         );
      expect(bundled({})).toBe(true);
      expect(bundled({ argv: ["--config", "/x.json"] })).toBe(false);
      expect(bundled({ env: { PUBLISHER_ROOT: "/x" } })).toBe(false);
      // Step 1 counted only the flags; from step 2 the variable counts too.
      expect(bundled({ env: { SERVER_ROOT: "/x" } })).toBe(false);
      expect(withSettings({}, () => settings.get("useBundledDefault"))).toBe(
         false,
      );
   });
});

describe("flags", () => {
   it("takes the next argument as a value, even one that looks like a flag", () => {
      withSettings({ argv: ["--port", "--host", "x"] }, () => {
         expect(() => settings.get("port")).toThrow(
            'port from --port: expected an integer from 0 to 65535, got "--host"',
         );
         expect(settings.isSet("host")).toBe(false);
      });
   });

   it("reads `--flag=value` for a live value flag, as `--flag value`", () => {
      for (const role of ["admin", "build"] as const) {
         withSettings({ argv: [`--role=${role}`] }, () => {
            expect(settings.get("role")).toBe(role);
            expect(settings.source("role")).toEqual({
               kind: "flag",
               name: "--role",
            });
         });
      }
      withSettings({ argv: ["--port=4001"] }, () => {
         expect(settings.get("port")).toBe(4001);
      });
      const loaded = Settings.load({
         argv: ["--role=admin", "--port="],
         env: {},
         cwd: "/nonexistent",
      });
      expect(loaded.errors().map((error) => error.message)).toEqual([
         "--port was given an empty value; if it came from a variable, that variable is unset or blank. Give --port a value, or leave it out.",
      ]);
   });

   it("refuses a flag that takes `--flag=value` as its value, as it does a bare flag", () => {
      const errors = Settings.load({
         argv: ["--root", "--role=admin"],
         env: {},
         cwd: "/nonexistent",
      })
         .errors()
         .map((error) => error.message);
      expect(errors).toEqual([
         "--root is followed by --role, a flag, not a value. Write --root's value right after it.",
      ]);
   });

   it("names an unknown `--flag=value` by its flag alone, so a secret written that way stays out of the log", () => {
      // A secret has no flag, so this is unknown; its value must not be echoed.
      const errors = Settings.load({
         argv: ["--admin-storage-secret-access-key=hunter2", "--prot=4001"],
         env: {},
         cwd: "/nonexistent",
      })
         .errors()
         .map((error) => error.message);
      expect(errors).toEqual([
         expect.stringMatching(
            /^Unknown flag --admin-storage-secret-access-key\./,
         ),
         "Unknown flag --prot. Did you mean --port?",
      ]);
      expect(errors.join("\n")).not.toContain("hunter2");
   });

   it("refuses a flag it does not know, naming the nearest", () => {
      const errors = Settings.load({
         argv: ["--mcp_prot", "5000", "--server-root", "/x", "--help"],
         env: {},
         cwd: "/nonexistent",
      })
         .errors()
         .map((error) => error.message);
      expect(errors).toEqual([
         "Unknown flag --mcp_prot. Did you mean --mcp-port?",
         "Unknown flag --server-root.",
      ]);
   });

   it("warns that a removed setting is ignored, by each name still set, and not as unknown", () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "retired-"));
      try {
         fs.writeFileSync(
            path.join(dir, "publisher.config.json"),
            JSON.stringify({ materialize: { enabled: false } }),
         );
         const warnings = Settings.load({
            argv: ["--no-materialize-enabled", "--materialize-enabled=false"],
            env: { PUBLISHER_MATERIALIZE: "false" },
            cwd: dir,
         }).warnings.map((warning) => warning.message);
         const why =
            "is ignored: materialize.enabled was removed, and materialization v2 is always on (see the release notes).";
         expect(warnings).toEqual([
            `PUBLISHER_MATERIALIZE ${why}`,
            `--no-materialize-enabled ${why}`,
            `--materialize-enabled=false ${why}`,
            `"materialize.enabled" in ${path.join(dir, "publisher.config.json")} ${why}`,
         ]);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   describe("servingApiEnabled, deprecated for role", () => {
      const ignored = (name: string) =>
         `${name} is ignored: servingApiEnabled is deprecated, replaced by \`role\`, and \`true\` is the default (\`role: serve\`), so remove the line (see the release notes).`;

      const load = (input: Parameters<typeof Settings.load>[0]) => {
         const loaded = Settings.load(input);
         return {
            role: loaded.errors().length ? undefined : loaded.get("role"),
            errors: loaded.errors().map((error) => error.message),
            warned: loaded.warnings.map((w) => w.message),
         };
      };

      /** A config file of its own, removed after `run`. */
      const withConfig = <T>(
         config: unknown,
         run: (dir: string, file: string) => T,
      ): T => {
         const dir = fs.mkdtempSync(path.join(os.tmpdir(), "retired-"));
         try {
            fs.writeFileSync(
               path.join(dir, "publisher.config.json"),
               JSON.stringify(config),
            );
            return run(dir, path.join(dir, "publisher.config.json"));
         } finally {
            fs.rmSync(dir, { recursive: true, force: true });
         }
      };

      it("reads false as role admin, with a deprecation warning naming role, in each form", () => {
         expect(
            load({ env: { PUBLISHER_SERVING_API_ENABLED: "false" } }),
         ).toEqual({
            role: "admin",
            errors: [],
            warned: [
               "PUBLISHER_SERVING_API_ENABLED is deprecated: set PUBLISHER_ROLE=admin instead (role). A later release stops reading it.",
            ],
         });
         for (const flag of [
            "--no-serving-api-enabled",
            "--serving-api-enabled=false",
            "--no-serving-api-enabled=true",
         ]) {
            expect(load({ argv: [flag] })).toEqual({
               role: "admin",
               errors: [],
               warned: [
                  `${flag} is deprecated: use --role admin instead (role). A later release stops reading it.`,
               ],
            });
         }
         withConfig({ servingApiEnabled: false }, (dir, file) => {
            expect(load({ cwd: dir })).toEqual({
               role: "admin",
               errors: [],
               warned: [
                  `"servingApiEnabled" in ${file} is deprecated: write "role": "admin" instead (role). A later release stops reading it.`,
               ],
            });
         });
      });

      it("counts the name it was read under in the deprecated-usage list", () => {
         expect(
            Settings.load({
               env: { PUBLISHER_SERVING_API_ENABLED: "false" },
            }).deprecatedNames,
         ).toEqual(["PUBLISHER_SERVING_API_ENABLED"]);
      });

      it("warns that true is ignored, in each form, and boots as serve", () => {
         withConfig({ servingApiEnabled: true }, (dir, file) => {
            expect(
               load({
                  argv: ["--serving-api-enabled", "--serving-api-enabled=yes"],
                  env: { PUBLISHER_SERVING_API_ENABLED: "true" },
                  cwd: dir,
               }),
            ).toEqual({
               role: "serve",
               errors: [],
               warned: [
                  ignored("PUBLISHER_SERVING_API_ENABLED"),
                  ignored("--serving-api-enabled"),
                  ignored("--serving-api-enabled=yes"),
                  ignored(`"servingApiEnabled" in ${file}`),
               ],
            });
         });
      });

      it("fails when it and role disagree, naming both", () => {
         const failed = load({
            env: {
               PUBLISHER_SERVING_API_ENABLED: "false",
               PUBLISHER_ROLE: "build",
            },
         });
         expect(failed.errors).toEqual([
            'role is given different values under its old and new names: PUBLISHER_SERVING_API_ENABLED ("false", so "admin") and PUBLISHER_ROLE ("build"). Remove the old one.',
         ]);
         withConfig(
            { servingApiEnabled: false, role: "serve" },
            (dir, file) => {
               expect(load({ cwd: dir }).errors).toEqual([
                  `role is given different values under its old and new names: "servingApiEnabled" in ${file} (false, so "admin") and "role" in ${file} ("serve"). Remove the old one.`,
               ]);
            },
         );
         // True says to serve, which role admin contradicts.
         expect(
            load({
               env: {
                  PUBLISHER_SERVING_API_ENABLED: "true",
                  PUBLISHER_ROLE: "admin",
               },
            }).errors,
         ).toEqual([
            "PUBLISHER_SERVING_API_ENABLED is true, but role is admin (from PUBLISHER_ROLE): they disagree, so remove `servingApiEnabled`.",
         ]);
      });

      it("accepts it beside a role that agrees, and a role beside a true that does", () => {
         expect(
            load({
               env: {
                  PUBLISHER_SERVING_API_ENABLED: "false",
                  PUBLISHER_ROLE: "admin",
               },
            }),
         ).toMatchObject({ role: "admin", errors: [] });
         expect(
            load({
               env: {
                  PUBLISHER_SERVING_API_ENABLED: "true",
                  PUBLISHER_ROLE: "build",
               },
            }),
         ).toMatchObject({ role: "build", errors: [] });
      });

      it("starts as admin with the one deprecation warning when the old and new names are both set, so a rollback image that reads only the old one still runs admin", () => {
         expect(
            load({
               env: {
                  PUBLISHER_SERVING_API_ENABLED: "false",
                  PUBLISHER_ROLE: "admin",
               },
            }),
         ).toEqual({
            role: "admin",
            errors: [],
            warned: [
               "PUBLISHER_SERVING_API_ENABLED is deprecated: set PUBLISHER_ROLE=admin instead (role). A later release stops reading it.",
            ],
         });
      });

      it("warns that an old switch takes no value when a script writes `--serving-api-enabled false` with a space", () => {
         const loaded = load({ argv: ["--serving-api-enabled", "false"] });
         // Read as the switch alone, which is true: serve. The warning says what the script should write.
         expect(loaded.role).toBe("serve");
         expect(loaded.errors).toEqual([]);
         expect(loaded.warned).toContain(
            '--serving-api-enabled takes no value, so the "false" after it is ignored. To say false, write --no-serving-api-enabled, or better --role admin: servingApiEnabled is deprecated.',
         );
         // A switch given alone, or before another flag, says nothing of the kind.
         expect(
            load({
               argv: ["--serving-api-enabled", "--port", "4000"],
            }).warned.some((message) => message.includes("takes no value")),
         ).toBe(false);
      });

      it("reads a ${VAR} in the file as the config reads it, and refuses what is neither true nor false", () => {
         withConfig({ servingApiEnabled: "${SERVE}" }, (dir, file) => {
            const named = `"servingApiEnabled" in ${file}`;
            expect(load({ env: { SERVE: "true" }, cwd: dir })).toMatchObject({
               role: "serve",
               warned: [ignored(named)],
            });
            expect(load({ env: { SERVE: "false" }, cwd: dir })).toMatchObject({
               role: "admin",
               errors: [],
            });
            // A variable that is not set cannot be read as either.
            expect(load({ cwd: dir }).errors).toEqual([
               `${named} is refused: \`servingApiEnabled\` is deprecated, replaced by \`role\`, and this value is neither true nor false (see the release notes).`,
            ]);
         });
         expect(
            load({ env: { PUBLISHER_SERVING_API_ENABLED: "maybe" } }).errors,
         ).toEqual([
            "PUBLISHER_SERVING_API_ENABLED is refused: `servingApiEnabled` is deprecated, replaced by `role`, and this value is neither true nor false (see the release notes).",
         ]);
      });

      it("reads the winning name by the registry's precedence: a flag over a variable over the file", () => {
         // A flag that says true over a variable that says false: serve.
         const flagTrue = load({
            env: { PUBLISHER_SERVING_API_ENABLED: "false" },
            argv: ["--serving-api-enabled"],
         });
         expect(flagTrue.role).toBe("serve");
         expect(flagTrue.errors).toEqual([]);
         // A flag that says false over a variable that says true: admin, and
         // the overridden true is not a disagreement with the role it lost to.
         const flagFalse = load({
            env: { PUBLISHER_SERVING_API_ENABLED: "true" },
            argv: ["--no-serving-api-enabled"],
         });
         expect(flagFalse.role).toBe("admin");
         expect(flagFalse.errors).toEqual([]);
         withConfig({ servingApiEnabled: false }, (dir) => {
            const loaded = load({
               cwd: dir,
               env: { PUBLISHER_SERVING_API_ENABLED: "true" },
            });
            expect(loaded.role).toBe("serve");
            expect(loaded.errors).toEqual([]);
         });
         withConfig({ servingApiEnabled: true }, (dir) => {
            expect(
               load({
                  cwd: dir,
                  env: { PUBLISHER_SERVING_API_ENABLED: "false" },
               }).role,
            ).toBe("admin");
         });
      });

      it("reads the last of the switches the winning source repeats, as every switch is read", () => {
         const on = "--serving-api-enabled";
         const off = "--no-serving-api-enabled";
         expect(load({ argv: [off, on] })).toMatchObject({
            role: "serve",
            errors: [],
         });
         expect(load({ argv: [on, off] })).toMatchObject({
            role: "admin",
            errors: [],
         });
      });

      it("leaves a file's unresolved ${VAR} alone when a flag or variable gives the setting, and refuses it when none does", () => {
         withConfig({ servingApiEnabled: "${UNSET_SERVE}" }, (dir) => {
            expect(
               load({
                  cwd: dir,
                  env: { PUBLISHER_SERVING_API_ENABLED: "false" },
               }),
            ).toMatchObject({ role: "admin", errors: [] });
            expect(
               load({ cwd: dir, argv: ["--no-serving-api-enabled"] }),
            ).toMatchObject({ role: "admin", errors: [] });
            expect(load({ cwd: dir }).errors).toHaveLength(1);
         });
      });

      it("says nothing when it is unset or blank", () => {
         expect(load({ env: { PUBLISHER_SERVING_API_ENABLED: "" } })).toEqual({
            role: "serve",
            errors: [],
            warned: [],
         });
         expect(load({})).toEqual({ role: "serve", errors: [], warned: [] });
      });
   });

   it("warns about each setting retired with storage serving, storage addresses, collision enforcement and gated sources", () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "retired-"));
      try {
         fs.writeFileSync(
            path.join(dir, "publisher.config.json"),
            JSON.stringify({ persist: { collisionEnforcementEnabled: false } }),
         );
         const warnings = Settings.load({
            argv: [
               "--persist-storage-mode",
               "on",
               "--materialize-gated-sources",
            ],
            // Set as the retired variables a deployment may still carry.
            env: Object.fromEntries([
               ["PERSIST_STORAGE_MODE", "on"],
               ["PERSIST_COLLISION_ENFORCE", "false"],
               ["PUBLISHER_PERSIST_ADDRESS_INCLUDES_DESTINATION", "true"],
            ]),
            cwd: dir,
         }).warnings.map((warning) => warning.message);
         expect(warnings).toEqual([
            "PERSIST_STORAGE_MODE is ignored: persist.storageMode was removed, and a storage= declaration fails the load (storage-retired): write #(extract) into=… (see the release notes).",
            "--persist-storage-mode is ignored: persist.storageMode was removed, and a storage= declaration fails the load (storage-retired): write #(extract) into=… (see the release notes).",
            "PERSIST_COLLISION_ENFORCE is ignored: persist.collisionEnforcementEnabled was removed, and two persist sources resolving to the same table always fail the publish and the load (see the release notes).",
            `"persist.collisionEnforcementEnabled" in ${path.join(dir, "publisher.config.json")} is ignored: persist.collisionEnforcementEnabled was removed, and two persist sources resolving to the same table always fail the publish and the load (see the release notes).`,
            "PUBLISHER_PERSIST_ADDRESS_INCLUDES_DESTINATION is ignored: persist.addressIncludesDestination was removed, and no table is built in a storage destination but an extract, whose address is its own (see the release notes).",
            "--materialize-gated-sources is ignored: materialize.gatedSources was removed, and it stays off until a security review: a stored table answers past a row-level gate only under its source's own gate (see the release notes).",
         ]);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("warns once about a retired retrieval.egress or retrieval.indexing block that holds anything, and never about an unset one", () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "retired-"));
      const file = path.join(dir, "publisher.config.json");
      const egress =
         "is ignored: retrieval.egress.preset was removed, and the #(index) tag alone decides whether a dimension's values reach the configured embedding provider and LLM; to keep them on this machine, set retrieval.dimensionValues.enabled to false (see the release notes).";
      const indexing = `"retrieval.indexing" in ${file} is ignored: retrieval.indexing.maxEntities was removed, and the search index has no entity cap (see the release notes).`;
      const load = (retrieval: unknown, env: Record<string, string> = {}) => {
         fs.writeFileSync(file, JSON.stringify({ retrieval }));
         return Settings.load({ argv: [], env, cwd: dir }).warnings.map(
            (warning) => warning.message,
         );
      };
      try {
         fs.writeFileSync(
            file,
            JSON.stringify({
               retrieval: {
                  egress: { preset: "full" },
                  indexing: { maxEntities: 20000 },
               },
            }),
         );
         expect(
            Settings.load({
               argv: ["--retrieval-egress-preset", "full"],
               env: { PUBLISHER_RETRIEVAL_EGRESS_PRESET: "default" },
               cwd: dir,
            }).warnings.map((warning) => warning.message),
         ).toEqual([
            `PUBLISHER_RETRIEVAL_EGRESS_PRESET ${egress}`,
            `--retrieval-egress-preset ${egress}`,
            `"retrieval.egress" in ${file} ${egress}`,
            indexing,
         ]);
         // Whatever a block holds, one warning for it.
         for (const held of [{ code: true }, "full", { preset: "wide" }]) {
            expect(load({ egress: held })).toEqual([
               `"retrieval.egress" in ${file} ${egress}`,
            ]);
         }
         expect(load({ indexing: 5 })).toEqual([indexing]);
         // Unset, as for every setting: null, blank, an empty block, and the
         // example config's null leaves as an older copy carries them.
         for (const unset of [
            { egress: { preset: null }, indexing: { maxEntities: null } },
            { egress: {}, indexing: {} },
            { egress: null, indexing: { maxEntities: " " } },
         ]) {
            expect(load(unset)).toEqual([]);
         }
         expect(load({}, { PUBLISHER_RETRIEVAL_EGRESS_PRESET: "" })).toEqual(
            [],
         );
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("reads a retired name as unset where a live one is: an empty list, and a blank flag value", () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "retired-"));
      const file = path.join(dir, "publisher.config.json");
      const messages = (argv: string[], retrieval?: unknown) => {
         fs.writeFileSync(
            file,
            JSON.stringify(retrieval === undefined ? {} : { retrieval }),
         );
         return Settings.load({ argv, env: {}, cwd: dir }).warnings.map(
            (warning) => warning.message,
         );
      };
      const ignored = (name: string) =>
         `${name} is ignored: retrieval.egress.preset was removed`;
      try {
         // A list is set when anything in it is, as a block is.
         expect(messages([], { egress: [] })).toEqual([]);
         expect(messages([], { egress: [null, " "] })).toEqual([]);
         expect(messages([], { egress: ["full"] })[0]).toStartWith(
            ignored(`"retrieval.egress" in ${file}`),
         );
         // A blank value, joined or after the flag, is unset, as a blank
         // variable is, where a live flag's blank value fails startup.
         expect(messages(["--retrieval-egress-preset="])).toEqual([]);
         expect(messages(["--retrieval-egress-preset= "])).toEqual([]);
         // Nothing after it at all is still the retired name, ignored with
         // its warning: a retired name never fails startup.
         expect(messages(["--retrieval-egress-preset", ""])).toEqual([]);
         expect(messages(["--retrieval-egress-preset"])[0]).toStartWith(
            ignored("--retrieval-egress-preset"),
         );
         expect(messages(["--retrieval-egress-preset", " "])).toEqual([]);
         expect(messages(["--retrieval-egress-preset=full"])[0]).toStartWith(
            ignored("--retrieval-egress-preset=full"),
         );
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("refuses a value flag, live or retired, that takes a flag's name as its value, and parses it the same", () => {
      const loaded = Settings.load({
         argv: [
            "--retrieval-egress-preset",
            "--host",
            "127.0.0.1",
            "--config",
            "--port",
            "5000",
         ],
         env: {},
         cwd: "/nonexistent",
      });
      const messages = loaded.errors().map((error) => error.message);
      expect(messages).toContain(
         "--retrieval-egress-preset is followed by --host, a flag, not a value. Write --retrieval-egress-preset's value right after it.",
      );
      expect(messages).toContain(
         "--config is followed by --port, a flag, not a value. Write --config's value right after it.",
      );
      // Parsing is unchanged: neither --host nor --port was read.
      Settings.install(loaded);
      try {
         expect(settings.source("host").kind).toBe("default");
         expect(settings.source("port").kind).toBe("default");
      } finally {
         Settings.install(undefined);
      }
   });

   it("warns that the workload log store's settings are ignored, by each name, without failing", () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "retired-"));
      const file = path.join(dir, "publisher.config.json");
      try {
         fs.writeFileSync(
            file,
            JSON.stringify({
               workloadLog: { retentionDays: 7, maxRows: null },
            }),
         );
         const loaded = Settings.load({
            argv: ["--workload-log-max-rows", "5"],
            env: { PUBLISHER_WORKLOAD_LOG_STORE: "on" },
            cwd: dir,
         });
         const why = (key: string) =>
            `is ignored: ${key} was removed, and the access records are kept in the logs store, set by PUBLISHER_LOGS_ENABLED and PUBLISHER_LOGS_RETENTION_DAYS (see the release notes).`;
         expect(loaded.warnings.map((warning) => warning.message)).toEqual([
            `PUBLISHER_WORKLOAD_LOG_STORE ${why("workloadLog.store")}`,
            `"workloadLog.retentionDays" in ${file} ${why("workloadLog.retentionDays")}`,
            `--workload-log-max-rows ${why("workloadLog.maxRows")}`,
         ]);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("warns that the per-database session caps are ignored, by each name, and translates nothing (j)", () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "retired-"));
      const file = path.join(dir, "publisher.config.json");
      try {
         fs.writeFileSync(
            file,
            JSON.stringify({
               postgres: { poolMax: 10 },
               sessions: { statementsPerDatabase: 3 },
            }),
         );
         const loaded = Settings.load({
            argv: ["--sessions-per-database", "8"],
            env: { PUBLISHER_POSTGRES_POOL_MAX: "10" },
            cwd: dir,
         });
         const messages = loaded.warnings.map((warning) => warning.message);
         const perConnection =
            "pools are per connection now: it sizes nothing, and nothing is translated from it. Size each connection with sessions.queryPoolSize and sessions.buildPoolSize (a connection's own queryPoolSize and buildPoolSize), against the database's max_connections; it is refused in a later release (see the release notes).";
         expect(messages).toEqual([
            `PUBLISHER_POSTGRES_POOL_MAX is ignored: sessions.perDatabase was removed, and ${perConnection}`,
            `--sessions-per-database is ignored: sessions.perDatabase was removed, and ${perConnection}`,
            `"postgres" in ${file} is ignored: postgres.poolMax was removed, and ${perConnection}`,
            `"sessions.statementsPerDatabase" in ${file} is ignored: sessions.statementsPerDatabase was removed, and a connection's pool size is its statement limit (sessions.queryPoolSize, sessions.buildPoolSize); it is refused in a later release (see the release notes).`,
         ]);
         // Nothing is sized from them: the pools stay at their defaults.
         expect(loaded.get("sessions.queryPoolSize")).toBe(4);
         expect(loaded.get("sessions.buildPoolSize")).toBe(2);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("warns that packageVersioning is ignored, by each name, without failing", () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "retired-"));
      const file = path.join(dir, "publisher.config.json");
      try {
         fs.writeFileSync(file, JSON.stringify({ packageVersioning: "off" }));
         const loaded = Settings.load({
            argv: [],
            // Not a value it ever took: a retired name is not validated.
            env: { PUBLISHER_PACKAGE_VERSIONING: "true" },
            cwd: dir,
         });
         const why =
            "is ignored: packageVersioning was removed, and a publish from a location always publishes the immutable version its publisher.json declares, and a missing or non-semver version is refused (400) (see the release notes).";
         expect(loaded.warnings.map((warning) => warning.message)).toEqual([
            `PUBLISHER_PACKAGE_VERSIONING ${why}`,
            `"packageVersioning" in ${file} ${why}`,
         ]);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("warns that materialization.schedulerMaxFiresPerTick is ignored, by each name", () => {
      const why =
         "is ignored: materialization.schedulerMaxFiresPerTick was removed, and the scheduler fires at most 10 packages per sweep, and a capped package fires on a later one (see the release notes).";
      expect(
         Settings.load({
            argv: ["--materialization-scheduler-max-fires-per-tick", "3"],
            env: {
               PUBLISHER_MATERIALIZATION_SCHEDULER_MAX_FIRES_PER_TICK: "3",
            },
            cwd: "/nonexistent",
         }).warnings.map((warning) => warning.message),
      ).toEqual([
         `PUBLISHER_MATERIALIZATION_SCHEDULER_MAX_FIRES_PER_TICK ${why}`,
         `--materialization-scheduler-max-fires-per-tick ${why}`,
      ]);
   });

   it("lets a retired flag that took a value consume the next argument, and lists it among the value flags", () => {
      withSettings(
         { argv: ["--retrieval-egress-preset", "--host", "127.0.0.1"] },
         () => {
            // --host was the retired flag's value, so no host was given.
            expect(settings.source("host").kind).toBe("default");
         },
      );
      const valueFlags = flagsTakingAValue();
      for (const retired of RETIRED_SETTINGS) {
         for (const flag of retired.flags) {
            expect(valueFlags.includes(flag)).toBe(retired.takesValue === true);
         }
      }
   });

   it("refuses a flag given without its value", () => {
      const errors = Settings.load({
         argv: ["--admin_port"],
         env: {},
         cwd: "/nonexistent",
      })
         .errors()
         .map((error) => error.message);
      expect(errors).toEqual(["--admin_port has no value after it."]);
   });

   it("refuses an argument that is neither a flag nor a flag's value, wherever it is, without printing it", () => {
      const refused = (argv: string[]) =>
         Settings.load({ argv, env: {}, cwd: "/nonexistent" })
            .errors()
            .map((error) => error.message);
      expect(refused(["--root", "/srv", "stray"])).toEqual([
         "Argument 3, after --root, is neither a flag nor a flag's value. Remove it, or put its flag before it.",
      ]);
      expect(refused(["stray", "--root", "/srv"])).toEqual([
         "Argument 1 is neither a flag nor a flag's value. Remove it, or put its flag before it.",
      ]);
      expect(refused(["--init", "stray"])).toEqual([
         "--init takes no value, so it cannot be given a value: --init alone turns initializeStorage on. To turn it off, write --no-initialize-storage.",
      ]);
      // An unknown flag's likely value is not reported a second time.
      expect(refused(["--mcp_prot", "4041"])).toEqual([
         "Unknown flag --mcp_prot. Did you mean --mcp-port?",
      ]);
   });

   it("refuses an empty value, as an unset variable gives, and says so", () => {
      for (const argv of [
         ["--watch-env", ""],
         ["--watch-env="],
         ["--port", " "],
      ]) {
         const [message, ...rest] = Settings.load({
            argv,
            env: {},
            cwd: "/nonexistent",
         })
            .errors()
            .map((error) => error.message);
         expect(rest).toEqual([]);
         expect(message).toContain("was given an empty value");
         expect(message).toContain("that variable is unset or blank");
      }
   });

   it("lets the last of a repeated flag win, except --watch-env, which adds", () => {
      withSettings(
         {
            argv: [
               "--port",
               "1",
               "--port",
               "2",
               "--watch-env",
               "a",
               "--watch-env",
               "b",
            ],
         },
         () => {
            expect(settings.get("port")).toBe(2);
            expect(settings.get("watchEnvironments")).toEqual(["a", "b"]);
         },
      );
   });

   it("sets a boolean with its flag alone, and off with --no-", () => {
      withSettings(
         { argv: ["--init", "--no-mcp-config", "--no-admin-api-enabled"] },
         () => {
            expect(settings.get("initializeStorage")).toBe(true);
            expect(settings.get("mcp.configFileEnabled")).toBe(false);
            expect(settings.get("adminApiEnabled")).toBe(false);
         },
      );
   });

   it("lets a later --no- turn off a switch an earlier flag turned on", () => {
      // A scaffolded workspace's `npm start` passes --materialize-simulate,
      // and its documented opt-out is `npm start -- --no-materialize-simulate`,
      // which npm appends after it: the last flag wins.
      withSettings(
         {
            argv: [
               "--watch-env",
               "default",
               "--materialize-simulate",
               "--no-materialize-simulate",
            ],
         },
         () => {
            expect(settings.get("materialize.simulate")).toBe(false);
         },
      );
      withSettings(
         {
            argv: ["--no-materialize-simulate", "--materialize-simulate"],
         },
         () => {
            expect(settings.get("materialize.simulate")).toBe(true);
         },
      );
   });
});

describe("worker threads", () => {
   afterEach(() => Settings.install(undefined));

   it("get the same values, sources and errors as the thread that started them", () => {
      const parent = Settings.load({
         env: { PUBLISHER_MAX_QUERY_ROWS: "-1", MCP_PORT: "4141" },
         argv: ["--host", "10.0.0.1"],
         cwd: "/nonexistent",
      });
      const worker = Settings.fromWorkerData(
         structuredClone(parent.toWorkerData()),
      );
      for (const entry of REGISTRY) {
         const key = entry.key as SettingKey;
         let expected: unknown;
         try {
            expected = parent.get(key);
         } catch (error) {
            expect(() => worker.get(key)).toThrow((error as Error).message);
            continue;
         }
         expect(worker.get(key)).toEqual(expected as never);
         expect(worker.source(key)).toEqual(parent.source(key));
      }
   });
});

describe("step 1's rules, refused from step 3", () => {
   const warningsFor = (input: Parameters<typeof withSettings>[0]) =>
      withSettings(input, () =>
         Settings.current()
            .warnings.filter((warning) => warning.kind !== "deprecated")
            .map((warning) => warning.message),
      );
   /** Startup's errors, with the config file's path shown as `<file>`. */
   const errorsFor = (input: Parameters<typeof withSettings>[0]) =>
      withSettings(input, ({ serverRoot }) =>
         Settings.current()
            .errors()
            .map((error) =>
               error.message.replace(
                  path.join(serverRoot, "publisher.config.json"),
                  "<file>",
               ),
            ),
      );

   it("refuses a boolean the readers disagree on, and says how to write it", () => {
      expect(errorsFor({ env: { INITIALIZE_STORAGE: "1" } })).toEqual([
         'initializeStorage: INITIALIZE_STORAGE=1 is refused: it has always been read as off here, but every other boolean setting reads "1" as on. Write true or false.',
      ]);
      // A value both readers read the same way still works under today's name.
      withSettings({ env: { INITIALIZE_STORAGE: "true" } }, () => {
         expect(settings.get("initializeStorage")).toBe(true);
         expect(Settings.current().errors()).toEqual([]);
      });
   });

   it("refuses a negated variable's disagreement in the variable's own words", () => {
      const [message] = errorsFor({ env: { DISABLE_RESPONSE_LOGGING: "yes" } });
      expect(message).toContain(
         "DISABLE_RESPONSE_LOGGING=yes is refused: it has always been read as off here",
      );
   });

   it("fails a value no boolean reader accepts", () => {
      withSettings(
         { env: { PUBLISHER_ALLOW_PROXY_CONNECTIONS: "enabled" } },
         () => {
            expect(() => settings.get("allow.proxyConnections")).toThrow(
               'allow.proxyConnections from PUBLISHER_ALLOW_PROXY_CONNECTIONS: expected a boolean (true/false, 1/0, yes/no or on/off), got "enabled"',
            );
         },
      );
   });

   it("lists every bad value of one startup", () => {
      const errors = withSettings(
         { env: { MCP_PORT: "40a0", PUBLISHER_MAX_QUERY_ROWS: "-1" } },
         () =>
            Settings.current()
               .errors()
               .map((error) => error.message),
      );
      expect(errors).toEqual([
         'mcp.port from MCP_PORT: expected an integer from 0 to 65535, got "40a0"',
         'query.maxRows from PUBLISHER_MAX_QUERY_ROWS: expected an integer of at least 0, got "-1"',
      ]);
   });

   it("refuses a file key no setting reads, naming the nearest one", () => {
      expect(
         errorsFor({
            file: {
               adminApiEnable: false,
               query: { maxRows: 5, maxRow: 6 },
               mcp: { includeHiddenFiles: true },
               environments: [],
               retrieval: {},
            },
         }),
      ).toEqual([
         '<file> has "adminApiEnable", which no setting reads. Did you mean "adminApiEnabled"?',
         '<file> has "query.maxRow", which no setting reads. Did you mean "query.maxRows"?',
         '<file> has "mcp.includeHiddenFiles", which no setting reads. Did you mean "mcp.includeHiddenFilesAndSources"?',
      ]);
   });

   it("refuses a flat dotted key at the top of the file, and says how to nest it", () => {
      expect(errorsFor({ file: { "admin.allowedHosts": ["x"] } })).toEqual([
         '"admin.allowedHosts" in <file> cannot be read: a dotted name is not a path; nest it as {"admin": {"allowedHosts": …}}',
      ]);
   });

   it("keeps the unknown-key suggestion for a dotted name inside a section", () => {
      const [message] = errorsFor({
         file: { admin: { "allowed.hosts": ["x"] } },
      });
      expect(message).toEndWith(
         'has "admin.allowed.hosts", which no setting reads. Did you mean "admin.allowedHosts"?',
      );
   });

   it("keeps the variable-or-flag message for a flat dotted key the file must not carry", () => {
      const [message] = errorsFor({ file: { "materialize.simulate": true } });
      expect(message).toEndWith(
         "is a variable or a flag only (PUBLISHER_MATERIALIZE_SIMULATE, --materialize-simulate).",
      );
   });

   it("names a flat dotted key of a retired setting as retired, not as a nesting mistake", () => {
      const [message] = warningsFor({ file: { "materialize.enabled": false } });
      expect(message).toEndWith(
         "is ignored: materialize.enabled was removed, and materialization v2 is always on (see the release notes).",
      );
   });

   it("reads the nested form with no warning", () => {
      withSettings({ file: { admin: { allowedHosts: ["x"] } } }, () => {
         expect(Settings.current().warnings).toEqual([]);
         expect(settings.get("admin.allowedHosts")).toEqual(["x"]);
      });
   });
   it("refuses a section that is not an object, also one whose only settings the file cannot give", () => {
      for (const section of ["snowflake", "materialize", "mcp"]) {
         expect(errorsFor({ file: { [section]: 1 } })).toEqual([
            `Invalid "${section}" in publisher.config.json: expected an object.`,
         ]);
      }
      expect(errorsFor({ file: { snowflake: null } })).toEqual([]);
   });

   it("leaves `$schema` and other `$` keys to editors, at the top and in a section", () => {
      expect(
         errorsFor({
            file: {
               $schema: "./publisher.config.schema.json",
               $comment: "for editors",
               mcp: { $comment: "also here" },
            },
         }),
      ).toEqual([]);
      expect(
         warningsFor({ file: { $schema: "./publisher.config.schema.json" } }),
      ).toEqual([]);
   });

   it("refuses a launch setting in the file, and says what to set instead", () => {
      expect(errorsFor({ file: { root: "/srv" } })).toEqual([
         '"root" in <file> cannot be set there: it decides which file is read, or must not come from one, so it is a variable or a flag only (PUBLISHER_ROOT, --root).',
      ]);
   });

   it("refuses a setting the file must not carry, says so, and reads it from a variable", () => {
      const [message] = errorsFor({
         file: { materialize: { simulate: true } },
      });
      expect(message).toEndWith(
         "cannot be set there: it is never read from a config file, so it is a variable or a flag only (PUBLISHER_MATERIALIZE_SIMULATE, --materialize-simulate).",
      );
      withSettings({ env: { PUBLISHER_MATERIALIZE_SIMULATE: "true" } }, () => {
         expect(settings.get("materialize.simulate")).toBe(true);
      });
      withSettings({ argv: ["--materialize-simulate"] }, () => {
         expect(settings.get("materialize.simulate")).toBe(true);
      });
   });

   it("refuses every dlt setting in the file and says so", () => {
      const names = {
         command: ["PUBLISHER_DLT_COMMAND", "--dlt-command", ["uv"]],
         workDir: ["PUBLISHER_DLT_WORK_DIR", "--dlt-work-dir", "/w"],
         stagingMaxBytes: [
            "PUBLISHER_DLT_STAGING_MAX_BYTES",
            "--dlt-staging-max-bytes",
            1024,
         ],
      } as const;
      for (const [key, [variable, flag, value]] of Object.entries(names)) {
         const [message] = errorsFor({ file: { dlt: { [key]: value } } });
         expect(message).toMatch(
            new RegExp(`^"dlt\\.${key}" in .* cannot be set there: `),
         );
         expect(message).toEndWith(
            `it is never read from a config file, so it is a variable or a flag only (${variable}, ${flag}).`,
         );
      }
   });

   it("leaves a structured setting's own keys to its parser", () => {
      const input = {
         file: { theme: { anything: 1 }, retrieval: { indexing: {} } },
      };
      expect(warningsFor(input)).toEqual([]);
      expect(errorsFor(input)).toEqual([]);
   });
});

/**
 * Every setting, under each name it is read from today: a value its type
 * reads (the happy case) and one it does not (the sad case). The contract
 * table pins what each case means; these make sure no name is left out.
 */
describe("every setting, under each of its names", () => {
   const named = REGISTRY.filter((entry) => entry.kind !== "structured");

   /** A value each type reads, and one it does not, as a variable spells them. */
   function samples(entry: (typeof REGISTRY)[number]): {
      good: string;
      value: unknown;
      bad?: string;
   } {
      const type = entry.type;
      const today = entry.aliases.today?.reads;
      if (type instanceof BooleanType) {
         const good = today === "on-off" ? "on" : "true";
         return {
            good,
            value: entry.aliases.negated ? false : true,
            bad: "enabled",
         };
      }
      if (type instanceof IntegerType) {
         const n = [5000, 1000, 100, 10, 2, 1, 0].find((v) => type.allows(v))!;
         return { good: String(n), value: n, bad: "many" };
      }
      if (type instanceof NumberType) {
         return { good: "0.5", value: 0.5, bad: "half" };
      }
      if (type instanceof EnumType) {
         const v = type.values[type.values.length - 1];
         return { good: v, value: v, bad: "no-such-value" };
      }
      if (type instanceof ListType) {
         // A list whose items take a pattern (`contractLocationRoots`) takes
         // items it allows.
         const items = type.allows(["a", "b"]) ? ["a", "b"] : ["/a", "/b"];
         return {
            good: items.join(","),
            value: items,
            ...(type.item ? { bad: "a" } : {}),
         };
      }
      // Any text is a string, so a string with no pattern has no sad case as
      // a variable; one with a pattern takes a value the pattern allows, and
      // refuses one it does not.
      const text = ["x", "Acme_Publisher"].find((v) => type.allows(v))!;
      return type.allows("x")
         ? { good: text, value: text }
         : { good: text, value: text, bad: "x" };
   }

   for (const entry of named) {
      const key = entry.key as SettingKey;
      const { good, value, bad } = samples(entry);
      for (const name of entry.aliases.env ?? []) {
         it(`${key} reads ${name}`, () => {
            withSettings({ env: { [name]: good } }, () => {
               expect(settings.get(key) as unknown).toEqual(value);
               expect(settings.source(key)).toEqual({ kind: "env", name });
            });
         });
         if (bad === undefined) continue;
         it(`${key} refuses a bad ${name}`, () => {
            withSettings({ env: { [name]: bad } }, () => {
               const current = Settings.current();
               expect(() => settings.get(key)).toThrow(`${key} from ${name}`);
               expect(current.errors().length).toBe(1);
            });
         });
      }
      for (const flag of entry.aliases.flags ?? []) {
         const isSwitch = entry.type instanceof BooleanType;
         it(`${key} reads ${flag}`, () => {
            withSettings({ argv: isSwitch ? [flag] : [flag, good] }, () => {
               expect(settings.get(key) as unknown).toEqual(
                  isSwitch ? !flag.startsWith("--no-") : value,
               );
               expect(settings.source(key)).toEqual({
                  kind: "flag",
                  name: flag,
               });
            });
         });
         if (isSwitch || bad === undefined) continue;
         it(`${key} refuses a bad ${flag}`, () => {
            withSettings({ argv: [flag, bad] }, () => {
               expect(() => settings.get(key)).toThrow(`${key} from ${flag}`);
            });
         });
      }
      for (const filePath of entry.aliases.file ?? []) {
         const isBoolean = entry.type instanceof BooleanType;
         const nest = (leaf: unknown) => {
            const file: Record<string, unknown> = {};
            let node = file;
            const parts = filePath.split(".");
            for (const part of parts.slice(0, -1)) {
               node = (node[part] = {}) as Record<string, unknown>;
            }
            node[parts[parts.length - 1]] = leaf;
            return file;
         };
         const json = isBoolean
            ? true
            : entry.type instanceof IntegerType
              ? value
              : good;
         it(`${key} reads "${filePath}" in the file`, () => {
            withSettings({ env: KEY, file: nest(json) }, () => {
               expect(settings.get(key) as unknown).toEqual(
                  isBoolean ? true : value,
               );
               expect(settings.source(key).kind).toBe("file");
            });
         });
         it(`${key} refuses an object as "${filePath}" in the file`, () => {
            withSettings({ env: KEY, file: nest({ not: "a value" }) }, () => {
               expect(() => settings.get(key)).toThrow(key);
            });
         });
      }
   }
});

describe("step 2: the derived names", () => {
   /** A value each type reads, as a variable or flag and as the file holds it. */
   function sample(entry: (typeof REGISTRY)[number]): {
      raw: string;
      json: unknown;
      value: unknown;
   } {
      const type = entry.type;
      if (type instanceof BooleanType)
         return { raw: "true", json: true, value: true };
      if (type instanceof IntegerType) {
         const n = [5000, 1000, 100, 10, 2, 1, 0].find((v) => type.allows(v))!;
         return { raw: String(n), json: n, value: n };
      }
      if (type instanceof NumberType)
         return { raw: "0.5", json: 0.5, value: 0.5 };
      if (type instanceof EnumType) {
         const v = type.values[type.values.length - 1];
         return { raw: v, json: v, value: v };
      }
      if (type instanceof ListType) {
         const items = type.allows(["a", "b"]) ? ["a", "b"] : ["/a", "/b"];
         return { raw: items.join(","), json: items, value: items };
      }
      const text = [
         "x",
         "Acme_Publisher",
         "sample-token-0123456789",
         // A store secrets key: 32 bytes, no repeated byte.
         Buffer.from(Array.from({ length: 32 }, (_, i) => i)).toString("hex"),
      ].find((v) => type.allows(v))!;
      return { raw: text, json: text, value: text };
   }
   const named = REGISTRY.filter((entry) => entry.kind !== "structured");

   it("reads every setting from its derived variable", () => {
      for (const entry of named) {
         const { raw, value } = sample(entry);
         const name = derivedEnvName(entry.key);
         withSettings({ env: { [name]: raw } }, () => {
            const key = entry.key as SettingKey;
            expect(settings.get(key) as unknown, name).toEqual(value);
            expect(settings.source(key)).toEqual({ kind: "env", name });
         });
      }
   });

   it("reads every setting but a secret from its derived flag, and a boolean's --no- form", () => {
      for (const entry of named.filter(
         (entry) => !entry.secret && !entry.noFlag,
      )) {
         const { raw, value } = sample(entry);
         const flag = derivedFlagName(entry.key);
         const isSwitch = entry.type instanceof BooleanType;
         withSettings({ argv: isSwitch ? [flag] : [flag, raw] }, () => {
            expect(
               settings.get(entry.key as SettingKey) as unknown,
               flag,
            ).toEqual(value);
         });
         if (isSwitch) {
            const off = `--no-${flag.slice(2)}`;
            withSettings({ argv: [off] }, () => {
               expect(
                  settings.get(entry.key as SettingKey) as unknown,
                  off,
               ).toBe(false);
            });
         }
      }
      expect(
         Settings.load({
            argv: ["--admin-catalog-database", "x"],
            env: {},
            cwd: "/nonexistent",
         })
            .errors()
            .map((error) => error.message),
      ).toContain("Unknown flag --admin-catalog-database.");
      // No secrets, but the design gives them no flag: the flag their key
      // would derive is unknown, so startup fails and the setting keeps its
      // default.
      const noFlag: Array<[SettingKey, string, string, string]> = [
         ["modelPage", "--model-page", "viewer", "explorer"],
      ];
      for (const [key, flag, given, unchanged] of noFlag) {
         const loaded = Settings.load({
            argv: [flag, given],
            env: {},
            cwd: "/nonexistent",
         });
         expect(loaded.get(key)).toBe(unchanged);
         expect(
            loaded
               .errors()
               .some((error) =>
                  error.message.startsWith(`Unknown flag ${flag}`),
               ),
         ).toBe(true);
      }
   });

   it("reads every setting but a launch setting from its key in the file", () => {
      for (const entry of named.filter(
         (entry) => entry.kind !== "launch" && !entry.fileForbidden,
      )) {
         const { json, value } = sample(entry);
         const file: Record<string, unknown> = {};
         let node = file;
         const parts = entry.key.split(".");
         for (const part of parts.slice(0, -1)) {
            node = (node[part] ??= {}) as Record<string, unknown>;
         }
         node[parts[parts.length - 1]] = entry.secret
            ? "${SAMPLE_SECRET}"
            : json;
         // A secret's sample is a string the type allows ("x" where any is).
         const secret = entry.secret ? String(sample(entry).raw) : "x";
         withSettings({ env: { SAMPLE_SECRET: secret }, file }, () => {
            expect(
               settings.get(entry.key as SettingKey) as unknown,
               entry.key,
            ).toEqual(entry.secret ? secret : value);
            expect(settings.source(entry.key as SettingKey).kind).toBe("file");
         });
      }
   });

   it("refuses a bad value under every derived variable, flag and file key", () => {
      const bad = (entry: (typeof REGISTRY)[number]) => {
         const type = entry.type;
         if (type instanceof BooleanType) return { raw: "enabled", json: 1 };
         if (type instanceof IntegerType) return { raw: "many", json: "many" };
         if (type instanceof NumberType) return { raw: "half", json: "half" };
         if (type instanceof EnumType) return { raw: "nope", json: "nope" };
         if (type instanceof ListType) return { raw: undefined, json: 5 };
         return { raw: undefined, json: 5 };
      };
      for (const entry of named) {
         const key = entry.key as SettingKey;
         const { raw, json } = bad(entry);
         if (raw !== undefined) {
            const name = derivedEnvName(entry.key);
            withSettings({ env: { [name]: raw } }, () => {
               expect(() => settings.get(key), name).toThrow(
                  `${key} from ${name}`,
               );
            });
            if (
               !entry.secret &&
               !entry.noFlag &&
               !(entry.type instanceof BooleanType)
            ) {
               const flag = derivedFlagName(entry.key);
               withSettings({ argv: [flag, raw] }, () => {
                  expect(() => settings.get(key), flag).toThrow(
                     `${key} from ${flag}`,
                  );
               });
            }
         }
         if (entry.kind === "launch" || entry.fileForbidden || entry.secret) {
            continue;
         }
         const file: Record<string, unknown> = {};
         let node = file;
         const parts = entry.key.split(".");
         for (const part of parts.slice(0, -1)) {
            node = (node[part] ??= {}) as Record<string, unknown>;
         }
         node[parts[parts.length - 1]] = json;
         withSettings({ file }, () => {
            expect(() => settings.get(key), `${entry.key} in the file`).toThrow(
               entry.key,
            );
         });
      }
   });

   it("fails a default that reads a setting that failed, and reports the failure once", () => {
      withSettings({ file: { host: 5 } }, () => {
         expect(() => settings.get("mcp.host")).toThrow("host from ");
         expect(
            Settings.current()
               .errors()
               .map((error) => error.message),
         ).toEqual([
            expect.stringContaining("host from ") as unknown as string,
         ]);
      });
   });

   it("has one precedence for every setting: flag, then variable, then file", () => {
      withSettings(
         {
            env: { PUBLISHER_MCP_PORT: "4141" },
            argv: ["--mcp-port", "4242"],
            file: { mcp: { port: 4343 } },
         },
         () => expect(settings.get("mcp.port")).toBe(4242),
      );
      withSettings(
         { env: { PUBLISHER_MCP_PORT: "4141" }, file: { mcp: { port: 4343 } } },
         () => expect(settings.get("mcp.port")).toBe(4141),
      );
   });

   it("still reads an old name, with one deprecation warning naming the new one", () => {
      withSettings(
         { env: { MCP_PORT: "4141" }, argv: ["--mcp_port", "4141"] },
         () => {
            expect(settings.get("mcp.port")).toBe(4141);
            const current = Settings.current();
            expect(
               current.warnings
                  .filter((warning) => warning.kind === "deprecated")
                  .map((warning) => warning.message),
            ).toEqual([
               "--mcp_port is deprecated: use --mcp-port instead (mcp.port). A later release stops reading it.",
               "MCP_PORT is deprecated: set PUBLISHER_MCP_PORT instead (mcp.port). A later release stops reading it.",
            ]);
            expect(current.deprecatedNames).toEqual(["--mcp_port", "MCP_PORT"]);
         },
      );
   });

   it("keeps the short flags the design keeps, without a warning", () => {
      withSettings({ argv: ["--init", "--watch-env", "e"] }, () => {
         expect(settings.get("initializeStorage")).toBe(true);
         expect(settings.get("watchEnvironments")).toEqual(["e"]);
         expect(Settings.current().deprecatedNames).toEqual([]);
      });
   });

   it("fails a setting given different values under an old and a new name, compared after parsing", () => {
      withSettings(
         { env: { MCP_PORT: "4141", PUBLISHER_MCP_PORT: "4242" } },
         () => {
            expect(() => settings.get("mcp.port")).toThrow(
               "mcp.port is given different values under its old and new names: MCP_PORT (4141) and PUBLISHER_MCP_PORT (4242). Remove the old one.",
            );
         },
      );
      // A negated old name agrees with the positive new one.
      withSettings(
         {
            env: {
               PUBLISHER_NO_MCP_CONFIG: "1",
               PUBLISHER_MCP_CONFIG_FILE_ENABLED: "false",
            },
         },
         () => expect(settings.get("mcp.configFileEnabled")).toBe(false),
      );
      withSettings(
         {
            env: {
               PUBLISHER_NO_MCP_CONFIG: "1",
               PUBLISHER_MCP_CONFIG_FILE_ENABLED: "true",
            },
         },
         () =>
            expect(() => settings.get("mcp.configFileEnabled")).toThrow(
               "given different values",
            ),
      );
   });

   it("never shows a secret in a conflict", () => {
      withSettings(
         {
            env: {
               EMBEDDING_API_KEY: "sk-old",
               PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY: "sk-new",
            },
         },
         () => {
            let message = "";
            try {
               settings.get("retrieval.embedding.apiKey");
            } catch (error) {
               message = (error as Error).message;
            }
            expect(message).toContain("given different values");
            expect(message).not.toContain("sk-");
         },
      );
   });

   it("fails a literal secret in the file, and reads one given as a ${VAR}", () => {
      withSettings({ file: { authorize: { bypassSecret: "s3cret" } } }, () => {
         expect(() => settings.get("authorize.bypassSecret")).toThrow(
            "a secret in the file must be one ${VAR} reference and nothing else, not the value itself or part of it",
         );
      });
      // A literal around a reference is still a literal in the file, even
      // when the variable is empty.
      withSettings(
         {
            env: { X: "" },
            file: { retrieval: { llm: { apiKey: "sk-live-abc${X}" } } },
         },
         () =>
            expect(() => settings.get("retrieval.llm.apiKey")).toThrow(
               "must be one ${VAR} reference and nothing else",
            ),
      );
      withSettings(
         {
            env: { BYPASS: "s3cret" },
            file: { authorize: { bypassSecret: "${BYPASS}" } },
         },
         () => expect(settings.get("authorize.bypassSecret")).toBe("s3cret"),
      );
   });

   it("fails an unset ${VAR} in the file only when no flag or variable gives the setting", () => {
      const file = { retrieval: { llm: { apiKey: "${NOPE}" } } };
      withSettings(
         { env: { PUBLISHER_RETRIEVAL_LLM_API_KEY: "sk-env" }, file },
         () => {
            expect(settings.get("retrieval.llm.apiKey")).toBe("sk-env");
            expect(Settings.current().errors()).toEqual([]);
         },
      );
      withSettings({ file }, () =>
         expect(() => settings.get("retrieval.llm.apiKey")).toThrow(
            "${NOPE} is not set",
         ),
      );
   });

   it("collects a conflict on a launch setting rather than throwing out of the load", () => {
      // The image's CMD passes --server_root; an operator sets the new variable.
      const loaded = Settings.load({
         argv: ["--server_root", "/publisher"],
         env: { PUBLISHER_ROOT: "/data" },
         cwd: "/nonexistent",
      });
      expect(loaded.errors().map((error) => error.message)).toEqual([
         'root is given different values under its old and new names: --server_root ("/publisher") and PUBLISHER_ROOT ("/data"). Remove the old one.',
      ]);
      expect(loaded.configPath).toBeUndefined();
      const config = Settings.load({
         argv: [],
         env: { PUBLISHER_CONFIG_PATH: "/a.json", PUBLISHER_CONFIG: "/b.json" },
         cwd: "/nonexistent",
      });
      expect(config.errors()).toHaveLength(1);
      expect(config.errors()[0].message).toContain(
         "config is given different values",
      );
   });

   it("compares a list's repeated flags as the list they build, and an unordered list as a set", () => {
      withSettings(
         {
            env: { PUBLISHER_WATCH: "a,b" },
            argv: ["--watch-env", "a", "--watch-env", "b"],
         },
         () => expect(settings.get("watchEnvironments")).toEqual(["a", "b"]),
      );
      // Only the first environment auto-reloads, so order matters there.
      withSettings(
         {
            env: { PUBLISHER_WATCH: "a,b" },
            argv: ["--watch-env", "b", "--watch-env", "a"],
         },
         () =>
            expect(() => settings.get("watchEnvironments")).toThrow(
               'PUBLISHER_WATCH (["a","b"]) and --watch-env (["b","a"])',
            ),
      );
      withSettings(
         {
            env: {
               MCP_CORS_ORIGINS: "https://a.test,https://b.test",
               PUBLISHER_MCP_CORS_ORIGINS: "https://b.test,https://a.test",
            },
         },
         () =>
            expect(settings.get("mcp.corsOrigins")).toEqual([
               "https://b.test",
               "https://a.test",
            ]),
      );
      withSettings(
         {
            env: {
               MCP_CORS_ORIGINS: "https://a.test",
               PUBLISHER_MCP_CORS_ORIGINS: "https://b.test",
            },
         },
         () =>
            expect(() => settings.get("mcp.corsOrigins")).toThrow(
               "given different values",
            ),
      );
   });

   it("names the Kubernetes Service behind a tcp:// port variable", () => {
      withSettings({ env: { PUBLISHER_MCP_PORT: "tcp://10.0.0.1:4040" } }, () =>
         expect(() => settings.get("mcp.port")).toThrow(
            'mcp.port from PUBLISHER_MCP_PORT: expected an integer from 0 to 65535, got "tcp://10.0.0.1:4040". That is the variable Kubernetes sets for a Service named "publisher-mcp" in the pod\'s namespace: set enableServiceLinks: false in the pod spec, or rename the Service.',
         ),
      );
      withSettings({ env: { PUBLISHER_MCP_PORT: "40a0" } }, () => {
         let message = "";
         try {
            settings.get("mcp.port");
         } catch (error) {
            message = (error as Error).message;
         }
         expect(message).not.toContain("Kubernetes");
      });
   });

   it("reads --switch=true and --switch=false for a live boolean switch, and refuses any other joined value", () => {
      const load = (argv: string[]) =>
         Settings.load({ argv, env: {}, cwd: "/nonexistent" });
      const off = load(["--admin-api-enabled=false"]);
      expect(off.errors()).toEqual([]);
      expect(off.get("adminApiEnabled")).toBe(false);
      expect(
         off.warnings.filter((warning) => /Unknown flag/.test(warning.message)),
      ).toEqual([]);
      const on = load(["--no-admin-api-enabled", "--admin-api-enabled=true"]);
      expect(on.errors()).toEqual([]);
      expect(on.get("adminApiEnabled")).toBe(true);
      // The last one wins, as it does for a switch written without a value.
      expect(
         load(["--admin-api-enabled=true", "--no-admin-api-enabled"]).get(
            "adminApiEnabled",
         ),
      ).toBe(false);
      for (const argv of [
         ["--admin-api-enabled=yes"],
         ["--admin-api-enabled="],
         ["--no-admin-api-enabled=false"],
      ]) {
         const refused = load(argv)
            .errors()
            .map((error) => error.message);
         expect(refused).toHaveLength(1);
         expect(refused[0]).toContain(argv[0].split("=")[0]);
         expect(refused[0]).toContain("true or false");
      }
   });
   it("refuses a value after a boolean flag, and names the flag that turns it off", () => {
      const loaded = Settings.load({
         argv: ["--allow-proxy-connections", "false"],
         env: {},
         cwd: "/nonexistent",
      });
      expect(loaded.errors().map((error) => error.message)).toEqual([
         '--allow-proxy-connections takes no value, so it cannot be given "false": --allow-proxy-connections alone turns allow.proxyConnections on. To turn it off, write --no-allow-proxy-connections.',
      ]);
      // Any word after a switch, not only a boolean: a typo of false must not
      // leave the switch on.
      expect(
         Settings.load({
            argv: ["--allow-proxy-connections", "flase"],
            env: {},
            cwd: "/nonexistent",
         })
            .errors()
            .map((error) => error.message),
      ).toEqual([
         "--allow-proxy-connections takes no value, so it cannot be given a value: --allow-proxy-connections alone turns allow.proxyConnections on. To turn it off, write --no-allow-proxy-connections.",
      ]);
      // The word itself is not shown: it may be a secret put in the wrong place.
      const secret = Settings.load({
         argv: ["--no-frozen-config", "hunter2"],
         env: {},
         cwd: "/nonexistent",
      })
         .errors()
         .map((error) => error.message)
         .join("\n");
      expect(secret).toContain("--no-frozen-config takes no value");
      expect(secret).not.toContain("hunter2");
      const plain = Settings.load({
         argv: ["--allow-proxy-connections", "--port", "4000"],
         env: {},
         cwd: "/nonexistent",
      });
      expect(plain.errors()).toEqual([]);
      expect(plain.get("allow.proxyConnections")).toBe(true);
   });
});
