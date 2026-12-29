// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Settings that were removed or deprecated. None is read as itself any more; each name a
 * deployment may still set (its variables, flags and file key, the ones it
 * shipped under) is warned about at startup as ignored, rather than dropped in
 * silence, unless its entry `becomes` another setting's value. An entry stays
 * for as long as a deployment may still carry the name.
 */
export interface RetiredSetting {
   /** The removed setting's key. */
   key: string;
   /** The variables it was read from. */
   env: readonly string[];
   /** Its flags, both spellings of a switch. */
   flags: readonly string[];
   /** Whether its flag took a value (`--name <value>`), not a switch. */
   takesValue?: boolean;
   /**
    * Its path in `publisher.config.json`; for a setting that was its block's
    * only key, the block, so whatever the block still holds is warned about.
    */
   file: string;
   /** What happens now instead, for the warning. */
   now: string;
   /**
    * A switch whose `false` is still read, deprecated, as this value of
    * another setting, because ignoring it would change what the process is.
    * `true` (the switch's default) only warns, and fails startup when that
    * setting holds this value. A value that is neither fails startup.
    */
   becomes?: { key: "role"; value: string };
}

/** What replaced the per-database session cap, for its warnings. */
const PER_CONNECTION_POOLS =
   "pools are per connection now: it sizes nothing, and nothing is translated from it. Size each connection with sessions.queryPoolSize and sessions.buildPoolSize (a connection's own queryPoolSize and buildPoolSize), against the database's max_connections; it is refused in a later release";

export const RETIRED_SETTINGS: readonly RetiredSetting[] = [
   {
      key: "servingApiEnabled",
      env: ["PUBLISHER_SERVING_API_ENABLED"],
      flags: ["--serving-api-enabled", "--no-serving-api-enabled"],
      file: "servingApiEnabled",
      now: "`true` is the default (`role: serve`), so remove the line",
      becomes: { key: "role", value: "admin" },
   },
   {
      key: "materialize.enabled",
      env: ["PUBLISHER_MATERIALIZE_ENABLED", "PUBLISHER_MATERIALIZE"],
      flags: ["--materialize-enabled", "--no-materialize-enabled"],
      file: "materialize.enabled",
      now: "materialization v2 is always on",
   },
   {
      key: "persist.storageMode",
      env: ["PUBLISHER_PERSIST_STORAGE_MODE", "PERSIST_STORAGE_MODE"],
      flags: ["--persist-storage-mode"],
      takesValue: true,
      file: "persist.storageMode",
      now: "a storage= declaration fails the load (storage-retired): write #(extract) into=…",
   },
   {
      key: "persist.collisionEnforcementEnabled",
      env: [
         "PUBLISHER_PERSIST_COLLISION_ENFORCEMENT_ENABLED",
         "PERSIST_COLLISION_ENFORCE",
      ],
      flags: [
         "--persist-collision-enforcement-enabled",
         "--no-persist-collision-enforcement-enabled",
      ],
      file: "persist.collisionEnforcementEnabled",
      now: "two persist sources resolving to the same table always fail the publish and the load",
   },
   {
      key: "persist.addressIncludesDestination",
      env: ["PUBLISHER_PERSIST_ADDRESS_INCLUDES_DESTINATION"],
      flags: [
         "--persist-address-includes-destination",
         "--no-persist-address-includes-destination",
      ],
      file: "persist.addressIncludesDestination",
      now: "no table is built in a storage destination but an extract, whose address is its own",
   },
   {
      key: "materialize.gatedSources",
      env: ["PUBLISHER_MATERIALIZE_GATED_SOURCES"],
      flags: ["--materialize-gated-sources", "--no-materialize-gated-sources"],
      file: "materialize.gatedSources",
      now: "it stays off until a security review: a stored table answers past a row-level gate only under its source's own gate",
   },
   {
      // Never had a flag.
      key: "packageVersioning",
      env: ["PUBLISHER_PACKAGE_VERSIONING"],
      flags: [],
      file: "packageVersioning",
      now: "a publish from a location always publishes the immutable version its publisher.json declares, and a missing or non-semver version is refused (400)",
   },
   {
      key: "inputs.recheckSweepSeconds",
      env: ["PUBLISHER_INPUTS_RECHECK_SWEEP_SECONDS"],
      flags: ["--inputs-recheck-sweep-seconds"],
      takesValue: true,
      file: "inputs.recheckSweepSeconds",
      now: "the inputs of a version are checked while queries and builds use them, and on POST …/versions/{v}/checks, never on a timer",
   },
   {
      key: "materialization.schedulerMaxFiresPerTick",
      env: ["PUBLISHER_MATERIALIZATION_SCHEDULER_MAX_FIRES_PER_TICK"],
      flags: ["--materialization-scheduler-max-fires-per-tick"],
      takesValue: true,
      file: "materialization.schedulerMaxFiresPerTick",
      now: "the scheduler fires at most 10 packages per sweep, and a capped package fires on a later one",
   },
   {
      key: "workloadLog.store",
      env: ["PUBLISHER_WORKLOAD_LOG_STORE"],
      flags: ["--workload-log-store"],
      takesValue: true,
      file: "workloadLog.store",
      now: "the access records are kept in the logs store, set by PUBLISHER_LOGS_ENABLED and PUBLISHER_LOGS_RETENTION_DAYS",
   },
   {
      key: "workloadLog.retentionDays",
      env: ["PUBLISHER_WORKLOAD_LOG_RETENTION_DAYS"],
      flags: ["--workload-log-retention-days"],
      takesValue: true,
      file: "workloadLog.retentionDays",
      now: "the access records are kept in the logs store, set by PUBLISHER_LOGS_ENABLED and PUBLISHER_LOGS_RETENTION_DAYS",
   },
   {
      key: "workloadLog.maxRows",
      env: ["PUBLISHER_WORKLOAD_LOG_MAX_ROWS"],
      flags: ["--workload-log-max-rows"],
      takesValue: true,
      file: "workloadLog.maxRows",
      now: "the access records are kept in the logs store, set by PUBLISHER_LOGS_ENABLED and PUBLISHER_LOGS_RETENTION_DAYS",
   },
   {
      key: "retrieval.egress.preset",
      env: ["PUBLISHER_RETRIEVAL_EGRESS_PRESET"],
      flags: ["--retrieval-egress-preset"],
      takesValue: true,
      file: "retrieval.egress",
      now: "the #(index) tag alone decides whether a dimension's values reach the configured embedding provider and LLM; to keep them on this machine, set retrieval.dimensionValues.enabled to false",
   },
   {
      // Never had a flag.
      key: "packageInlineFields",
      env: ["PUBLISHER_PACKAGE_INLINE_FIELDS"],
      flags: [],
      file: "packageInlineFields",
      now: "a package response never carries the fields that moved off it: read each at its own route (GET …/packages/{pkg}/status, …/build-plan, …/entities, …/embedding-index, …/classification)",
   },
   {
      // Its old names too: postgres.poolMax was read as this setting.
      // deprecation:sessions-per-database
      key: "sessions.perDatabase",
      env: ["PUBLISHER_SESSIONS_PER_DATABASE", "PUBLISHER_POSTGRES_POOL_MAX"],
      flags: ["--sessions-per-database", "--postgres-pool-max"],
      takesValue: true,
      file: "sessions.perDatabase",
      now: PER_CONNECTION_POOLS,
   },
   {
      // sessions.perDatabase's old file key, which lived in a block of its own.
      // deprecation:sessions-per-database
      key: "postgres.poolMax",
      env: [],
      flags: [],
      file: "postgres",
      now: PER_CONNECTION_POOLS,
   },
   {
      // deprecation:sessions-per-database
      key: "sessions.statementsPerDatabase",
      env: ["PUBLISHER_SESSIONS_STATEMENTS_PER_DATABASE"],
      flags: ["--sessions-statements-per-database"],
      takesValue: true,
      file: "sessions.statementsPerDatabase",
      now: "a connection's pool size is its statement limit (sessions.queryPoolSize, sessions.buildPoolSize); it is refused in a later release",
   },
   {
      // Never had a variable or a flag.
      key: "retrieval.indexing.maxEntities",
      env: [],
      flags: [],
      file: "retrieval.indexing",
      now: "the search index has no entity cap",
   },
];

/** The warning for one name of a retired setting that is still set. */
export function retiredSettingWarning(
   name: string,
   retired: RetiredSetting,
): string {
   const { becomes } = retired;
   return becomes
      ? `${name} is ignored: ${retired.key} is deprecated, replaced by \`${becomes.key}\`, and ${retired.now} (see the release notes).`
      : `${name} is ignored: ${retired.key} was removed, and ${retired.now} (see the release notes).`;
}

/** The startup failure for one name of a retired switch set to neither true nor false. */
export function retiredSettingRefusal(
   name: string,
   retired: RetiredSetting,
): string {
   return `${name} is refused: \`${retired.key}\` is deprecated, replaced by \`${retired.becomes?.key}\`, and this value is neither true nor false (see the release notes).`;
}
