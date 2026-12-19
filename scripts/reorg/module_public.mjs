// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Each module's public files (decision D5, 2026-12-18; the entry column of the
// server structure plan, section 2). A file outside a module imports only the
// files listed for it; everything else in the module is its own. Lint rule
// R21 in eslint.config.mjs (`publisher/import-direction`) enforces it.
//
// - A module is a directory, src-relative. A file belongs to the longest
//   module whose directory contains it; a subdirectory with no entry of its
//   own is part of its parent.
// - An entry is a module id relative to the module, without extension:
//   `package_load_pool`, `load/package_load_pool`. `index` (or the directory
//   itself) is the module's index. An entry ending in `/` admits everything
//   under that subdirectory (`mappers/`).
// - `"open"` marks an open library: every file is public, held by the layer
//   rules instead (core/, model/, governance/, reports/, deprecated/,
//   controller/).
// - No re-export `index.ts` barrels: a module may have one narrow facade file
//   that defines or wraps a small surface; one that re-exports everything is
//   a barrel and is refused in review.
// - Two modules declare their surfaces in their own rules and are not listed
//   here: service/environment/ (R18) and service/materialization/ (R10).
//
// MODULE_PUBLIC_ALLOWLIST is R21's ratchet: the outside imports of a module's
// internals that stood when the rule was installed, one "<importer> ->
// <module>" pair each. It is R21's own, not part of IMPORT_DIRECTION_ALLOWLIST,
// so it never excuses a pair from another rule. It only shrinks:
// src/module_public.spec.ts fails on a stale entry.

export const MODULE_PUBLIC = {
  boot: ["server"],
  routes: ["main_app", "admin", "mcp", "app_services"],
  controller: "open",
  mcp: ["server"],
  usecases: ["query", "connections"],
  retrieval: ["service", "registry", "config"],
  "service/server_root": ["environment_store", "environment_ports"],
  "service/admin": ["catalog_admin"],
  "service/package": ["package", "model", "load/package_load_pool"],
  "service/compile": ["compile_source"],
  "service/query": [
    "model_serving",
    "query_concurrency",
    "query_request_timeout",
  ],
  "service/extracts": ["extract_types", "extract_binding", "extract_scan"],
  "service/inputs": ["contract", "binding_check"],
  "service/entities": ["plan", "extract", "to_api"],
  "service/versions": ["version_service"],
  // skill_sets joins when skills/package_workflows.ts is split (plan §4.2).
  "service/skills": ["package_skills"],
  "service/logs": ["builtin_environment", "log_store_exporter"],
  "service/deprecated": "open",
  "service/package_sources": ["index", "https_fetch"],
  "service/connections": [
    "connection",
    "connection_config",
    "connection_type",
    "query_metadata",
    "types",
  ],
  "service/duckdb": [
    "duckdb_lockdown",
    "duckdb_session_setup",
    "duckdb_instance_sharing",
  ],
  "service/sessions": ["broker", "scope"],
  "service/syncs": ["sync_service", "sync_schemas"],
  "service/model": "open",
  "service/governance": "open",
  "service/reports": "open",
  "service/core": "open",
  storage: [
    "DatabaseInterface",
    "StorageManager",
    "catalog_driver",
    "mappers/",
  ],
  settings: ["index", "external"],
  deprecations: ["registry", "deprecation_notes"],
  "service/locks": ["index"],
};

export const MODULE_PUBLIC_ALLOWLIST = {};

const MODULES = Object.keys(MODULE_PUBLIC).sort((a, b) => b.length - a.length);
const moduleOf = (id) =>
  MODULES.find((m) => id === m || id.startsWith(`${m}/`));

/** True when `m` (a src-relative module id) is a module's internal file. */
export function isModuleInternal(m) {
  const mod = moduleOf(m);
  if (mod === undefined) return false;
  const entries = MODULE_PUBLIC[mod];
  if (entries === "open") return false;
  const rel = m === mod ? "index" : m.slice(mod.length + 1);
  return !entries.some((e) =>
    e.endsWith("/") ? rel.startsWith(e) : rel === e,
  );
}

/** R21, in IMPORT_DIRECTION_RULES' shape. */
export const MODULE_PUBLIC_RULE = {
  id: "R21",
  from: () => true,
  // `opts.ignoreAllowlist`: the ratchet's own spec asks whether a listed
  // pair still violates the rule.
  to: (m, f, _names, opts) => {
    if (
      !opts?.ignoreAllowlist &&
      Object.hasOwn(MODULE_PUBLIC_ALLOWLIST, `${f} -> ${m}`)
    )
      return false;
    const mod = moduleOf(m);
    if (mod === undefined) return false;
    // Inside its own module a file imports anything there.
    if (f.startsWith(`${mod}/`)) return false;
    return isModuleInternal(m);
  },
  allowTypeImports: false,
  message:
    "import a module through its public files (module_public.mjs), never its internals",
};
