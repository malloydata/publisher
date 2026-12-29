// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { fixupConfigRules, fixupPluginRules } from "@eslint/compat";
import { FlatCompat } from "@eslint/eslintrc";
import js from "@eslint/js";
import typescriptEslint from "@typescript-eslint/eslint-plugin";
import tsParser from "@typescript-eslint/parser";
import globals from "globals";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
   MATERIALIZATION_HEADER_ALLOWLIST,
   MATERIALIZATION_HISTORY_ALLOWLIST,
   MATERIALIZATION_IMPORT_ALLOWLIST,
} from "./materialization_allowlists.mjs";
import {
   DRIVELESS_FILE_URL_BASELINE,
   isDrivelessFileURL,
} from "./driveless_file_url_baseline.mjs";
import { MODULE_STATE_ALLOWLIST } from "./module_state_allowlist.mjs";
import { MODULE_PUBLIC_RULE } from "./module_public.mjs";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const compat = new FlatCompat({
   baseDirectory: __dirname,
   recommendedConfig: js.configs.recommended,
   allConfig: js.configs.all,
});

// The Explorer package itself. Only a page that has checked
// `useServer().modelPage` may show it, so only its own files may import it
// (EXPLORER_FILES, below), statically or lazily; the rest reach it through the
// SDK's Explorer modules (EXPLORER_MODULE_IMPORTS). Its stylesheet is the one
// exception (EXPLORER_STYLESHEET_FILES).
const EXPLORER_PACKAGE_MESSAGE =
   "The Explorer is shown only where useServer().modelPage allows it (PUBLISHER_MODEL_PAGE=viewer hides it): reach it through the SDK's SourcesExplorer, ModelExplorer or ExplorerPage.";
const EXPLORER_PACKAGE_IMPORTS = [
   {
      group: ["@malloydata/malloy-explorer", "@malloydata/malloy-explorer/**"],
      message: EXPLORER_PACKAGE_MESSAGE,
   },
];
const EXPLORER_PACKAGE_LAZY_IMPORT = [
   "error",
   {
      // no-restricted-imports does not see a lazy import.
      selector: "ImportExpression[source.value=/malloy-explorer/]",
      message: EXPLORER_PACKAGE_MESSAGE,
   },
];
// The Explorer itself. A server shows it unless `PUBLISHER_MODEL_PAGE=viewer`,
// and the Console keeps both pages, so it is exempt from every rule above.
// Named one by one, so a new file that reaches for the Explorer is still
// refused.
const EXPLORER_FILES = [
   "packages/sdk/src/components/Model/SourcesExplorer.tsx",
];
// The SDK's own Explorer modules, and the query builder's loader. Only a page
// that has checked `useServer().modelPage` may show the Explorer, so only
// these files may import them: `Model` (through `ExplorerPage`), the legacy
// notebook's "Data sources" (`NotebookCell`), the Explorer's own chain, and
// the barrels that export it. A type import is fine.
const EXPLORER_MODULE_MESSAGE =
   "is the Explorer, which a server with PUBLISHER_MODEL_PAGE=viewer does not show: only a page that checks useServer().modelPage may import it. Add the file to EXPLORER_CALLERS in eslint.config.mjs once it does.";
const EXPLORER_MODULE_IMPORTS = [
   {
      group: [
         "**/SourcesExplorer",
         "**/ModelExplorer",
         "**/ModelExplorerDialog",
         "**/ExplorerPage",
      ],
      allowTypeImports: true,
      message: `This module ${EXPLORER_MODULE_MESSAGE}`,
   },
   {
      group: ["**/Model", "**/components"],
      importNames: ["ModelExplorer", "ModelExplorerDialog", "SourcesExplorer"],
      allowTypeImports: true,
      message: `ModelExplorer, ModelExplorerDialog and SourcesExplorer: each ${EXPLORER_MODULE_MESSAGE}`,
   },
   {
      group: ["**/loadMalloy"],
      importNames: ["loadQueryBuilder"],
      message: `loadQueryBuilder loads the Explorer's query builder, and ${EXPLORER_MODULE_MESSAGE}`,
   },
];
// The Console reaches the same components through the SDK's package name.
const EXPLORER_IMPORT_NAMES = [
   "error",
   {
      paths: [
         {
            name: "@malloy-publisher/sdk",
            importNames: [
               "ModelExplorer",
               "ModelExplorerDialog",
               "SourcesExplorer",
            ],
            allowTypeImports: true,
            message: `ModelExplorer, ModelExplorerDialog and SourcesExplorer: each ${EXPLORER_MODULE_MESSAGE}`,
         },
      ],
   },
];
const EXPLORER_CALLERS = [
   "packages/sdk/src/index.ts",
   "packages/sdk/src/components/index.ts",
   "packages/sdk/src/components/Model/index.ts",
   "packages/sdk/src/components/Model/Model.tsx",
   "packages/sdk/src/components/Model/ExplorerPage.tsx",
   "packages/sdk/src/components/Model/ModelExplorer.tsx",
   "packages/sdk/src/components/Model/ModelExplorerDialog.tsx",
   "packages/sdk/src/components/Report/malloynb/NotebookCell.tsx",
   "packages/sdk/src/**/*.spec.{ts,tsx}",
];
// Files that load only the Explorer's stylesheet: that one import is allowed,
// and every other ban still holds.
const EXPLORER_STYLESHEET_FILES = [
   "packages/app/src/App.tsx",
   "packages/sdk/src/components/Model/ExplorerPage.tsx",
   "packages/sdk/src/components/Report/malloynb/CellRunnerView.tsx",
];
// The bare package goes in `paths`: a negated pattern cannot re-include
// `styles.css` once a pattern matching its parent has excluded it.
const EXPLORER_PACKAGE_IMPORTS_BUT_STYLESHEET = {
   paths: [
      {
         name: "@malloydata/malloy-explorer",
         message: EXPLORER_PACKAGE_MESSAGE,
      },
   ],
   patterns: [
      {
         ...EXPLORER_PACKAGE_IMPORTS[0],
         group: [
            "@malloydata/malloy-explorer/**",
            "!@malloydata/malloy-explorer/styles.css",
         ],
      },
   ],
};

// ---------------------------------------------------------------------------
// Import direction (docs: the architecture refactor's dependency rule).
//
//   R1  the domain (service/**, usecases/**, and the root leaves
//       duckdb_fatal.ts and http_retry.ts) and retrieval/** never import
//       mcp/**, controller/** or routes/** -- not even for a type.
//   R2  mcp/** never imports a VALUE from controller/**: a tool receives the
//       use-case instance it calls, it does not construct one. `import type`
//       (or an import whose every specifier is `type`) is allowed.
//   R3  service/governance/** never imports service/package/model.ts.
//   R4  the domain (R1's) never imports retrieval/** -- not even for a type. The
//       domain loads packages; retrieval indexes them. What package loading
//       reads from a package's `retrieval` manifest block lives in
//       service/package/package_retrieval_settings.ts, which retrieval imports.
//   R5-R11  materialization's layers (service/materialization/README.md).
//   R12 service/extracts and materialization: extracts enter materialization
//       as everyone else does (R10), and read the declaration reader
//       (plan/declaration.ts) besides, R10's one exception: through index.ts
//       it is an import cycle (index.ts loads modules that load
//       service/extracts, which would read index.ts before it initializes).
//       Materialization imports only the extract modules a build or a served
//       copy reads (MZ_MAY_IMPORT_EXTRACTS).
//   R13 controller/** and routes/** never import storage/** but its mappers
//       (storage/mappers/**), where a record becomes its wire shape
//       (docs/publisher-v1.md, step 3).
//   R14 storage/** never imports api.ts but in storage/mappers/**: a record
//       is the storage's own shape, never the API's.
//   R15-R19  the server domain's layering rules SD-R13 to SD-R17
//       (docs/design/server-domain.md, section 4.3), each counting type-only
//       imports:
//   R15 (SD-R13) service/core/** imports only service/core,
//       materialization/domain, settings/**, service/locks/**,
//       deprecations/**, the hash primitives and the root leaves (a root
//       file that is not an entry point); storage/** only through an
//       interface.
//   R16 (SD-R14) an adapter (controller/**, mcp/**, routes/**, runtime/**,
//       usecases/**, logs-package/**, malloy_behaviour/**, and the root
//       entry points: server.ts, main_server.ts and the rest) never imports
//       service/environment (today's service/environment/environment.ts, and the
//       service/environment/ directory it becomes).
//   R17 (SD-R15) service/materialization/** never imports
//       service/versions/**.
//   R18 (SD-R16) inside service/environment/: version_slot.ts imports
//       nothing there (its index included); a coordinator imports
//       version_slot.ts and its own subdirectory, never another coordinator
//       or the index; only environment.ts and package_node.ts compose them,
//       so a file outside imports only those two, version_slot.ts or the
//       index, never a coordinator.
//   R19 (SD-R17) only service/locks/** imports a mutex (the `async-mutex`
//       package), anywhere in src/. A rule with `bare: true` also judges a
//       package specifier, by its package's name (a subpath included). The
//       other half of SD-R17, "or builds a promise-chain lock", is not an
//       import and no lint sees it: such a lock is held by review alone.
//   R20 service/address/digest.ts, the hash primitives, imports nothing
//       from src/, not even a type: R5 and R11 let the layers that import
//       almost nothing import it, which holds only while it is a leaf.
//
// A local rule rather than `no-restricted-imports`: the core rule matches the
// specifier text, so `../mcp/x` and `../../mcp/x` need a pattern per directory
// depth, it cannot except one file pair without exempting the whole file, and
// it does not see `import()` or `import("x").T`. eslint-plugin-import (and its
// `no-restricted-paths`) is not a dependency. This rule resolves each relative
// specifier against the importing file, so it judges the module, not the text.
// Specs and test helpers are exempt (see the block that enables it, below).
//
// IMPORT_DIRECTION_ALLOWLIST is today's violations, one entry per file pair
// ("<importer, src-relative, with extension> -> <imported module, src-relative,
// no extension>"), each tagged with the slice of the architecture plan that
// removes it. It must shrink to empty. src/import_direction.spec.ts fails when
// an entry is stale (the import is gone: delete the entry) and when the tree
// has a violation the list does not name (fix the import; do not add it).
// ---------------------------------------------------------------------------
const SERVER_SRC = path.join(__dirname, "src");
// The hash primitives (docs/design/hashing.md): a leaf that imports only
// `crypto`, so every layer may hash with it.
const HASH_PRIMITIVES = "service/address/digest";
const MZ = /^service\/materialization(\/|$)/;
const MZ_DOMAIN = /^service\/materialization\/domain(\/|$)/;
const MZ_TEXT = /^service\/materialization\/text(\/|$)/;
const MZ_PLAN = /^service\/materialization\/plan(\/|$)/;
const MZ_RUN = /^service\/materialization\/run(\/|$)/;
const MZ_SERVE = /^service\/materialization\/serve(\/|$)/;
const MZ_READS = /^service\/materialization\/reads(\/|$)/;
const MZ_ENTRY = "service/materialization";
const MZ_DECLARATION = "service/materialization/plan/declaration";
// Plan a version's stored tables, make a run's build models, and compile the models over the tables, for the maker
// of saved models (R10's other exception). The maker runs in the load worker,
// where index.ts would load a database driver.
const MZ_FOR_SAVES = new Set([
   "service/materialization/plan/build_models",
   "service/materialization/plan/stored_tables",
   "service/materialization/written_compile",
]);
const SAVES = /^service\/compile\/saves\//;
// The names of the declaration reader service/extracts may import (R10's
// exception): the extract scan and the storage= rewrite read a declaration
// with them.
const EXTRACTS_DECLARATION_NAMES = new Set([
   "readRoute",
   "declares",
   "storageOf",
]);
const EXTRACTS = /^service\/extracts(\/|$)/;
// The extract modules materialization reads: the described column types and
// the staged origin rows a build loads, DuckDB's, Databricks' and Trino's
// type grammars (each build's exact read walks its nested types), the address
// rename a chained build applies, the rerooter a served copy compiles
// under, the query pin a bind's background work steps out of, the join of an
// extract to its stored upstreams the plan lifecycle makes, and where the
// bound builds are, which a build that extends or copies one asks.
const MZ_MAY_IMPORT_EXTRACTS = new Set([
   "service/extracts/extract_types",
   "service/materialization/run/staged_origin_read",
   "service/materialization/domain/duckdb_type",
   "service/materialization/domain/databricks_type",
   "service/materialization/domain/trino_type",
   "service/extracts/extract_rename",
   "service/extracts/extract_rerooter",
   "service/extracts/extract_pin",
   "service/extracts/extract_places",
   "service/extracts/extract_stored_upstreams",
]);
const MZ_FACADE = new Set([
   "service/materialization/index.ts",
   "service/materialization/binding_lifecycle.ts",
   "service/materialization/package_materialization.ts",
   "service/materialization/package_warnings.ts",
   "service/materialization/plan_lifecycle.ts",
   "service/materialization/serve_verdicts.ts",
]);
const MZ_SHARED_LEAVES = new Set([
   "service/materialization/host.ts",
   "service/materialization/stored_column_types.ts",
]);
const mzLayerOf = (p) =>
   /^service\/materialization\/(plan|run|serve)(\/|$)/.exec(p)?.[1];
const TEXT_MAY_IMPORT = (m) =>
   MZ_DOMAIN.test(m) ||
   /^service\/model\/ir(\/|$)/.test(m) ||
   m === "service/core/malloy_text" ||
   m === "service/core/overlay_key" ||
   m === "service/core/compile_root" ||
   m === "service/core/annotations/annotation_reader" ||
   // The annotation bundle's texts, which a variant's view notes read.
   m === "service/core/annotations/annotations" ||
   // The Compiler port's factory: text/generated_files.ts compiles through it.
   m === "service/model/model_runtime" ||
   // The one Malloy lexer core, shared with the caller-text reader.
   m === "service/core/malloy_lexer_core" ||
   // The one sourceID reader, a leaf that imports nothing.
   m === "service/core/source_identity" ||
   // The one reader of a compiled location's place in a text, a leaf that
   // imports nothing.
   m === "service/core/text_span" ||
   // Inspection compiles (rule K-1): pure, they compile and read facts and
   // run nothing; never SQL text.
   m === "service/model/compile_facts";
// What the read walkers lean on besides domain/ and model/ir: the
// authorize grammar's routes, the gate classifier, the query-text and
// Malloy-text readers, and the hash primitives.
const READS_MAY_IMPORT = (m) =>
   MZ_DOMAIN.test(m) ||
   m === HASH_PRIMITIVES ||
   /^service\/model\/ir(\/|$)/.test(m) ||
   m === "service/governance/authorize_routes" ||
   m === "service/governance/gate_classification" ||
   m === "service/core/query_text" ||
   m === "service/core/malloy_lexer_core" ||
   m === "service/core/malloy_text";
// The server domain's layers (R15 to R19).
const SD_CORE = /^service\/core(\/|$)/;
const SD_ENVIRONMENT = /^service\/environment(\/|$)/;
const SD_ENVIRONMENT_DIR = /^service\/environment\//;
const SD_VERSION_SLOT = "service/environment/version_slot.ts";
const SD_ENVIRONMENT_DIR_INDEX = "service/environment";
// What a file outside service/environment/ may import from it.
export const SD_ENVIRONMENT_PUBLIC = new Set([
   SD_ENVIRONMENT_DIR_INDEX,
   "service/environment/environment",
   "service/environment/package_node",
   "service/environment/version_slot",
]);
const SD_ENVIRONMENT_COMPOSERS = new Set([
   "service/environment/environment.ts",
   "service/environment/package_node.ts",
]);
const SD_ADAPTER =
   /^(controller|mcp|routes|runtime|usecases|logs-package|malloy_behaviour)\//;
// The root files that are entry points, not leaves (the composition root).
const SD_ROOT_ENTRY_POINTS = new Set([
   "boot/server",
   "routes/server-old",
   "boot/main_server",
   "boot/admin_server",
   "routes/app_services",
   "boot/check",
   "boot/load_and_exit",
   "boot/instrumentation",
   "boot/package_load_worker",
]);
const isRootLeaf = (m) => !m.includes("/") && !SD_ROOT_ENTRY_POINTS.has(m);
// The domain R1 and R4 hold: service/**, and the files that left it in the
// server's reorganisation for usecases/ and the root (duckdb_fatal.ts and
// http_retry.ts, root leaves every layer reads).
const DOMAIN_ROOT_FILES = new Set(["duckdb_fatal.ts", "http_retry.ts"]);
export const isDomainFile = (f) =>
   /^(service|usecases)\//.test(f) || DOMAIN_ROOT_FILES.has(f);
export const IMPORT_DIRECTION_RULES = [
   // R21: a module's internals are its own (module_public.mjs).
   MODULE_PUBLIC_RULE,
   {
      id: "R1",
      from: (f) => isDomainFile(f) || /^retrieval\//.test(f),
      to: (m) => /^(mcp|controller|routes)(\/|$)/.test(m),
      allowTypeImports: false,
      message:
         "the domain (service/**, usecases/**, duckdb_fatal.ts, http_retry.ts) and retrieval/** must not depend on an adapter (mcp/**, controller/**, routes/**)",
   },
   {
      id: "R2",
      from: (f) => /^mcp\//.test(f),
      to: (m) => /^controller(\/|$)/.test(m),
      allowTypeImports: true,
      message:
         "an MCP tool must not construct a controller: take the use-case instance from the composition root (initializeMcpServer) and import only its type",
   },
   {
      id: "R3",
      from: (f) => /^service\/(governance|model\/ir)\//.test(f),
      to: (m) => m === "service/package/model",
      allowTypeImports: false,
      message:
         "governance/** and model/ir/** must not depend on service/package/model.ts",
   },
   {
      id: "R4",
      from: isDomainFile,
      to: (m) => /^retrieval(\/|$)/.test(m),
      allowTypeImports: false,
      message:
         "the domain (service/**, usecases/**, duckdb_fatal.ts, http_retry.ts) must not depend on the retrieval module (retrieval/**); retrieval depends on the domain",
   },
   // Materialization's layers (service/materialization/README.md). `domain/`
   // and `text/` are pure leaves; `plan/`, `run/` and `serve/` are siblings
   // over them that never import one another; only the facade composes them,
   // and the rest of the server enters through `index.ts` or `domain/`.
   {
      id: "R5",
      from: (f) => MZ_DOMAIN.test(f),
      to: (m) =>
         !MZ_DOMAIN.test(m) &&
         m !== "api" &&
         m !== "service/core/source_identity" &&
         m !== HASH_PRIMITIVES,
      allowTypeImports: false,
      message:
         "materialization/domain/ is the shared vocabulary: it imports only itself, api.ts types, source_identity.ts (the one sourceID reader, a leaf) and address/digest.ts (the hash primitives, a leaf)",
   },
   {
      id: "R6",
      from: (f) => MZ_TEXT.test(f),
      to: (m) => !MZ_TEXT.test(m) && !TEXT_MAY_IMPORT(m),
      allowTypeImports: false,
      message:
         "materialization/text/ imports only domain/, model/ir, malloy_text.ts, overlay_key.ts, compile_root.ts, annotation_reader.ts, annotations.ts, model_runtime.ts (the Compiler port's factory), malloy_lexer_core.ts, source_identity.ts, text_span.ts and compile_facts.ts (K-1 inspection facts)",
   },
   {
      id: "R11",
      from: (f) => MZ_READS.test(f),
      to: (m) => !MZ_READS.test(m) && !READS_MAY_IMPORT(m),
      allowTypeImports: false,
      message:
         "materialization/reads/ walks the compiled IR for what an expression reads: it imports only domain/, model/ir, authorize_routes.ts, gate_classification.ts, query_text.ts, malloy_lexer_core.ts, malloy_text.ts and address/digest.ts",
   },
   {
      id: "R7",
      from: (f) => MZ_PLAN.test(f),
      to: (m) =>
         MZ_RUN.test(m) || MZ_SERVE.test(m) || m === "service/package/model",
      allowTypeImports: false,
      message:
         "materialization/plan/ compiles and never runs: it must not import run/, serve/ or service/package/model.ts",
   },
   {
      id: "R8",
      from: (f) =>
         MZ_RUN.test(f) || MZ_SERVE.test(f) || MZ_SHARED_LEAVES.has(f),
      to: (m, f) =>
         (MZ_PLAN.test(m) || MZ_RUN.test(m) || MZ_SERVE.test(m)) &&
         mzLayerOf(m) !== mzLayerOf(f),
      allowTypeImports: false,
      message:
         "plan/, run/ and serve/ are siblings and never import one another, nor do the modules they share (host.ts, stored_column_types.ts); what two of them need belongs in domain/ or text/",
   },
   {
      id: "R9",
      from: (f) => /^service\/(governance|model\/ir)\//.test(f),
      to: (m) => MZ.test(m) && !MZ_DOMAIN.test(m),
      allowTypeImports: false,
      message:
         "governance/ imports nothing of materialization but materialization/domain/",
   },
   {
      id: "R10",
      from: (f) => !MZ.test(f),
      to: (m, f, names) =>
         MZ.test(m) &&
         !MZ_DOMAIN.test(m) &&
         m !== MZ_ENTRY &&
         !(
            EXTRACTS.test(f) &&
            m === MZ_DECLARATION &&
            names !== undefined &&
            names.every((n) => EXTRACTS_DECLARATION_NAMES.has(n))
         ) &&
         !(SAVES.test(f) && MZ_FOR_SAVES.has(m)),
      allowTypeImports: false,
      message:
         "outside materialization/, import only materialization/index.ts and materialization/domain/ (and, from service/extracts, readRoute, declares and storageOf from the declaration reader plan/declaration.ts; from service/compile/saves, plan/stored_tables.ts, plan/build_models.ts and written_compile.ts)",
   },
   {
      id: "R12",
      from: (f) => MZ.test(f),
      to: (m) => EXTRACTS.test(m) && !MZ_MAY_IMPORT_EXTRACTS.has(m),
      allowTypeImports: false,
      message:
         "materialization imports only the extract modules a build or a served copy reads: extract_types, staged_origin_read, duckdb_type, databricks_type, trino_type, extract_rename, extract_rerooter, extract_pin, extract_places and extract_stored_upstreams",
   },
   {
      id: "H5",
      from: (f) => MZ.test(f) && !MZ_RUN.test(f) && !MZ_FACADE.has(f),
      to: (m) => m === "logger" || m === "materialization_metrics",
      allowTypeImports: true,
      message:
         "telemetry is emitted from run/, the facade and the query pipeline only: return a value and let the shell log or count it",
   },
   {
      id: "H7",
      from: (f) =>
         MZ_RUN.test(f) && f !== "service/materialization/run/run_telemetry.ts",
      to: (m) => m === "materialization_metrics",
      allowTypeImports: true,
      message:
         "run/ counts through run/run_telemetry.ts alone: import the recorder from there",
   },
   {
      id: "H6",
      from: (f) =>
         MZ_PLAN.test(f) ||
         MZ_SERVE.test(f) ||
         MZ_DOMAIN.test(f) ||
         MZ_TEXT.test(f),
      to: (m) => m === "config",
      allowTypeImports: true,
      message:
         "plan/, serve/, domain/ and text/ read no setting: the shell reads each setting once and passes it down",
   },
   {
      id: "R13",
      from: (f) => /^(controller|routes)\//.test(f),
      to: (m) => /^storage(\/|$)/.test(m) && !/^storage\/mappers(\/|$)/.test(m),
      allowTypeImports: false,
      message:
         "a controller or route reads the storage through the domain, and a record's wire shape through storage/mappers/**",
   },
   {
      id: "R14",
      from: (f) => /^storage\//.test(f) && !/^storage\/mappers\//.test(f),
      to: (m) => m === "api",
      allowTypeImports: false,
      message:
         "a record is the storage's own shape: only storage/mappers/** turns one into the API's",
   },
   {
      id: "R15",
      from: (f) => SD_CORE.test(f),
      to: (m) =>
         !SD_CORE.test(m) &&
         !MZ_DOMAIN.test(m) &&
         !/^settings(\/|$)/.test(m) &&
         !/^service\/locks(\/|$)/.test(m) &&
         !/^deprecations(\/|$)/.test(m) &&
         m !== "service/address/digest" &&
         !isRootLeaf(m),
      allowTypeImports: false,
      message:
         "service/core/ imports only itself, materialization/domain/, settings/, service/locks/, deprecations/, the hash primitives and the root leaves; it reads storage/ through an interface",
   },
   {
      id: "R16",
      from: (f) =>
         SD_ADAPTER.test(f) || SD_ROOT_ENTRY_POINTS.has(f.replace(/\.ts$/, "")),
      to: (m) => SD_ENVIRONMENT.test(m),
      allowTypeImports: false,
      message:
         "an adapter reaches the environment through its ports (environment_ports.ts), never service/environment",
   },
   {
      id: "R17",
      from: (f) => MZ.test(f),
      to: (m) => /^service\/versions(\/|$)/.test(m),
      allowTypeImports: false,
      message:
         "materialization/ never imports versions/: the serving-line rules belong in materialization/domain/, the run history in materialization/run/",
   },
   {
      id: "R18",
      from: () => true,
      to: (m, f) => {
         // The directory itself (`.`, `../environment`) is its index, which
         // is inside it.
         if (m !== SD_ENVIRONMENT_DIR_INDEX && !SD_ENVIRONMENT_DIR.test(m))
            return false;
         // From outside, only the composers and the version slot's types.
         if (!SD_ENVIRONMENT_DIR.test(f)) return !SD_ENVIRONMENT_PUBLIC.has(m);
         if (f === SD_VERSION_SLOT) return true;
         if (SD_ENVIRONMENT_COMPOSERS.has(f)) return false;
         if (m === SD_VERSION_SLOT.replace(/\.ts$/, "")) return false;
         if (m === SD_ENVIRONMENT_DIR_INDEX) return true;
         // A coordinator in a subdirectory (binding/) may use its own parts.
         const dir = path.posix.dirname(f);
         return dir === "service/environment" || path.posix.dirname(m) !== dir;
      },
      allowTypeImports: false,
      message:
         "service/environment/ is composed by environment.ts and package_node.ts alone: version_slot.ts imports nothing there, a coordinator imports only version_slot.ts and its own subdirectory, and a file outside imports only environment.ts, package_node.ts, version_slot.ts or the directory",
   },
   {
      id: "R19",
      bare: true,
      from: (f) => !/^service\/locks\//.test(f),
      to: (m) => m === "async-mutex",
      allowTypeImports: false,
      message: "only service/locks/ makes a mutex: take a lock from there",
   },
   {
      id: "R20",
      from: (f) => f === `${HASH_PRIMITIVES}.ts`,
      to: () => true,
      allowTypeImports: false,
      message:
         "service/address/digest.ts, the hash primitives, is a leaf: it imports nothing from src/, so every layer may import it",
   },
];
// Today's violations of R15 to R19, each tagged with the server-domain phase
// that removes it (docs/design/server-domain.md, section 5.2).
const SERVER_DOMAIN_IMPORT_ALLOWLIST = {
   // R16 (SD-R14): the adapters that read the Environment class itself. They
   // move to EnvironmentView (environment_ports.ts) with the seams.
   "boot/main_server.ts -> service/environment/environment": "SD-P7",
   "controller/compile.controller.ts -> service/environment/environment":
      "SD-P7",
   "controller/connection.controller.ts -> service/environment/environment":
      "SD-P7",
   "controller/package.controller.ts -> service/environment/environment":
      "SD-P7",
   "controller/watch-mode.controller.ts -> service/environment/environment":
      "SD-P7",
   "usecases/query.ts -> service/environment/environment": "SD-P7",
   "usecases/run_model_query.ts -> service/environment/environment": "SD-P7",
};
export const IMPORT_DIRECTION_ALLOWLIST = {
   ...MATERIALIZATION_IMPORT_ALLOWLIST,
   ...SERVER_DOMAIN_IMPORT_ALLOWLIST,
};

const toPosix = (p) => p.split(path.sep).join("/");
const importDirectionRule = {
   meta: {
      type: "problem",
      docs: { description: "Enforce the server's layer import direction" },
      schema: [
         {
            type: "object",
            properties: { allow: { type: "object" } },
            additionalProperties: false,
         },
      ],
   },
   create(context) {
      const allow = context.options[0]?.allow ?? {};
      const filename = context.filename ?? context.getFilename();
      const from = toPosix(path.relative(SERVER_SRC, filename));
      if (from.startsWith("..") || path.isAbsolute(from)) return {};
      const rules = IMPORT_DIRECTION_RULES.filter((r) => r.from(from));
      if (rules.length === 0) return {};
      // `names`: the names an import statement imports by name; undefined
      // for any other form (a namespace or default import, a re-export, a
      // dynamic import), which no name-limited exception admits.
      const check = (node, specifier, typeOnly, names) => {
         if (typeof specifier !== "string") return;
         const bare = !specifier.startsWith(".");
         // A package specifier is judged by its package's name, so a subpath
         // (`async-mutex/lib/Mutex`) is the package (`async-mutex`).
         const target = bare
            ? specifier
                 .split("/")
                 .slice(0, specifier.startsWith("@") ? 2 : 1)
                 .join("/")
            : path.posix
                 .normalize(
                    path.posix.join(path.posix.dirname(from), specifier),
                 )
                 .replace(/\.(ts|js|mjs|cjs)$/, "")
                 .replace(/\/index$/, "");
         for (const r of rules) {
            if (bare && !r.bare) continue;
            if (!r.to(target, from, names)) continue;
            if (typeOnly && r.allowTypeImports) continue;
            const key = `${from} -> ${target}`;
            if (r.id !== "R21" && Object.hasOwn(allow, key)) continue;
            context.report({
               node,
               message: `Import direction ${r.id}: ${r.message}. (${key})`,
            });
         }
      };
      const allTypeSpecifiers = (node, kindKey) =>
         node[kindKey] === "type" ||
         (node.specifiers.length > 0 &&
            node.specifiers.every((s) => s[kindKey] === "type"));
      return {
         ImportDeclaration(node) {
            const named = node.specifiers.every(
               (s) => s.type === "ImportSpecifier",
            );
            check(
               node,
               node.source.value,
               allTypeSpecifiers(node, "importKind"),
               named
                  ? node.specifiers.map((s) =>
                       s.imported.type === "Identifier"
                          ? s.imported.name
                          : s.imported.value,
                    )
                  : undefined,
            );
         },
         ExportNamedDeclaration(node) {
            if (node.source)
               check(
                  node,
                  node.source.value,
                  allTypeSpecifiers(node, "exportKind"),
               );
         },
         ExportAllDeclaration(node) {
            check(node, node.source.value, node.exportKind === "type");
         },
         ImportExpression(node) {
            if (node.source.type === "Literal")
               check(node, node.source.value, false);
         },
         TSImportType(node) {
            const arg = node.argument;
            const lit = arg?.type === "TSLiteralType" ? arg.literal : arg;
            if (lit?.type === "Literal") check(node, lit.value, true);
         },
      };
   },
};
// ---------------------------------------------------------------------------
// Materialization's documentation checks (service/materialization/README.md).
//
//   H1  every non-spec module under materialization/ opens, after the
//       license, with a block comment saying what it is responsible for.
//   H2  no history in a comment there: no ticket number, `phase N`, `step N`
//       or `pull request N` label, or date, and no plan or review label
//       standing for a concept (`P10`, `G3`, `known limitation 29`,
//       `question 14`, `g-mixed`, `option A`, `Evidence 8`, `rows 1 and 21`,
//       `rule R12`, `case 2`, `decision 6`): spell the concept. History belongs
//       in the commit message.
//
// Both allow no exceptions: their lists in materialization_allowlists.mjs are
// empty, and src/service/materialization/layer_rules.spec.ts fails on any
// violation.
// ---------------------------------------------------------------------------
const mzFileOf = (context) => {
   const filename = context.filename ?? context.getFilename();
   const rel = toPosix(path.relative(SERVER_SRC, filename));
   return rel.startsWith("service/materialization/") ? rel : undefined;
};
const moduleHeaderRule = {
   meta: {
      type: "suggestion",
      docs: { description: "A materialization module opens with a header" },
      schema: [
         {
            type: "object",
            properties: { allow: { type: "object" } },
            additionalProperties: false,
         },
      ],
   },
   create(context) {
      const file = mzFileOf(context);
      if (!file) return {};
      const allow = context.options[0]?.allow ?? {};
      if (Object.hasOwn(allow, file)) return {};
      return {
         Program(node) {
            const source = context.sourceCode ?? context.getSourceCode();
            const first = node.body[0];
            const before = first
               ? source.getCommentsBefore(first)
               : source.getAllComments();
            if (before.some((c) => c.type === "Block")) return;
            context.report({
               node: first ?? node,
               message: `Module header H1: open ${file} with a block comment saying what the module is responsible for, its surface, invariants and effects.`,
            });
         },
      };
   },
};
/**
 * A ticket number, a `phase N`, `step N` or `pull request N` label, a
 * numbered decision, divergence, fact, table or limitation of a plan or
 * design doc (`Decision 6`, `known limitation 29`, also across a line
 * break), or a date, in a comment.
 */
export const HISTORY_IN_COMMENT =
   /#\d{3,}\b|\bphase \d|\bstep \d+[a-z]?\b|\bpull request \d|\b20\d\d-\d\d-\d\d\b|\blimitation\s+\d|\bdecision\s+\d|\bdivergence\s+\d|\bfact\s+\d|\btable\s+\d+\b|\bquestion \d|\bg-mixed\b|\bPR \d|\b\w+\/\w+#\d/gi;
/**
 * A plan or review label standing for a concept, from the plan's own
 * series: the plan audit's P1–P14, the gate findings G1–G8, the architecture
 * audit's A1–A7, D1–D3, H1–H6 and R3–R10, a finding id (`P2-41`, `F-08`).
 * Labels that collide with ordinary words (R1/R2, the leaks L1–L3, a
 * question Qn) count only in parentheses, as the plan cites them (`(R2)`);
 * a percentile (`P95`), a quarter (`Q1`) or a cache level (`L2`) do not.
 * Also a numbered entry of a plan's or review's list: an option letter
 * (`option A`, `option (b)`), `Evidence N`, `row N` or `rows N and M`,
 * `rule RN` and `case N` (a `decision N` is HISTORY_IN_COMMENT's). Not a
 * module's own numbered list (incremental_policy.ts's `Rule 6`, which its
 * spec's test names cite).
 * Case-sensitive, so a duration (`2d`) or a directory (`r4`) is not one.
 */
export const LABEL_IN_COMMENT =
   /\b(?:P(?:1[0-4]|[1-9])|G[1-8]|A[1-7]|D[1-3]|H[1-6]|R(?:10|[3-9]))(?:-\d+)?\b|\((?:R[12]|L[1-3]|Q\d{1,2})\)|\bF-\d{2}\b|\boption (?:[A-Z]\b|\([a-z]\))|\bEvidence \d+\b|\b[Rr]ows? \d+\b|\b[Rr]ules? R\d+\b|\b[Cc]ases? \d+\b/g;
const noHistoryCommentsRule = {
   meta: {
      type: "suggestion",
      docs: { description: "No history in a materialization comment" },
      schema: [
         {
            type: "object",
            properties: { allow: { type: "object" } },
            additionalProperties: false,
         },
      ],
   },
   create(context) {
      const file = mzFileOf(context);
      if (!file) return {};
      const allowed = context.options[0]?.allow?.[file]?.count ?? 0;
      return {
         "Program:exit"(node) {
            const source = context.sourceCode ?? context.getSourceCode();
            let count = 0;
            for (const c of source.getAllComments()) {
               count += (c.value.match(HISTORY_IN_COMMENT) ?? []).length;
               count += (c.value.match(LABEL_IN_COMMENT) ?? []).length;
            }
            if (count > allowed) {
               context.report({
                  node,
                  message: `History in comments H2: ${file} has ${count} ticket numbers, phase, step or plan labels or dates in comments, ${allowed} allowed. Move them to the commit message.`,
               });
            }
         },
      };
   },
};
// ---------------------------------------------------------------------------
// No drive-less file URL in a spec or test helper, at the start of a string
// or inside one (a source ID, `m@file:///pkg/m.malloy`). On Windows
// `file:///m.malloy` names no path: `fileURLToPath` throws and a cache keyed
// by path misses, so a spec that turns one into a path fails there alone.
// Build it with src/test_helpers/test_file_url.ts. The files that spelled one
// when the rule was added are listed in driveless_file_url_baseline.mjs, and
// src/driveless_file_urls.spec.ts keeps that list shrinking.
// ---------------------------------------------------------------------------
const REPO_DIR = path.resolve(__dirname, "../..");
const DRIVELESS_FILE_URL_MESSAGE =
   "A drive-less file:/// URL names no path on Windows: fileURLToPath throws and a path-keyed cache misses, so the spec fails there alone. Build the URL with testFileURL(...), or a source ID with testSourceID(name, ...), from src/test_helpers/test_file_url.ts.";
const noDrivelessFileUrlRule = {
   meta: {
      type: "problem",
      docs: { description: "No drive-less file:/// URL in a spec" },
      schema: [
         {
            type: "object",
            properties: { allow: { type: "array", items: { type: "string" } } },
            additionalProperties: false,
         },
      ],
   },
   create(context) {
      const filename = context.filename ?? context.getFilename();
      const file = toPosix(path.relative(REPO_DIR, filename));
      if ((context.options[0]?.allow ?? []).includes(file)) return {};
      return {
         Literal(node) {
            if (
               typeof node.value === "string" &&
               isDrivelessFileURL(node.value, false)
            )
               context.report({ node, message: DRIVELESS_FILE_URL_MESSAGE });
         },
         TemplateLiteral(node) {
            const last = node.quasis.length - 1;
            if (
               node.quasis.some((q, i) =>
                  isDrivelessFileURL(q.value.cooked ?? q.value.raw, i < last),
               )
            )
               context.report({ node, message: DRIVELESS_FILE_URL_MESSAGE });
         },
      };
   },
};

// No module-level domain state (docs/design/server-domain.md §1.2, SD-K-D2,
// and §2.2's lint): state lives as a field of its aggregate, and the only
// maps are each parent's registry of its children. The rule reports, at a
// module's top level or as a static class field (private `static #x`
// included), a Map, Set, WeakMap or WeakSet made empty (with no argument or
// an empty array literal; one built from content is a constant table) and any
// Lock or KeyedLock. MODULE_STATE_ALLOWLIST (module_state_allowlist.mjs) names
// today's, each tagged with what removes or keeps it; it only shrinks
// (src/module_state.spec.ts).
const MODULE_STATE_COLLECTIONS = new Set(["Map", "Set", "WeakMap", "WeakSet"]);
const MODULE_STATE_LOCKS = new Set(["Lock", "KeyedLock"]);
const moduleStateRule = {
   meta: {
      type: "problem",
      docs: {
         description:
            "No module-level domain state: a map, set or lock belongs to an aggregate",
      },
      schema: [
         {
            type: "object",
            properties: { allow: { type: "object" } },
            additionalProperties: false,
         },
      ],
   },
   create(context) {
      const allow = context.options[0]?.allow ?? {};
      const filename = context.filename ?? context.getFilename();
      const from = toPosix(path.relative(SERVER_SRC, filename));
      if (from.startsWith("..") || path.isAbsolute(from)) return {};
      const isState = (init) => {
         if (init?.type !== "NewExpression") return false;
         if (init.callee.type !== "Identifier") return false;
         const made = init.callee.name;
         if (MODULE_STATE_LOCKS.has(made)) return true;
         if (!MODULE_STATE_COLLECTIONS.has(made)) return false;
         const [arg, ...rest] = init.arguments;
         return (
            arg === undefined ||
            (rest.length === 0 &&
               arg.type === "ArrayExpression" &&
               arg.elements.length === 0)
         );
      };
      const check = (node, name, init) => {
         if (!isState(init)) return;
         const key = `${from} -> ${name}`;
         if (Object.hasOwn(allow, key)) return;
         context.report({
            node,
            message: `Module state: ${init.callee.name} at a module's top level is state no aggregate owns; make it a field of the object it belongs to (docs/design/server-domain.md §1.2). (${key})`,
         });
      };
      const declarators = (node) => {
         for (const d of node.declarations) {
            if (d.id.type === "Identifier") check(d, d.id.name, d.init);
         }
      };
      return {
         "Program > VariableDeclaration": declarators,
         "Program > ExportNamedDeclaration > VariableDeclaration": declarators,
         "PropertyDefinition[static=true]"(node) {
            const key = node.key;
            let name;
            if (key.type === "Identifier") name = key.name;
            else if (key.type === "PrivateIdentifier") name = `#${key.name}`;
            else return;
            const owner = node.parent?.parent?.id?.name ?? "<class>";
            check(node, `${owner}.${name}`, node.value);
         },
      };
   },
};

const publisherPlugin = {
   rules: {
      "import-direction": importDirectionRule,
      "module-header": moduleHeaderRule,
      "no-history-comments": noHistoryCommentsRule,
      "no-driveless-file-url": noDrivelessFileUrlRule,
      "module-state": moduleStateRule,
   },
};

// A `runSQL` call whose result is used must name its `rowLimit`: with none,
// DuckDB and BigQuery return their first 10 rows, without error. Prefer
// runSQLBounded, which refuses anything but one read (a limit wraps a
// statement in a SELECT on Trino and Presto).
//
// Exempt: a bare statement, or one that only `.catch`es, whose rows nobody
// reads; and SQL written as one literal, of one statement, that starts with
// a DDL keyword (`SET`, `DROP`, `COMMENT`, …): `SET …; SELECT …` is two
// statements, and must be split. Options passed as a parameter named
// `options`, or spread from one, are a caller's own, forwarded; any other
// options variable or spread must sit beside a `rowLimit` written out, and a
// spread after `rowLimit` (which could override it) is refused.
//
// Caught as well: `x["runSQL"](…)`, `x.runSQL` or `x["runSQL"]` with
// `.call/apply/bind`, a destructured `runSQL` (renamed or not: calls through
// the new name cannot be checked, so a legitimate one takes a disable), and
// `rowLimit: undefined` or `void 0`. Not caught statically: a `runSQL`
// assigned to another name (`const run = x.runSQL`) or reached through
// `any`; a computed `[key]: …` that is `rowLimit` at run time; a wrapper that
// forwards a parameter named `options` whose caller set no `rowLimit`; a
// `rowLimit` held in a variable that is undefined at run time; and SQL in a
// variable, which runSQLBounded checks at run time instead.
const RUN_SQL_CALLEE =
   ":matches(CallExpression[callee.property.name='runSQL'], CallExpression[callee.property.value='runSQL'])";
const NO_ROWS_KEYWORD =
   "(SET|RESET|DROP|CREATE|ALTER|ATTACH|DETACH|USE|LOAD|INSTALL|COMMENT|BEGIN|COMMIT|ROLLBACK)";
const RUN_SQL_RESULT_USED =
   RUN_SQL_CALLEE +
   ":not(ExpressionStatement > CallExpression)" +
   ":not(ExpressionStatement > AwaitExpression > CallExpression)" +
   ":not(ExpressionStatement > CallExpression[callee.property.name='catch'] > MemberExpression > CallExpression)" +
   ":not(ExpressionStatement > AwaitExpression > CallExpression[callee.property.name='catch'] > MemberExpression > CallExpression)" +
   `:not([arguments.0.value=/^${NO_ROWS_KEYWORD} [^;]*;?\\s*$/])` +
   `:not([arguments.0.quasis.length=1][arguments.0.quasis.0.value.raw=/^${NO_ROWS_KEYWORD} [^;]*;?\\s*$/])`;
const ROW_LIMIT_KEY =
   ":matches(Property[key.name='rowLimit'][computed=false], Property[key.value='rowLimit'])";
// A file URL spelled by hand keeps `#`, `%` and `?` as written, so it never
// equals the `pathToFileURL` spelling Malloy and the package compile record.
const HAND_BUILT_FILE_URL_MESSAGE =
   'Spell a file URL with pathToFileURL (node:url), never by concatenating "file://" with a path.';
const HAND_BUILT_FILE_URL = [
   {
      selector:
         "BinaryExpression[operator='+'][left.type='Literal'][left.value=/^file:/]",
      message: HAND_BUILT_FILE_URL_MESSAGE,
   },
   {
      selector:
         "TemplateLiteral[expressions.length>0][quasis.0.value.raw=/^file:/]",
      message: HAND_BUILT_FILE_URL_MESSAGE,
   },
];

// ---------------------------------------------------------------------------
// Deprecations go through the register (src/deprecations): a deprecated
// response is marked with markDeprecated / deprecatedResponse /
// setDeprecationHeaders, and a deprecation warning is logged with
// noteDeprecated, whose text and code the register holds. So no hand-set
// `Deprecation` header, and no warning or info line whose literal text
// announces a deprecation. src/deprecations/registry.spec.ts holds the third rule: a
// comment that promises a removal names its entry (`deprecation:<id>`).
// ---------------------------------------------------------------------------
const DEPRECATION_THROUGH_REGISTER_MESSAGE =
   "Signal a deprecation through the register (src/deprecations/deprecation_notes.ts): markDeprecated, deprecatedResponse or setDeprecationHeaders for a response, noteDeprecated for a warning; add the entry to src/deprecations/registry.ts.";
// A warning or info line on the logger (`logger`, `log`, `this.logger`,
// `this.log`) or the console.
const LOG_CALL =
   "CallExpression[callee.property.name=/^(warn|info)$/]:matches([callee.object.name=/^(logger|log|console)$/], [callee.object.property.name=/^(logger|log)$/])";
// Text that announces a deprecation: "x is deprecated", "deprecated: …",
// "Deprecated in 0.26.0, …", "uses deprecated", or "will be removed" beside
// deprecat- wording. Not "not deprecated", a refusal that says a form "was
// deprecated", nor a bare "the staging file will be removed".
const ANNOUNCES_DEPRECATION =
   "/\\b(is|are) deprecated\\b|\\bdeprecated:|\\bdeprecated in \\d|\\buses deprecated\\b|deprecat.*will be removed|will be removed.*deprecat/i";
// A response's header name: setHeader/header on anything, set/append on a
// response (`res`, `response`, `reply`), so a Map's set is not a header.
const HEADER_CALL =
   "CallExpression:matches([callee.property.name=/^(setHeader|header)$/], [callee.object.name=/^(res|response|reply)$/][callee.property.name=/^(set|append)$/])";
// Only literal text is read: a message or header name held in a variable
// (`logger.warn(text)`) is out of this rule's reach, and that is accepted.
const DEPRECATION_THROUGH_REGISTER = [
   {
      selector: `${HEADER_CALL}[arguments.0.value=/^deprecation$/i]`,
      message: DEPRECATION_THROUGH_REGISTER_MESSAGE,
   },
   {
      // res.set({ Deprecation: "true" }): headers set as an object.
      selector: `${HEADER_CALL} > ObjectExpression.arguments:first-child > Property:matches([key.name=/^deprecation$/i], [key.value=/^deprecation$/i])`,
      message: DEPRECATION_THROUGH_REGISTER_MESSAGE,
   },
   {
      selector: `${LOG_CALL}[arguments.0.value=${ANNOUNCES_DEPRECATION}]`,
      message: DEPRECATION_THROUGH_REGISTER_MESSAGE,
   },
   {
      selector: `${LOG_CALL} > TemplateLiteral.arguments:first-child > TemplateElement[value.raw=${ANNOUNCES_DEPRECATION}]`,
      message: DEPRECATION_THROUGH_REGISTER_MESSAGE,
   },
];

const UNBOUNDED_RUN_SQL_MESSAGE =
   "This runSQL reads rows with no rowLimit, so DuckDB and BigQuery return only their first 10. Use runSQLBounded or boundedRows (src/service/core/bounded_sql.ts), or runInternalSQL.";
const UNBOUNDED_RUN_SQL = [
   {
      selector: `${RUN_SQL_RESULT_USED}[arguments.length<2]`,
      message: UNBOUNDED_RUN_SQL_MESSAGE,
   },
   {
      // An options object with no `rowLimit`, unless it spreads `options`.
      selector:
         `${RUN_SQL_RESULT_USED}[arguments.1.type='ObjectExpression']` +
         `:not(:has(${ROW_LIMIT_KEY}))` +
         ":not(:has(SpreadElement[argument.name='options']))",
      message: UNBOUNDED_RUN_SQL_MESSAGE,
   },
   {
      // A spread after `rowLimit` can override it.
      selector: `${RUN_SQL_CALLEE} > ObjectExpression > ${ROW_LIMIT_KEY} ~ SpreadElement`,
      message: `${UNBOUNDED_RUN_SQL_MESSAGE} (put the spread before rowLimit)`,
   },
   {
      // Options in a variable, unless the caller's own `options`.
      selector: `${RUN_SQL_RESULT_USED}[arguments.1.type='Identifier']:not([arguments.1.name='options'])`,
      message: UNBOUNDED_RUN_SQL_MESSAGE,
   },
   {
      selector: `${ROW_LIMIT_KEY}:matches([value.type='Identifier'][value.name='undefined'], [value.type='UnaryExpression'][value.operator='void'])`,
      message: UNBOUNDED_RUN_SQL_MESSAGE,
   },
   {
      selector:
         "MemberExpression:matches([object.property.name='runSQL'], [object.property.value='runSQL'])[property.name=/^(call|apply|bind)$/]",
      message: `${UNBOUNDED_RUN_SQL_MESSAGE} (call it directly, so its options can be checked)`,
   },
   {
      selector: "ObjectPattern > Property[key.name='runSQL']",
      message: `${UNBOUNDED_RUN_SQL_MESSAGE} (call it on its connection, so its options can be checked)`,
   },
];

// Only service/inputs/ asks a connection for a schema, and the drivers, which
// are the ones that answer. src/service/inputs/schema_read_sites.spec.ts holds
// the same line for a method named in a string, and lists each driver's use.
const SCHEMA_READ_MESSAGE =
   "Read a schema through src/service/inputs/schema_reader.ts (readTableSchemas, readSqlSchema, describeTable, describeSelect).";
const SCHEMA_READ = [
   {
      selector:
         "MemberExpression[property.name=/^(fetchSchemaForTables|fetchSchemaForSQLStruct|fetchTableSchema|fetchSelectSchema)$/]",
      message: SCHEMA_READ_MESSAGE,
   },
   {
      selector:
         "ObjectPattern > Property[key.name=/^(fetchSchemaForTables|fetchSchemaForSQLStruct|fetchTableSchema|fetchSelectSchema)$/]",
      message: SCHEMA_READ_MESSAGE,
   },
];
const SCHEMA_READ_FILES = [
   "src/service/inputs/**/*.ts",
   "src/service/connections/connection.ts",
   "src/service/connections/snowflake_connection.ts",
   "src/service/connections/sqlserver_connection.ts",
   "src/service/duckdb/duckdb_lockdown.ts",
];

export default [
   {
      ignores: [
         "**/node_modules/**",
         "**/dist/**",
         "**/build/**",
         "**/.DS_Store",
         "**/__pycache__/**",
         "**/*.py[cod]",
         "**/*.egg-info/**",
         "**/.env",
         "**/*.log",
         "packages/sdk/src/client/**",
      ],
   },
   ...fixupConfigRules(
      compat.extends(
         "eslint:recommended",
         "plugin:react/recommended",
         "plugin:@typescript-eslint/recommended",
         "plugin:@typescript-eslint/eslint-recommended",
         "prettier",
         "plugin:prettier/recommended",
         "plugin:react-hooks/recommended",
         "plugin:storybook/recommended",
      ),
   ),
   {
      plugins: {
         "@typescript-eslint": fixupPluginRules(typescriptEslint),
      },

      languageOptions: {
         globals: {
            ...globals.jest,
            ...globals.browser,
         },

         parser: tsParser,
      },

      settings: {
         react: {
            version: "detect",
         },
      },

      rules: {
         "react/react-in-jsx-scope": "off",
         "@typescript-eslint/no-unused-vars": [
            "error",
            {
               argsIgnorePattern: "^_",
               varsIgnorePattern: "^_",
               caughtErrorsIgnorePattern: "^_",
            },
         ],
      },
   },
   {
      files: [
         "packages/sdk/src/**/*.{ts,tsx}",
         "packages/app/src/**/*.{ts,tsx}",
      ],
      rules: {
         "no-restricted-imports": [
            "error",
            { patterns: EXPLORER_PACKAGE_IMPORTS },
         ],
         "@typescript-eslint/no-restricted-imports": EXPLORER_IMPORT_NAMES,
         "no-restricted-syntax": EXPLORER_PACKAGE_LAZY_IMPORT,
      },
   },
   {
      // The SDK's own Explorer modules by path (EXPLORER_MODULE_IMPORTS), in
      // the SDK alone: the Console's `components` folder is its own.
      files: ["packages/sdk/src/**/*.{ts,tsx}"],
      rules: {
         "@typescript-eslint/no-restricted-imports": [
            "error",
            {
               ...EXPLORER_IMPORT_NAMES[1],
               patterns: EXPLORER_MODULE_IMPORTS,
            },
         ],
      },
   },
   {
      // The Explorer's callers (see EXPLORER_CALLERS).
      files: EXPLORER_CALLERS,
      rules: {
         "@typescript-eslint/no-restricted-imports": "off",
      },
   },
   {
      // The Explorer's own files (see EXPLORER_FILES). Last, so it replaces the
      // blocks above for them.
      files: EXPLORER_FILES,
      rules: {
         "no-restricted-imports": "off",
         "@typescript-eslint/no-restricted-imports": "off",
         "no-restricted-syntax": "off",
      },
   },
   {
      // The stylesheet's importers (see EXPLORER_STYLESHEET_FILES): only
      // `no-restricted-imports` is replaced, so the name and call bans above
      // still apply to them.
      files: EXPLORER_STYLESHEET_FILES,
      rules: {
         "no-restricted-imports": [
            "error",
            {
               paths: EXPLORER_PACKAGE_IMPORTS_BUT_STYLESHEET.paths,
               patterns: EXPLORER_PACKAGE_IMPORTS_BUT_STYLESHEET.patterns,
            },
         ],
      },
   },
   {
      // The layer import direction (see IMPORT_DIRECTION_RULES). Specs and
      // test helpers wire layers together on purpose and are exempt.
      files: ["src/**/*.ts"],
      ignores: [
         "src/**/*.spec.ts",
         "src/test_helpers/**",
         "src/service/package/load/test_fixtures/**",
      ],
      plugins: { publisher: publisherPlugin },
      rules: {
         "publisher/import-direction": [
            "error",
            { allow: IMPORT_DIRECTION_ALLOWLIST },
         ],
      },
   },
   {
      // No module-level domain state (see moduleStateRule). Specs, test
      // helpers and the load worker's test fixtures are exempt.
      files: ["src/**/*.ts"],
      ignores: [
         "src/**/*.spec.ts",
         "src/test_helpers/**",
         "src/service/package/load/test_fixtures/**",
      ],
      plugins: { publisher: publisherPlugin },
      rules: {
         "publisher/module-state": ["error", { allow: MODULE_STATE_ALLOWLIST }],
      },
   },
   {
      // Materialization's documentation checks (H1, H2). Specs are exempt.
      files: ["src/service/materialization/**/*.ts"],
      ignores: ["src/**/*.spec.ts"],
      plugins: { publisher: publisherPlugin },
      rules: {
         "publisher/module-header": [
            "error",
            { allow: MATERIALIZATION_HEADER_ALLOWLIST },
         ],
         "publisher/no-history-comments": [
            "error",
            { allow: MATERIALIZATION_HISTORY_ALLOWLIST },
         ],
      },
   },
   {
      // A `runSQL` whose rows are used names its `rowLimit` (see
      // src/service/core/bounded_sql.ts): with none, DuckDB and BigQuery return
      // their first 10 rows, without error. Selected by
      // UNBOUNDED_RUN_SQL; specs and test helpers are exempt. The same rule
      // refuses a hand-built file URL (HAND_BUILT_FILE_URL), and a
      // deprecation signalled outside the register
      // (DEPRECATION_THROUGH_REGISTER). So is a schema read outside
      // service/inputs/ (SCHEMA_READ).
      files: ["src/**/*.ts"],
      ignores: [
         "src/**/*.spec.ts",
         "src/test_helpers/**",
         "src/service/package/load/test_fixtures/**",
      ],
      rules: {
         "no-restricted-syntax": [
            "error",
            ...UNBOUNDED_RUN_SQL,
            ...HAND_BUILT_FILE_URL,
            ...DEPRECATION_THROUGH_REGISTER,
            ...SCHEMA_READ,
         ],
      },
   },
   {
      // The files that may read a schema (SCHEMA_READ_FILES) keep the block
      // above without SCHEMA_READ.
      files: SCHEMA_READ_FILES,
      ignores: ["src/**/*.spec.ts"],
      rules: {
         "no-restricted-syntax": [
            "error",
            ...UNBOUNDED_RUN_SQL,
            ...HAND_BUILT_FILE_URL,
            ...DEPRECATION_THROUGH_REGISTER,
         ],
      },
   },
   {
      // Every setting is read through the registry (src/settings), never from
      // process.env, so no read can bypass its names, types and precedence.
      // Specs and test helpers set up processes and are exempt.
      files: ["src/**/*.ts"],
      ignores: [
         "src/settings/**",
         "src/**/*.spec.ts",
         "src/test_helpers/**",
         "src/service/package/load/test_fixtures/**",
      ],
      rules: {
         "no-restricted-properties": [
            "error",
            {
               object: "process",
               property: "env",
               message:
                  'Read a setting with settings.get("<key>"), a variable Publisher does not own with externalEnv(), or a ${VAR} with referencedVariable(); see src/settings.',
            },
         ],
      },
   },
   {
      // No drive-less file URL in a spec or test helper (see
      // noDrivelessFileUrlRule): the server's, run from packages/server, and
      // the SDK's, run from the repository root.
      files: [
         "src/**/*.spec.ts",
         "src/test_helpers/**/*.ts",
         "tests/**/*.ts",
         "packages/sdk/src/**/*.spec.{ts,tsx}",
         "packages/sdk/test/**/*.{ts,tsx}",
      ],
      plugins: { publisher: publisherPlugin },
      rules: {
         "publisher/no-driveless-file-url": [
            "error",
            { allow: DRIVELESS_FILE_URL_BASELINE },
         ],
      },
   },
   {
      // Bun's `use…` fixtures register before/after hooks, not React state, so
      // a spec may call them at a file's top level.
      files: ["src/**/*.spec.ts", "tests/**/*.ts"],
      rules: { "react-hooks/rules-of-hooks": "off" },
   },
];
