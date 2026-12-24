// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Imported first and importing only node:fs, so the Node version check pulls
// no application code in. ESM still evaluates every dependency's top level
// before the call below; it precedes everything this process chooses to do.
import { assertSupportedNodeVersion } from "./node_version_check";
import { printHelpIfAsked } from "./cli_args";
import { externalEnv, Settings, SettingsError, settings } from "../settings";
import { settingCombinationErrors } from "../settings/combinations";
import {
   CHECK_COULD_NOT_RUN,
   checkErrorLine,
   checkRequested,
   githubErrorCommand,
} from "./check_signals";
import { initFailedLine, redactSecrets } from "../redaction";

// Exits non-zero on an unsupported Node before argument parsing, storage init
// or any listener; otherwise the failure surfaces only as an unexplained 500
// on the first query. See node_version_check.ts.
assertSupportedNodeVersion();

const argv = process.argv.slice(2);
printHelpIfAsked(argv);

// Every setting, read once from the flags, the variables and the config file,
// before any module that reads one is loaded: admin_server.ts reads its own when
// it loads, and the config getters buildApp calls read the installed ones.
const loaded = Settings.load({ argv });
Settings.install(loaded);

// A value that does not parse fails startup, every one of them at once, and
// before anything binds. A config file that cannot be read fails it alone,
// since none of its settings can be trusted to have their defaults. Checked
// before the logger loads, because the logger reads two settings when it
// loads, and one of them may be the bad value.
const failures = loaded.fileError
   ? [loaded.fileError]
   : [...loaded.errors(), ...settingCombinationErrors(loaded)];
if (failures.length > 0) {
   for (const warning of loaded.warnings) {
      process.stderr.write(`warn: ${warning.message}\n`);
   }
   const message = new SettingsError(failures).message;
   process.stderr.write(
      `${redactSecrets(message, "operator")}\n${initFailedLine(message)}`,
   );
   // Check mode could not check: its own line and code, so CI tells a broken
   // setup from broken models.
   if (checkRequested(argv, () => loaded.get("check"))) {
      process.stderr.write(checkErrorLine(message));
      // The ::error annotation check mode prints for every other failure.
      if (externalEnv("GITHUB_ACTIONS") === "true") {
         process.stdout.write(githubErrorCommand(message));
      }
      process.exit(CHECK_COULD_NOT_RUN);
   }
   process.exit(1);
}

// The span processors were built before the flags were read (a
// `--preload instrumentation.mjs` runs first); they read this from here on.
const { setSqlStatementsOnSpans } = await import("../otel_span_redaction");
setSqlStatementsOnSpans(settings.get("tracing.sqlStatementsEnabled"));

const { logger } = await import("../logger");
// A dependency's unhandled rejection is logged, not fatal; see the function.
const { installProcessSafetyHandlers } = await import("../process_safety");
installProcessSafetyHandlers();
for (const warning of loaded.warnings) {
   logger.warn(warning.message);
}

// One line naming each setting given and where it came from; secrets show as (set).
const { settingsLine } = await import("../settings/reference");
logger.info(settingsLine(loaded));

if (loaded.get("check")) {
   // Check mode: load and compile every package the config names into a
   // temporary root, print what is wrong, and exit; nothing binds,
   // so which APIs the config serves does not matter. See check.ts.
   const { runCheck } = await import("./check");
   process.exit(await runCheck(loaded));
}

// Simulated materialization authors watched packages: a frozen server, or one
// watching nothing, has nothing it could author, so it does not start. Whether
// each watched environment exists is checked once the environments load,
// before the readiness line (main_server.ts).
const { simulationStartupRefusal } = await import("../service/core/simulation");
const simulationRefusal = simulationStartupRefusal({
   simulate: loaded.get("materialize.simulate"),
   frozenConfig: loaded.get("frozenConfig"),
   watchEnvironments: loaded.get("watchEnvironments"),
});
if (simulationRefusal !== undefined) {
   logger.error(simulationRefusal);
   process.stderr.write(initFailedLine(simulationRefusal));
   process.exit(1);
}

// Checked before either server's module loads, so a contradiction fails startup
// before anything binds or opens storage. Imported here, after the version check,
// because config.ts brings the logger and the rest of the application with it.
const { getServerApiSettings } = await import("../config");
const { assertServerApis, roleWarnings } = await import("./server_apis");
const apis = getServerApiSettings();
assertServerApis(apis);
for (const warning of roleWarnings(apis.role)) logger.warn(warning);

if (apis.role !== "admin") {
   // The composition root: builds every service once, then binds REST, MCP
   // and (when configured) admin.
   const { startMainServer } = await import("./main_server");
   await startMainServer(loaded);
} else {
   await import("./admin_server");
}

// Counted once the server's telemetry is up, which loading it starts.
const { recordDeprecatedUsage } = await import(
   "../deprecations/deprecated_usage_metrics"
);
for (const name of loaded.deprecatedNames) {
   recordDeprecatedUsage(`config:${name}`);
}
