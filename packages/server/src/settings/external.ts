// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Variables Publisher reads but does not own. They keep their names and stay
 * outside the registry, as the configuration design says. They are read live,
 * not from the settings loaded at startup, because the libraries that own them
 * (Node, the Google and Postgres clients, OpenTelemetry) read `process.env`
 * themselves, and Publisher has to see what they see.
 */
export type ExternalVariable =
   | "NODE_ENV"
   | "NODE_EXTRA_CA_CERTS"
   | "OTEL_EXPORTER_OTLP_ENDPOINT"
   | "GOOGLE_APPLICATION_CREDENTIALS"
   | "PGSSLMODE"
   | "PGSSLROOTCERT"
   | "PGSSLCERT"
   | "PGSSLKEY"
   | "PGSERVICE"
   | "PGHOSTADDR"
   | "PGCHANNELBINDING"
   | "PGREQUIREAUTH"
   | "PGGSSENCMODE"
   | "PGSSLCRL"
   | "PGSSLCRLDIR"
   | "PGSSLMINPROTOCOLVERSION"
   // Set by GitHub Actions; check mode then also prints workflow commands.
   | "GITHUB_ACTIONS"
   // Set by CI systems; a test run then refuses --check-tests-update and
   // fails on an unreviewed golden (boot/check_tests.ts).
   | "CI"
   // The informal standard for turning terminal colors off (no-color.org).
   | "NO_COLOR"
   // Size the native pool DuckDB's blocking calls run on (libuv reads the
   // first; Bun both); read for statement_usage's `native_pool`.
   | "UV_THREADPOOL_SIZE"
   | "GOMAXPROCS";

/**
 * This process's environment for a child Publisher process, less every
 * variable whose name starts with `prefix`, so a setting the parent was
 * launched with (a test selection, a report path) does not reach a child
 * that is told what to do by its arguments instead.
 */
export function childEnvironmentWithout(prefix: string): NodeJS.ProcessEnv {
   return Object.fromEntries(
      Object.entries(process.env).filter(([name]) => !name.startsWith(prefix)),
   );
}

export function externalEnv(name: ExternalVariable): string | undefined {
   return process.env[name];
}

/**
 * A variable the config file names as `${VAR}`, which is content (a
 * credential, a bucket) rather than a setting, so any name may be asked for.
 */
export function referencedVariable(name: string): string | undefined {
   return process.env[name];
}

/** The environment a child process Publisher starts inherits, less the variables `omit` names, with `overrides` set over it. */
export function inheritedEnv(
   overrides: Record<string, string>,
   omit: (name: string) => boolean = () => false,
): Record<string, string | undefined> {
   const inherited = Object.fromEntries(
      Object.entries(process.env).filter(([name]) => !omit(name)),
   );
   return { ...inherited, ...overrides };
}
