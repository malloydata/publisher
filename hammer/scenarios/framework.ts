// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The scenario contract + a tiny assertion recorder. A scenario declares the
// Postgres source tables and packages it needs (so the orchestrator can seed +
// register them before booting a server), then drives the server itself via
// `ctx.use()`, which gets a server (reused if already running).

import type { PostgresHandle } from "../lib/postgres";
import type { ModelFile } from "../lib/packages";
import type { Rest } from "../lib/rest";

export interface SourceTable {
   /** Database to seed into (defaults to the shared source db). */
   db?: string;
   sql: string;
}

export interface PackageSpec {
   name: string;
   /** The environment this package is registered under (defaults to the primary). */
   env?: string;
   models: ModelFile[];
}

/**
 * A scenario-declared connection to wire into the generated config (beyond the
 * always-present `orders_pg` source + `lake` destination), so a scenario can
 * exercise a second destination, a second source, or a different source dialect.
 * The harness fills in the details with defaults: a `postgres` connection points
 * at the run's source warehouse; a `ducklake` connection gets its OWN catalog +
 * storage (so it is a genuinely separate destination). Registered under `env`.
 */
export interface ConnectionDecl {
   env?: string;
   name: string;
   kind: "postgres" | "ducklake" | "duckdb";
   /** ducklake only: the catalog's `catalog.metadataSchema`, as a per-tenant catalog sets it. */
   metadataSchema?: string;
   /** ducklake only: no `storage.bucketUrl`, so the recorded data path is used and no build creates the catalog. */
   recordedDataPath?: boolean;
}

/** Controls the server lifecycle a scenario runs against. */
export interface ServerControl {
   /**
    * Get-or-start the NAMED publisher (a distinct server process on its own
    * ports, sharing the run's config so all publishers see the same source
    * warehouse + DuckLake tier). Reuses it if already running, unless `init` or
    * `extraEnv` is given; otherwise (re)boots with `--init` (re-copying packages, which is how a
    * mid-scenario edit takes effect). Most scenarios use only `"default"`; a
    * multi-publisher scenario addresses several (`p1`, `p2`, …).
    */
   usePublisher(
      name: string,
      opts?: { init?: boolean; extraEnv?: Record<string, string> },
   ): Promise<Rest>;
   /** Shorthand for the single `"default"` publisher (used by hooks). */
   use(opts?: {
      init?: boolean;
      extraEnv?: Record<string, string>;
   }): Promise<Rest>;
   /**
    * Force a fresh boot of a publisher (default `"default"`), preserving the
    * materialization store unless `init:true` — restart-survival tests. Pass
    * `name` to target a specific publisher.
    */
   reboot(opts?: {
      name?: string;
      init?: boolean;
      /** Let the boot refuse its store (up, not ready); see `refusalOf`. */
      allowRefusal?: boolean;
   }): Promise<Rest>;
   /** The REST client of an already-running publisher (for cross-publisher steps). */
   restOf(name: string): Rest;
   /** The PUBLISHER_INIT_FAILED line of the publisher's last boot, if it refused its store. */
   refusalOf(name?: string): string | undefined;
   /** Stop a publisher, keeping its server root, so its store can be read or edited. */
   stopPublisher(name?: string): Promise<void>;
   /** Whether the publisher is running. */
   isRunning(name?: string): boolean;
   /** The publisher's `publisher.db`. */
   storePathOf(name?: string): string;
   /**
    * Move the publisher's server root to another directory (a volume attached
    * at a different mount point); its next boot takes different ports.
    */
   moveStore(name?: string): Promise<{ from: string; to: string }>;
}

export interface ScenarioContext extends ServerControl {
   pg: PostgresHandle;
   /** This scenario's PHYSICAL primary environment (see {@link envFor}). */
   env: string;
   /**
    * Map a scenario-authored (logical) environment name to the physical one this
    * scenario runs under. Every scenario gets its own environment so it cannot
    * share publisher-side state with another, while its markdown keeps saying
    * `default` / `prod`.
    */
   envFor(logical: string): string;
   /** This scenario's OWN Postgres source database. */
   sourceDb: string;
   /**
    * The Postgres database backing a DuckLake connection's catalog. Per-scenario,
    * so a hook that needs to interfere with a catalog out-of-band (dropping it to
    * induce a build failure) can name it without hardcoding the layout.
    */
   catalogDbFor(connectionName: string): string;
   /**
    * Overwrite a model file in the generated SOURCE package dir. Takes effect on
    * the next `--init` boot (which re-copies the package). Used by the migration
    * scenario to add `storage=` between phases. `env` selects which environment's
    * copy of the package to edit (defaults to the primary environment).
    */
   editPackageModel(
      pkg: string,
      modelPath: string,
      text: string,
      env?: string,
   ): Promise<void>;
   /**
    * The generated SOURCE package directory on this host, the tree a dry-run
    * publish (`## Preview`) is pointed at. `env` as for {@link editPackageModel}.
    */
   packageDir(pkg: string, env?: string): string;
   /**
    * Run operator/orchestrator DDL against a destination connection out-of-band.
    * For the DuckLake destination this uses a READ-WRITE attach (the publisher's
    * serve attach is read-only), mirroring how a orchestrator provisions the
    * catalog (e.g. `CREATE SCHEMA`).
    */
   /**
    * Out-of-band SQL on a persist target, as an operator would run it — never
    * through the publisher. Returns rows so a scenario can ASSERT what the tier
    * actually wrote (which schema received a table, what it is named), not only
    * provision what it needs.
    */
   operatorSql(conn: string, sql: string): Promise<Record<string, string>[]>;
   /**
    * The tables that still have data files on disk in a DuckLake destination's
    * storage, read straight from the directory the destination writes to. What
    * the catalog says is one question; whether the bytes are actually gone is
    * another, and only this answers it.
    */
   storedTables(conn: string, schema: string): string[];
   /**
    * Act as the orchestrator's manifest store: write a build manifest
    * (`{ entries }`) to a local file and return a `file://` URI the publisher can
    * fetch. The caller PATCHes the package's `manifestLocation` to this URI so
    * the publisher binds the orchestrator-authoritative manifest — the production serve
    * path, distinct from the publisher's own post-build local-store rebind.
    */
   writeManifest(
      name: string,
      entries: Record<string, unknown>,
   ): Promise<string>;
}

export interface Scenario {
   id: string;
   /** Free-form labels for filtering (`--tags`) and grouping the report. */
   tags: string[];
   title: string;
   /**
    * Capability tokens this scenario needs BEYOND the always-present defaults
    * (`connection:orders_pg`/`dialect:postgres`, `connection:lake`/
    * `dialect:duckdb`). If the run can't provide one — e.g. `dialect:snowflake`
    * with no Snowflake connection wired — the scenario is SKIPPED, not failed.
    */
   requires: string[];
   /**
    * An author's callout (from a `## Note` section) surfaced in the report's
    * "needs attention" block — the open question or thing to review. `since` is
    * the date it was raised (`## Note (since=YYYY-MM-DD)`), used to age it.
    */
   note?: { since?: string; text: string };
   sourceTables?: SourceTable[];
   packages: PackageSpec[];
   /** Connections to wire into the config beyond the defaults (see {@link ConnectionDecl}). */
   connections?: ConnectionDecl[];
   /**
    * Why the scenario did not load (a parse error, or the state it collides
    * on), for a scenario tagged `malformed` or `collision`; `--list` prints it.
    */
   loadError?: string;
   run(ctx: ScenarioContext, assert: Assert): Promise<void>;
}

/** The single tag that marks a scenario as carrying an open question / follow-up. */
export const ATTENTION_TAG = "needs-attention";

/**
 * A scenario asserting a rule the Publisher does not meet yet. It is EXPECTED to
 * fail, so it does not fail the run — but a known-red that PASSES does, because
 * that means the rule now holds and the tag is a lie. See hammer/README.md.
 */
export const KNOWN_RED_TAG = "known-red";

export interface Check {
   name: string;
   ok: boolean;
   detail?: string;
}

/** Records named checks; never throws, so one failure doesn't abort the rest. */
export class Assert {
   readonly checks: Check[] = [];
   constructor(readonly scenarioId: string) {}

   private push(name: string, ok: boolean, detail?: string): void {
      this.checks.push({ name, ok, detail });
   }

   ok(name: string, cond: boolean, detail?: string): void {
      this.push(name, cond, cond ? undefined : detail);
   }

   eq<T>(name: string, actual: T, expected: T): void {
      const ok = JSON.stringify(actual) === JSON.stringify(expected);
      this.push(
         name,
         ok,
         ok
            ? undefined
            : `expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`,
      );
   }

   ne<T>(name: string, actual: T, notExpected: T, detail?: string): void {
      const ok = JSON.stringify(actual) !== JSON.stringify(notExpected);
      this.push(
         name,
         ok,
         ok
            ? undefined
            : (detail ??
                 `unexpectedly equal to ${JSON.stringify(notExpected)}`),
      );
   }

   includes(name: string, haystack: string, needle: string): void {
      const ok = haystack.includes(needle);
      this.push(
         name,
         ok,
         ok ? undefined : `"${needle}" not found in: ${truncate(haystack)}`,
      );
   }

   excludes(name: string, haystack: string, needle: string): void {
      const ok = !haystack.includes(needle);
      this.push(
         name,
         ok,
         ok
            ? undefined
            : `"${needle}" unexpectedly present in: ${truncate(haystack)}`,
      );
   }

   fail(name: string, detail: string): void {
      this.push(name, false, detail);
   }

   get passed(): boolean {
      return this.checks.every((c) => c.ok);
   }
}

function truncate(s: string, n = 300): string {
   return s.length > n ? `${s.slice(0, n)}…` : s;
}
