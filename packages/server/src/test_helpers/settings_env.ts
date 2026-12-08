// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import fs from "fs";
import os from "os";
import path from "path";
import { PUBLISHER_CONFIG_NAME } from "../constants";
import { Settings } from "../settings";

/**
 * One startup's worth of settings sources: variables, flags and the config
 * file. `file` is written to a fresh server root's `publisher.config.json`, as
 * JSON or, given a string, as raw text (so a case can be unreadable). `cwd`
 * points the settings at a server root a spec already made instead.
 */
export interface SettingsInput {
   env?: Record<string, string | undefined>;
   argv?: string[];
   file?: Record<string, unknown> | string;
   cwd?: string;
}

export interface SettingsContext {
   /** The directory the settings resolve `root` against: the one holding `file`. */
   serverRoot: string;
}

/**
 * Make the settings `input` describes the current ones, as `server.ts` does at
 * startup, and return what puts the previous ones back. The variables are only
 * these (and this process's NODE_ENV, which tests rely on), never the
 * developer's shell. For a `beforeEach` / `afterEach` pair.
 */
export function installSettings(input: SettingsInput = {}): {
   serverRoot: string;
   restore: () => void;
} {
   const ownRoot = input.cwd === undefined;
   const serverRoot =
      input.cwd ?? fs.mkdtempSync(path.join(os.tmpdir(), "settings-"));
   if (input.file !== undefined) {
      fs.writeFileSync(
         path.join(serverRoot, PUBLISHER_CONFIG_NAME),
         typeof input.file === "string"
            ? input.file
            : JSON.stringify(input.file),
      );
   }
   const previous = Settings.install(
      Settings.load({
         argv: input.argv ?? [],
         env: {
            NODE_ENV: process.env.NODE_ENV,
            // The logs store is off unless a spec names the variable: with
            // it on, every EnvironmentStore a spec builds also sets up the
            // built-in `logs` environment (logs_off_by_default.ts). A spec
            // about the settings themselves passes it as undefined, to see
            // the registry's own default.
            ...(input.env && "PUBLISHER_LOGS_ENABLED" in input.env
               ? {}
               : { PUBLISHER_LOGS_ENABLED: "false" }),
            // Strict-origin mode's origin is a DuckDB connection with
            // setupSQL (conformance/strict_origin.ts); off by default.
            ...(process.env.PUBLISHER_TEST_STRICT_ORIGIN === "1"
               ? { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" }
               : {}),
            ...input.env,
         },
         cwd: serverRoot,
      }),
   );
   return {
      serverRoot,
      restore: () => {
         Settings.install(previous);
         if (ownRoot) fs.rmSync(serverRoot, { recursive: true, force: true });
      },
   };
}

/**
 * Run `fn` with the settings `input` describes, then put the previous ones
 * back, after `fn`'s promise settles when it returns one.
 */
export function withSettings<T>(
   input: SettingsInput,
   fn: (context: SettingsContext) => T,
): T {
   const { serverRoot, restore } = installSettings(input);
   let result: T;
   try {
      result = fn({ serverRoot });
   } catch (error) {
      restore();
      throw error;
   }
   if (result instanceof Promise) {
      return result.finally(restore) as T;
   }
   restore();
   return result;
}

/**
 * Make the current settings this process's own (its variables and config
 * file, as they are read when nothing is installed) with `variables` over its
 * variables, an `undefined` one unset, and return what puts the previous ones
 * back. For a suite that runs the real app in-process, which keeps the server
 * root it started with, and changes a variable between its cases.
 */
export function installVariables(
   variables: Record<string, string | undefined>,
): () => void {
   const env: Record<string, string | undefined> = { ...process.env };
   for (const [name, value] of Object.entries(variables)) {
      if (value === undefined) delete env[name];
      else env[name] = value;
   }
   const previous = Settings.install(Settings.load({ env }));
   return () => {
      Settings.install(previous);
   };
}

/**
 * {@link withSettings}, but with the registry's own default for every
 * setting, the logs store's included: for a spec about the settings
 * themselves.
 */
export function withRegistrySettings<T>(
   input: SettingsInput,
   fn: (context: SettingsContext) => T,
): T {
   return withSettings(
      { ...input, env: { PUBLISHER_LOGS_ENABLED: undefined, ...input.env } },
      fn,
   );
}
