// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test-only preload (bunfig.toml, here and in packages/cli and
 * packages/create-malloy-package): blank every `retrieval.*` variable of the
 * developer's shell and of a `.env` file, under its name and its older ones.
 * A key there turns on an embedding provider or a chat model, whose default
 * address is a real one, in each spec that reads this process's variables and
 * in each server that a spec starts.
 *
 * Blank and not deleted: blank reads as unset, and a child that Bun starts
 * beside a `.env` file reads that file for a variable it does not have.
 *
 * A spec that wants a provider sets its variables itself, for its server or
 * through `installSettings`, with the address of a stub. No spec calls a real
 * one. What does is a script, outside `bun test`, so this does not reach it:
 * `scripts/get_context_eval.ts` and `scripts/schema_search_eval.ts`.
 *
 * Production never loads this.
 */

import { derivedEnvName, REGISTRY } from "../settings";

/** Every variable that sets a `retrieval.*` setting. */
export function retrievalVariables(): string[] {
   return REGISTRY.filter((s) => s.key.startsWith("retrieval.")).flatMap(
      (s) => [derivedEnvName(s.key), ...(s.aliases?.env ?? [])],
   );
}

for (const name of retrievalVariables()) process.env[name] = "";

// Without an `env`, Bun's own spawn gives a child the variables this process
// started with, not the ones it has now.
type Spawn = (first: unknown, options?: object) => unknown;
const bun = Bun as unknown as Record<"spawn" | "spawnSync", Spawn>;
for (const name of ["spawn", "spawnSync"] as const) {
   const spawn = bun[name];
   bun[name] = (first, options) =>
      Array.isArray(first)
         ? spawn(first, { env: process.env, ...options })
         : spawn({ env: process.env, ...(first as object) });
}
