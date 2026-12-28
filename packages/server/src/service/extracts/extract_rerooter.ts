// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The extract binder registered for each package config, as the one thing
 * the model runtime asks of it: a package file's text as the package's
 * compile reads it (extract_binding.ts, `ExtractBinder.rerootedText`).
 *
 * Its own module, importing nothing, so the model runtime can ask without
 * loading the binder and what it imports (a DuckDB client among them).
 */

/** What the model runtime asks of a package's extract binder. */
export interface ExtractRerooter {
   /** `text` of package file `modelPath`, as the package's compile reads it. */
   rerootedText(modelPath: string, text: string): Promise<string>;
   /**
    * The files the package's load bound, each with its text's digest, for a
    * compile elsewhere to refuse any other text holding an extract note.
    */
   boundFiles?(): Promise<{ modelPath: string; sha256: string }[]>;
   /**
    * Each package file the served scan re-roots, by package-relative path,
    * as the package's compile reads it: for a compile that serves its own
    * copies of the package's files to start from.
    */
   rerootedTexts?(): Promise<ReadonlyMap<string, string>>;
   /**
    * This binder as a compile that serves its own copies of the package's
    * files asks it (a served copy).
    */
   unboundGuard?(): ExtractRerooter;
   /** Whether the served models declare an extract into connection `name`. */
   bindsConnection?(name: string): Promise<boolean>;
}

/** The binder of each package config that has one. */
const rerooters = new WeakMap<object, ExtractRerooter>();

/** Register `rerooter` as `config`'s extract binder. */
export function registerExtractRerooter(
   config: object,
   rerooter: ExtractRerooter,
): void {
   rerooters.set(config, rerooter);
}

/** `config`'s extract binder, when its package has one. */
export function extractRerooterOf(
   config: object | undefined,
): ExtractRerooter | undefined {
   return config ? rerooters.get(config) : undefined;
}
