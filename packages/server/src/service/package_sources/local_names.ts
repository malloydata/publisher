// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { randomUUID } from "crypto";
import * as fs from "fs";
import * as path from "path";
import { BadRequestError } from "../../errors";
import { redactLocation } from "../../redaction";

/** How a local volume compares file names. */
export interface LocalNameRules {
   /** `Model.malloy` and `model.malloy` name one file (macOS, Windows). */
   caseInsensitive: boolean;
   /** `é` composed and decomposed name one file (APFS, HFS+). */
   normalizationInsensitive: boolean;
}

async function exists(filePath: string): Promise<boolean> {
   return fs.promises.lstat(filePath).then(
      () => true,
      () => false,
   );
}

/**
 * Learn how the volume holding `dir`, which must exist, compares names: write
 * a probe file and look for it under another spelling.
 */
export async function localNameRules(dir: string): Promise<LocalNameRules> {
   const probe = path.join(dir, `.publisher-name-probe-${randomUUID()}-é`);
   await fs.promises.writeFile(probe, "");
   try {
      const base = path.basename(probe);
      return {
         caseInsensitive: await exists(path.join(dir, base.toUpperCase())),
         normalizationInsensitive: await exists(
            path.join(dir, base.normalize("NFD")),
         ),
      };
   } finally {
      await fs.promises.rm(probe, { force: true });
   }
}

/** The name `relativePath` is stored under on a volume with these rules. */
function storedAs(relativePath: string, rules: LocalNameRules): string {
   let key = path.normalize(relativePath);
   if (rules.normalizationInsensitive) key = key.normalize("NFC");
   if (rules.caseInsensitive) key = key.toLowerCase();
   return key;
}

/**
 * The first two of `entries` that cannot both be written locally under
 * `rules`: two stored as one file, or one stored as a folder of the other
 * (`data` and `data/x.csv`), whose transfers would each open the other's
 * path. Undefined when every one has a path of its own.
 */
export function findLocalNameCollision<E extends { relativePath: string }>(
   entries: readonly E[],
   rules: LocalNameRules,
): [E, E] | undefined {
   const files = new Map<string, E>();
   // Each folder some entry is stored under, with the first such entry.
   const folders = new Map<string, E>();
   for (const entry of entries) {
      const key = storedAs(entry.relativePath, rules);
      const earlier = files.get(key) ?? folders.get(key);
      if (earlier) return [earlier, entry];
      const segments = key.split(path.sep);
      for (let i = 1; i < segments.length; i++) {
         const folder = segments.slice(0, i).join(path.sep);
         const file = files.get(folder);
         if (file) return [file, entry];
         if (!folders.has(folder)) folders.set(folder, entry);
      }
      files.set(key, entry);
   }
   return undefined;
}

/**
 * Refuse a folder fetch, before any download starts, when two of its objects
 * cannot both be written to `targetDir`: two written to one file would both
 * open it, and the staged package would silently hold one of them; one
 * written where the other needs a folder fails its transfer. Names distinct
 * on the volume (on a case-sensitive one, `Model.malloy` and
 * `model.malloy`) pass.
 */
export async function assertDistinctLocalNames(
   targetDir: string,
   entries: readonly { name: string; relativePath: string }[],
   location: string,
): Promise<void> {
   const rules = await localNameRules(targetDir);
   const collision = findLocalNameCollision(entries, rules);
   if (collision) {
      const [first, second] = collision;
      const firstKey = storedAs(first.relativePath, rules);
      const secondKey = storedAs(second.relativePath, rules);
      if (firstKey === secondKey) {
         throw new BadRequestError(
            `Refusing to fetch ${redactLocation(location)}: objects "${first.name}" and "${second.name}" would be written to one local file, "${second.relativePath}"`,
         );
      }
      const [file, nested] =
         firstKey.length < secondKey.length ? [first, second] : [second, first];
      throw new BadRequestError(
         `Refusing to fetch ${redactLocation(location)}: objects "${file.name}" and "${nested.name}" cannot both be written locally, because "${file.relativePath}" would be a file and also the folder holding "${nested.relativePath}"`,
      );
   }
}
