// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import * as crypto from "crypto";
import * as fs from "fs";
import * as path from "path";
import { redactLocation } from "../../redaction";

/**
 * The build manifest a request read with a credential (a signed URL), kept
 * for a version, since the version's recorded location has lost the
 * credential: a load of the version binds from these bytes, where a fetch of
 * the location would fail. It lives in a folder the server owns beside the
 * versions (VersionStore.keptPath), never in the version's own tree, which a
 * package archive writes; the version's removal removes it. Two files: the
 * bytes, and the record the server wrote with them (the location and the
 * digest it bound), the bytes being read only when they match the record.
 */
const BYTES = "manifest";
const RECORD = "record.json";

/** Keep `bytes`, read from `location` with digest `digest`, as the version's manifest, replacing any other. */
export async function keepManifest(
   keptDir: string,
   location: string,
   digest: string,
   bytes: Uint8Array,
): Promise<void> {
   await fs.promises.mkdir(keptDir, { recursive: true });
   // The record last: it is what makes the bytes readable.
   await forgetKeptRecord(keptDir);
   await writeAtomically(path.join(keptDir, BYTES), bytes);
   // Never written with a credential, whatever it is handed.
   await writeAtomically(
      path.join(keptDir, RECORD),
      JSON.stringify({ location: redactLocation(location), digest }),
   );
}

async function writeAtomically(
   file: string,
   data: Uint8Array | string,
): Promise<void> {
   const temporary = `${file}.${crypto.randomUUID()}.tmp`;
   await fs.promises.writeFile(temporary, data);
   await fs.promises.rename(temporary, file);
}

async function recordOf(
   keptDir: string,
): Promise<{ location: string; digest: string } | undefined> {
   try {
      const record = JSON.parse(
         await fs.promises.readFile(path.join(keptDir, RECORD), "utf8"),
      ) as { location?: unknown; digest?: unknown };
      return typeof record.location === "string" &&
         typeof record.digest === "string"
         ? { location: record.location, digest: record.digest }
         : undefined;
   } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
      if (error instanceof SyntaxError) return undefined;
      throw error;
   }
}

/** The bytes kept for `location`, when they hash to the digest the server recorded with them. */
export async function readKeptManifest(
   keptDir: string,
   location: string,
): Promise<{ bytes: Uint8Array; digest: string } | undefined> {
   const record = await recordOf(keptDir);
   if (!record || record.location !== redactLocation(location))
      return undefined;
   const bytes = await fs.promises.readFile(path.join(keptDir, BYTES));
   return crypto.createHash("sha256").update(bytes).digest("hex") ===
      record.digest
      ? { bytes, digest: record.digest }
      : undefined;
}

/** Whether the manifest of `digest` read from `location` is the one kept. */
export async function isKeptManifest(
   keptDir: string,
   location: string,
   digest: string | undefined,
): Promise<boolean> {
   const record = await recordOf(keptDir);
   return (
      digest !== undefined &&
      record?.location === redactLocation(location) &&
      record.digest === digest
   );
}

/**
 * Make what is kept unreadable: the record is what makes the bytes readable,
 * so removing it is enough, and a failure to remove it throws.
 */
export async function forgetKeptRecord(keptDir: string): Promise<void> {
   await fs.promises.rm(path.join(keptDir, RECORD), { force: true });
}

/** Drop what is kept: the record first ({@link forgetKeptRecord}), then the rest, which no reader reads without it. */
export async function dropKeptManifest(keptDir: string): Promise<void> {
   await forgetKeptRecord(keptDir);
   await fs.promises.rm(keptDir, { recursive: true, force: true });
}
