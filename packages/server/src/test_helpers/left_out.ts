// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** What makes a run go without a file of the version that a {@link HeldServer} holds. */

import { expect } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import type { HeldServer } from "./held_server";

const KEY = ["env-1", "pkg", "1.0.0"] as const;

/** Has the store keep the version's contract as `publisher` left it, without `handle`. */
export async function contractWithout(
   { server }: HeldServer,
   handle: string,
   publisher = "0.31.3",
   says: object = { holdsExtractInputs: true, needsTypes: true },
): Promise<void> {
   const contract = await server.contract();
   const [row] = await server.environment.atStart().versions();
   const inputs = contract.inputs.filter((input) => input.handle !== handle);
   expect(inputs).toHaveLength(contract.inputs.length - 1);
   await server.store.deleteVersionContract(...KEY);
   await server.store.putCapturedVersionContract(...KEY, {
      contentHash: row!.contentHash,
      contract: JSON.stringify({
         ...contract,
         needsTypes: undefined,
         holdsExtractInputs: undefined,
         ...says,
         capturedBy: { ...contract.capturedBy, publisher },
         inputs,
      }),
   });
}

/**
 * Edits files of the version in place, which no publish does, and starts again with
 * nothing saved of them: what a server finds whose compiler no longer takes a text.
 */
export async function editVersion(
   stand: HeldServer,
   edits: Record<string, (text: string) => string>,
): Promise<void> {
   const at = stand.server.environment.atStart();
   const [row] = await at.versions();
   const folder = await at.folderOf(row!);
   for (const [name, edit] of Object.entries(edits)) {
      const file = path.join(folder, name);
      const text = fs.readFileSync(file, "utf8");
      const edited = edit(text);
      expect(edited).not.toBe(text);
      fs.chmodSync(file, 0o644);
      fs.writeFileSync(file, edited);
   }
   fs.rmSync(stand.directory, { recursive: true });
   fs.mkdirSync(stand.directory);
   await stand.restart();
}
