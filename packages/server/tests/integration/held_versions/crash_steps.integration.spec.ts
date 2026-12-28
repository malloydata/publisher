// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A server is killed after each step of a publish, a bind and a start
 * (`preload/hold.ts`), and started again over the same root, with nothing patched. It
 * then answers from the state before that work or from the one after it, never from a
 * part of either, and the same work done again succeeds.
 *
 * tests/integration/crash_matrix.integration.spec.ts has the steps of a delete and of
 * a build.
 */

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { SaveStore } from "../../../src/service/compile/saves/save_store";
import { VersionFiles } from "../../../src/service/compile/saves/version_file";
import {
   pollUntil,
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";
import {
   type Build,
   STORED_ENV,
   storedConnection,
   StoredVersion,
   writeStoredPackage,
} from "../../harness/stored_package";
import type { Step } from "./preload/hold";

const ENV = "crash";
const PKG = "stored";
const TEST_MS = 240_000;

/** One server root, with version 1.0.0 published from the config. */
class Rig {
   private readonly sources = tempDir("crash-steps-src-");
   private readonly root = tempDir("crash-steps-root-");
   private readonly hold = tempDir("crash-steps-hold-");
   private server: SpawnedServer | undefined;
   /** The version of the config, and one that a test publishes. */
   readonly kept = this.versionOf("1.0.0");
   readonly added = this.versionOf("1.1.0");

   private versionOf(version: string): StoredVersion {
      return new StoredVersion(() => this.server!.baseUrl, ENV, PKG, version);
   }

   get saves(): string {
      return path.join(this.root.dir, "publisher_data", ".compiled");
   }

   source(version: string): string {
      return writeStoredPackage(this.sources.dir, PKG, version);
   }

   manifest(build: Build): Promise<string> {
      return this.kept.manifestOf(build, this.sources.dir);
   }

   /** Starts it, to stop after `step` where one is given, once that is armed. */
   async start(step?: Step): Promise<void> {
      this.server = await spawnServer({
         serverRoot: this.root.dir,
         env: {
            ...STORED_ENV,
            PUBLISHER_PACKAGE_LOAD_WORKERS: "1",
            ...(step && { HOLD_DIR: this.hold.dir, HOLD_AT: step }),
         },
         ...(step && {
            preload: path.join(import.meta.dir, "preload", "hold.ts"),
         }),
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: ENV,
                  packages: [{ name: PKG, location: this.source("1.0.0") }],
                  connections: [storedConnection],
               },
            ],
         },
      });
   }

   async serving(step?: Step): Promise<void> {
      await this.start(step);
      await this.server!.waitUntilServing();
   }

   async stop(): Promise<void> {
      await this.server?.stop();
   }

   /** Has the server that `begin` works on killed where it stops. */
   async killedDuring(begin: () => Promise<unknown>): Promise<void> {
      fs.writeFileSync(path.join(this.hold.dir, "armed"), "");
      const work = begin().then(
         (answer) => answer,
         () => "cut off",
      );
      const held = path.join(this.hold.dir, "held");
      const isHeld = await pollUntil(() => fs.existsSync(held), 60_000, 20);
      const answer = isHeld ? undefined : await work;
      const log = this.server!.output().slice(-3000);
      await this.stop();
      fs.rmSync(path.join(this.hold.dir, "armed"));
      if (!isHeld) {
         throw new Error(
            `It never came to the step: ${JSON.stringify(answer)}\n${log}`,
         );
      }
      fs.rmSync(held);
   }

   /** What `/status` says went wrong. */
   async loadErrors(): Promise<unknown> {
      const res = await fetch(`${this.server!.baseUrl}/api/v0/status`);
      return ((await res.json()) as { loadErrors?: unknown }).loadErrors;
   }

   /** What is wrong in the folder of the saves: a file cut short, or one not all there. */
   async brokenSaves(): Promise<string[]> {
      const broken: string[] = [];
      for (const dir of [this.saves, path.join(this.saves, "versions")]) {
         broken.push(
            ...fs.readdirSync(dir).filter((name) => name.endsWith(".tmp")),
         );
         const store = new SaveStore(dir);
         for (const key of (await store.list()).keys()) {
            const read = await store.get(key);
            if (!read.found) broken.push(`${key}: ${read.reason}`);
         }
      }
      const versions = new VersionFiles(this.saves);
      for (const key of (await versions.store.list()).keys()) {
         const read = await versions.get(key);
         if (read.found && read.gone.length > 0)
            broken.push(`${key}: without ${read.gone.join(", ")}`);
      }
      return broken;
   }

   async close(): Promise<void> {
      await this.stop();
      for (const { cleanup } of [this.sources, this.root, this.hold]) cleanup();
   }
}

let rig: Rig;
const opened = (): Rig => (rig = new Rig());
afterEach(async () => {
   await rig.close();
});

/** What every restart has to show. */
async function isWhole(): Promise<void> {
   expect(await rig.loadErrors()).toBeUndefined();
   expect(await rig.brokenSaves()).toEqual([]);
}

describe("a publish that is cut off", () => {
   for (const [step, isThere] of [
      ["folder", false],
      ["save-unfinished", false],
      ["first-save", false],
      ["version-file", false],
      ["marked", false],
      ["row", true],
   ] satisfies [Step, boolean][]) {
      it(
         `after the step "${step}" ${isThere ? "is done" : "leaves nothing of the version"}`,
         async () => {
            const { kept, added } = opened();
            await rig.serving(step);
            // Another text, so that it shares no save with the one there.
            const source = rig.source("1.1.0");
            fs.appendFileSync(
               path.join(source, "orders.malloy"),
               "\n// 1.1.0\n",
            );
            await rig.killedDuring(() => added.publish(source));
            await rig.serving();
            await isWhole();
            expect(await kept.answersFrom()).toBe("live");
            expect((await added.get()).status).toBe(isThere ? 200 : 404);
            if (isThere) expect(await added.answersFrom()).toBe("live");

            expect((await added.publish(source)).status).toBeLessThan(300);
            expect(await added.answersFrom()).toBe("live");
            await isWhole();
         },
         TEST_MS,
      );
   }
});

describe("a bind that is cut off", () => {
   for (const [step, before, after] of [
      ["save-unfinished", undefined, "live"],
      ["first-save", undefined, "live"],
      ["row", undefined, "one"],
      ["binding-row", undefined, "one"],
      // The same tables under other names: no save is made.
      ["row", "one", "two"],
      ["binding-row", "one", "two"],
   ] satisfies [Step, Build | undefined, Build | "live"][]) {
      const to = before ? "two" : "one";
      it(
         `after the step "${step}" from ${before ?? "live"} to ${to} answers from ${after}`,
         async () => {
            const { kept } = opened();
            await rig.serving(step);
            if (before) {
               const bound = await kept.bind(await rig.manifest(before));
               expect(bound).toMatchObject({ status: 200 });
            }
            const manifest = await rig.manifest(to);
            await rig.killedDuring(() => kept.bind(manifest));
            await rig.serving();
            await isWhole();
            expect(await kept.answersFrom()).toBe(after);

            expect(await kept.bind(manifest)).toMatchObject({ status: 200 });
            expect(await kept.answersFrom()).toBe(to);
            await isWhole();
         },
         TEST_MS,
      );
   }
});

describe("a start that is cut off", () => {
   /** Two versions, of which the first is bound; then the server is stopped. */
   const twoVersions = async () => {
      const { kept, added } = opened();
      await rig.serving();
      const source = rig.source("1.1.0");
      fs.appendFileSync(path.join(source, "orders.malloy"), "\n// 1.1.0\n");
      expect((await added.publish(source)).status).toBeLessThan(300);
      const manifest = await rig.manifest("one");
      expect(await kept.bind(manifest)).toMatchObject({ status: 200 });
      return { kept, added, manifest };
   };

   for (const step of [
      "save-unfinished",
      "first-save",
      "version-file",
   ] satisfies Step[]) {
      it(
         `after the step "${step}", while it makes all saves again, is made up for by the next`,
         async () => {
            const { kept, added } = await twoVersions();
            await rig.stop();
            fs.rmSync(rig.saves, { recursive: true });
            await rig.killedDuring(() => rig.start(step));
            await rig.serving();
            await isWhole();
            expect(await kept.answersFrom()).toBe("one");
            expect(await added.answersFrom()).toBe("live");
         },
         TEST_MS,
      );
   }

   it(
      "after its bind of another manifest is kept answers from that one",
      async () => {
         const { kept, added, manifest } = await twoVersions();
         fs.copyFileSync(await rig.manifest("two"), manifest);
         await rig.stop();
         await rig.killedDuring(() => rig.start("binding-row"));
         await rig.serving();
         await isWhole();
         expect(await kept.answersFrom()).toBe("two");
         expect(await added.answersFrom()).toBe("live");
      },
      TEST_MS,
   );

   it(
      "while it deletes what nothing lists keeps what the versions use",
      async () => {
         const { kept, added } = await twoVersions();
         await rig.stop();
         const store = new SaveStore(rig.saves);
         const unlisted = ["a", "b"].map((digit) => digit.repeat(64));
         for (const key of unlisted) await store.put(key, { a: "save" });
         await rig.killedDuring(() => rig.start("first-delete"));
         await rig.serving();
         await isWhole();
         const left = [...(await store.list()).keys()];
         expect(left.filter((key) => unlisted.includes(key))).toEqual([]);
         expect(await kept.answersFrom()).toBe("one");
         expect(await added.answersFrom()).toBe("live");
      },
      TEST_MS,
   );
});
