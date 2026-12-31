// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { PackageLoadTimeoutError, PackageManifestError } from "../../../errors";
import { sha256Hex } from "../../address/digest";
import {
   deleteUnlisted,
   makeKeptVersions,
   NotMadeError,
   type KeptVersion,
} from "./kept_versions";
import { PackageLoadWorkerExitedError } from "../../package/load/package_load_pool";
import { SaveStore } from "./save_store";
import { VersionFiles, type VersionFile } from "./version_file";
import type { VersionMaker, VersionToMake } from "./version_maker";
import { ContractLacksInputError } from "./version_reads";

const root = fs.mkdtempSync(path.join(os.tmpdir(), "kept-versions-"));
afterAll(() => fs.rmSync(root, { recursive: true, force: true }));

type Made = Awaited<ReturnType<VersionMaker["make"]>>;
const NOTHING = { version: () => true, saves: new Set<string>() };

let folders = 0;
const folder = () => path.join(root, `${folders++}`);

/** A version file that lists one save for each of `texts`. */
const fileOf = (contentHash: string, texts: string[]): VersionFile => ({
   contentHash,
   compilerOutput: "c",
   files: texts.map((text) => ({
      path: `${text}.malloy`,
      key: sha256Hex(text),
      state: "saved",
      exports: { sources: [], queries: [] },
      authorSql: [],
   })),
   readAt: [],
   dialects: [],
});

async function save(directory: string, name: string, texts: string[]) {
   for (const text of texts) {
      await new SaveStore(directory).put(sha256Hex(text), { text });
   }
   const key = sha256Hex(`version ${name}`);
   await new VersionFiles(directory).put(key, fileOf(name, texts));
   return key;
}

const kept = (
   packageName: string,
   versionId: string,
   changes: Partial<KeptVersion> = {},
): KeptVersion => ({
   environmentName: "env",
   packageName,
   versionId,
   toMake: async () => ({ contentHash: versionId }) as VersionToMake,
   ...changes,
});

/** A maker that answers with `answer`, and what it was asked for. */
function makerOf(answer: (versionId: string) => Made | Promise<Made>) {
   const asked: string[] = [];
   const make = async ({ contentHash }: VersionToMake) => {
      asked.push(contentHash);
      return answer(contentHash);
   };
   return { asked, maker: { make } };
}

const UNTYPED = {
   connectionName: "wh",
   table: "orders",
   untyped: true as const,
};
const made = (versionId: string) =>
   ({
      key: `made ${versionId}`,
      inputsHash: `in ${versionId}`,
      file: fileOf(versionId, []),
      saves: {
         askedTables: [UNTYPED, { connectionName: "wh", table: "typed" }],
      },
   }) as unknown as Made;
const failed = (why: Error): Made => ({ key: undefined, why });
const full = () =>
   failed(
      Object.assign(new Error("ENOSPC: /srv/data"), {
         code: "ENOSPC",
         syscall: "write",
      }),
   );

describe("the versions a start finds", () => {
   it("makes those without a file and those with a save gone, and no other", async () => {
      const directory = folder();
      const whole = await save(directory, "whole", ["a", "b"]);
      const lost = await save(directory, "lost", ["a", "c"]);
      await new SaveStore(directory).delete(sha256Hex("c"));
      const versions = [
         kept("p", "whole", {
            key: whole,
            toMake: () => Promise.reject(new Error("it is there")),
         }),
         kept("p", "lost", { key: lost }),
         kept("p", "new", { key: sha256Hex("no file") }),
         kept("p", "no contract"),
      ];
      const { asked, maker } = makerOf(made);
      const { outcomes, diskFull } = await makeKeptVersions(versions, {
         directory,
         maker,
         workers: 1,
         listed: NOTHING,
      });
      expect(asked).toEqual(["lost", "new", "no contract"]);
      expect(versions.map((version) => outcomes.get(version)!.key)).toEqual([
         whole,
         "made lost",
         "made new",
         "made no contract",
      ]);
      expect(diskFull).toBe(false);
   });

   it("reads no file that was written just now, unless its row has another's key", async () => {
      const directory = folder();
      const mine = await save(directory, "mine", ["a"]);
      const other = await save(directory, "other", ["b"]);
      const file = fileOf("mine", ["a"]);
      const written = { key: mine, file };
      const same = kept("p", "same", { key: mine, written });
      const lost = kept("p", "lost", { key: other, written });
      const { asked, maker } = makerOf(made);
      const { outcomes } = await makeKeptVersions([same, lost], {
         directory,
         maker,
         workers: 1,
         listed: NOTHING,
      });
      expect(asked).toEqual([]);
      expect((outcomes.get(same) as { file: VersionFile }).file).toBe(file);
      expect(outcomes.get(lost)).toEqual({
         key: other,
         file: fileOf("other", ["b"]),
      });
      // What it lists may have gone since.
      await new SaveStore(directory).delete(sha256Hex("a"));
      await makeKeptVersions([kept("p", "gone", { key: mine, written })], {
         directory,
         maker,
         workers: 1,
         listed: NOTHING,
      });
      expect(asked).toEqual(["gone"]);
   });

   it("gives a job what the version's file records, and makes the version without it where that gives another key", async () => {
      const refusedSql = [
         { connection: "wh", dialect: "postgres", sql: "SELECT 1" },
      ];
      for (const [gives, recorded, given] of [
         ["the key of the file", refusedSql, [refusedSql]],
         ["another key", refusedSql, [refusedSql, undefined]],
         // Nothing to leave out: the same job would give the same key.
         ["another key", undefined, [undefined]],
      ] as const) {
         const directory = folder();
         const key = await save(directory, "lost", ["a"]);
         await new VersionFiles(directory).put(key, {
            ...fileOf("lost", ["a"]),
            ...(recorded && { refusedSql: [...recorded] }),
         });
         await new SaveStore(directory).delete(sha256Hex("a"));
         const was: unknown[] = [];
         const version = kept("p", "lost", {
            key,
            toMake: async (file) => {
               was.push(file?.version.refusedSql);
               return { contentHash: "lost" } as VersionToMake;
            },
         });
         const { maker } = makerOf((versionId) => ({
            ...(made(versionId) as object as Extract<Made, { key: string }>),
            ...(gives === "the key of the file" && { key }),
         }));
         await makeKeptVersions([version], {
            directory,
            maker,
            workers: 1,
            listed: NOTHING,
         });
         expect({ gives, was }).toEqual({ gives, was: [...given] });
      }
   });

   it("does not lay a publisher.json that is refused to what the version's file records", async () => {
      const directory = folder();
      const key = await save(directory, "lost", ["a"]);
      await new VersionFiles(directory).put(key, {
         ...fileOf("lost", ["a"]),
         refusedSql: [
            { connection: "wh", dialect: "postgres", sql: "SELECT 1" },
         ],
      });
      await new SaveStore(directory).delete(sha256Hex("a"));
      let makes = 0;
      const version = kept("p", "lost", {
         key,
         toMake: async () => {
            makes++;
            throw new PackageManifestError("It is no JSON.");
         },
      });
      const { outcomes } = await makeKeptVersions([version], {
         directory,
         maker: makerOf(made).maker,
         workers: 1,
         listed: NOTHING,
      });
      expect(outcomes.get(version)).toEqual({
         key: undefined,
         reason: "It is no JSON.",
         isRefused: true,
      });
      expect(makes).toBe(1);
   });

   it("makes as many packages at once as there are workers, a package's versions in turn", async () => {
      for (const workers of [1, 3]) {
         const running = new Set<string>();
         let most = 0;
         const { maker, asked } = makerOf(async (versionId) => {
            const name = versionId[0]!;
            expect(running.has(name)).toBe(false);
            running.add(name);
            most = Math.max(most, running.size);
            await Bun.sleep(2);
            running.delete(name);
            return made(versionId);
         });
         const versions = ["a", "b", "c", "d"].flatMap((name) =>
            [1, 2, 3].map((n) => kept(name, `${name}${n}`)),
         );
         await makeKeptVersions(versions, {
            directory: folder(),
            maker,
            workers,
            listed: NOTHING,
         });
         expect(most).toBe(workers);
         expect(asked).toHaveLength(12);
      }
   });

   it("says why one failed without a path of the server, and makes the others", async () => {
      const late = new PackageLoadTimeoutError(
         "late",
         "compiling",
         "packageLoad.jobTimeoutMs",
         5,
      );
      const { maker } = makerOf((versionId) =>
         versionId === "late"
            ? failed(late)
            : versionId === "broken"
              ? failed(new Error("EACCES: /srv/data"))
              : made(versionId),
      );
      const versions = [
         kept("p", "late"),
         kept("p", "broken"),
         kept("p", "unread", {
            toMake: () => Promise.reject(new Error("/srv/data")),
         }),
         kept("p", "good"),
      ];
      const { outcomes } = await makeKeptVersions(versions, {
         directory: folder(),
         maker,
         workers: 1,
         listed: NOTHING,
      });
      expect(outcomes.get(versions[0]!)).toEqual({
         key: undefined,
         reason: expect.stringContaining("packageLoad.jobTimeoutMs"),
      });
      expect(outcomes.get(versions[3]!)).toEqual({
         key: "made good",
         file: fileOf("good", []),
         made: { inputsHash: "in good", untyped: [UNTYPED] },
      });
      expect(JSON.stringify([...outcomes.values()])).not.toContain("/srv");
   });

   it("makes room on a full disk, and goes on", async () => {
      const directory = folder();
      const stays = await save(directory, "stays", ["a"]);
      await save(directory, "old", ["b"]);
      const { maker, asked } = makerOf(async (versionId) =>
         (await new SaveStore(directory).has(sha256Hex("b")))
            ? full()
            : made(versionId),
      );
      const versions = [
         kept("p", "stays", { key: stays }),
         kept("p", "one"),
         kept("p", "two"),
      ];
      const { outcomes, diskFull } = await makeKeptVersions(versions, {
         directory,
         maker,
         workers: 1,
         listed: { ...NOTHING, version: (key) => key === stays },
      });
      expect(asked).toEqual(["one", "one", "two"]);
      expect(diskFull).toBe(false);
      expect([...outcomes.values()].every(({ key }) => key)).toBe(true);
      expect(await new SaveStore(directory).has(sha256Hex("a"))).toBe(true);
   });

   it("keeps what it has just made when it makes room", async () => {
      const directory = folder();
      const { maker } = makerOf(async (versionId) =>
         versionId === "new"
            ? ({
                 ...(await made("new")),
                 key: await save(directory, "new", ["a"]),
              } as Made)
            : full(),
      );
      const [first, second] = [kept("p", "new"), kept("p", "too much")];
      const { outcomes } = await makeKeptVersions([first, second], {
         directory,
         maker,
         workers: 1,
         listed: { version: () => false, saves: new Set() },
      });
      const { key } = outcomes.get(first)!;
      expect(await new VersionFiles(directory).get(key!)).toMatchObject({
         found: true,
         gone: [],
      });
   });

   it("stops where the disk stays full, and says so for the versions left", async () => {
      const directory = folder();
      const there = await save(directory, "there", ["a"]);
      const { maker, asked } = makerOf((versionId) =>
         versionId === "one" ? made(versionId) : full(),
      );
      const versions = [
         kept("p", "one"),
         kept("p", "two"),
         kept("p", "three"),
         kept("q", "there", { key: there }),
      ];
      const { outcomes, diskFull } = await makeKeptVersions(versions, {
         directory,
         maker,
         workers: 1,
         listed: NOTHING,
      });
      expect(asked).toEqual(["one", "two", "two"]);
      expect(diskFull).toBe(true);
      const left = { key: undefined, reason: expect.stringContaining("full") };
      expect(versions.map((version) => outcomes.get(version))).toEqual([
         {
            key: "made one",
            file: fileOf("one", []),
            made: { inputsHash: "in one", untyped: [UNTYPED] },
         },
         left,
         left,
         { key: there, file: fileOf("there", ["a"]) },
      ]);
   });
});

describe("the files nothing lists", () => {
   it("go, with what a killed write left; what a version or a caller lists stays", async () => {
      const directory = folder();
      const stays = await save(directory, "stays", ["a", "b"]);
      const waits = await save(directory, "waits", ["c"]);
      const goes = await save(directory, "goes", ["b", "d"]);
      await new SaveStore(directory).put(sha256Hex("form"), {});
      const damaged = sha256Hex("damaged");
      fs.writeFileSync(path.join(directory, "versions", damaged), "?");
      await deleteUnlisted(directory, {
         version: (key, { contentHash }) =>
            key === stays || contentHash === "waits",
         saves: new Set([sha256Hex("form")]),
      });
      const { store } = new VersionFiles(directory);
      expect([...(await store.list()).keys()].sort()).toEqual(
         [stays, waits].sort(),
      );
      expect(await store.has(goes)).toBe(false);
      expect(
         [...(await new SaveStore(directory).list()).keys()].sort(),
      ).toEqual(["a", "b", "c", "form"].map(sha256Hex).sort());
   });

   it("tells what a contract lacks from what failed", async () => {
      const missing = [{ kind: "connection" as const, connection: "gone" }];
      const lacks = kept("p", "lacks", {
         toMake: async () =>
            ({
               contentHash: "lacks",
               read: () => Promise.reject(new ContractLacksInputError(missing)),
            }) as unknown as VersionToMake,
      });
      const broken = kept("p", "broken");
      const away = kept("p", "away", {
         toMake: () =>
            Promise.reject(
               new NotMadeError("It is away.", {
                  cause: new Error("/srv/data"),
                  triesAgain: true,
               }),
            ),
      });
      const maker = {
         // As the worker does: the class of what a read threw is lost.
         make: async ({ read }: VersionToMake) => {
            try {
               await read?.([]);
            } catch (error) {
               return failed(new Error((error as Error).message));
            }
            return failed(new Error("EIO: /srv/data"));
         },
      };
      const { outcomes } = await makeKeptVersions([lacks, broken, away], {
         directory: folder(),
         maker,
         workers: 1,
         listed: NOTHING,
      });
      expect(outcomes.get(lacks)).toEqual({ key: undefined, lacks: missing });
      expect(outcomes.get(broken)).toEqual({
         key: undefined,
         reason: expect.stringContaining("could not be compiled or saved"),
      });
      expect(outcomes.get(away)).toEqual({
         key: undefined,
         reason: "It is away.",
         triesAgain: true,
      });
   });

   it("tries once more when the worker exits", async () => {
      for (const exits of [1, 2]) {
         let calls = 0;
         const { maker, asked } = makerOf((versionId) =>
            ++calls <= exits
               ? failed(new PackageLoadWorkerExitedError("exited"))
               : made(versionId),
         );
         const version = kept("p", "v");
         const { outcomes } = await makeKeptVersions([version], {
            directory: folder(),
            maker,
            workers: 1,
            listed: NOTHING,
         });
         expect(asked).toHaveLength(2);
         expect(outcomes.get(version)).toEqual(
            exits === 1
               ? {
                    key: "made v",
                    file: fileOf("v", []),
                    made: { inputsHash: "in v", untyped: [UNTYPED] },
                 }
               : { key: undefined, reason: expect.stringContaining("exited") },
         );
      }
   });

   it("deletes nothing on a full disk when what is listed is not known", async () => {
      const directory = folder();
      await save(directory, "other", ["a"]);
      const { maker } = makerOf(full);
      const { diskFull } = await makeKeptVersions([kept("p", "v")], {
         directory,
         maker,
         workers: 1,
         listed: undefined,
      });
      expect(diskFull).toBe(true);
      expect((await new SaveStore(directory).list()).size).toBe(1);
   });
});
