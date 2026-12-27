// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   PackageVersionError,
   type PackageVersionErrorReason,
} from "../../errors";
import { failFlushOf, recordFlushes } from "../../test_helpers/flushes";
import { withPackageLoadDeadline } from "../sessions/package_load_deadline";
import { hashPackageTree } from "./package_content_hash";
import { PENDING_PLACEMENTS_DIR, uuidV7, VersionStore } from "./version_store";

let root: string;
let envPath: string;
let store: VersionStore;

beforeEach(() => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "version-store-")),
   );
   envPath = path.join(root, "env");
   fs.mkdirSync(envPath);
   store = new VersionStore(envPath);
});

afterEach(() => {
   fs.rmSync(root, { recursive: true, force: true });
});

/** A downloader that writes a package tree with this publisher.json. */
function writes(
   manifest: Record<string, unknown> | string | null,
   files: Record<string, string> = { "model.malloy": "source: s is x" },
) {
   return async (target: string) => {
      fs.mkdirSync(target, { recursive: true });
      if (manifest !== null) {
         fs.writeFileSync(
            path.join(target, "publisher.json"),
            typeof manifest === "string" ? manifest : JSON.stringify(manifest),
         );
      }
      for (const [name, body] of Object.entries(files)) {
         fs.writeFileSync(path.join(target, name), body);
      }
   };
}

const stagingEntries = () =>
   fs.existsSync(path.join(envPath, ".staging"))
      ? fs.readdirSync(path.join(envPath, ".staging"))
      : [];

async function expectReason(
   promise: Promise<unknown>,
   reason: PackageVersionErrorReason,
) {
   const error = await promise.then(
      () => undefined,
      (err: unknown) => err,
   );
   expect(error).toBeInstanceOf(PackageVersionError);
   expect((error as PackageVersionError).reason).toBe(reason);
}

describe("VersionStore.stage", () => {
   it("reads the version and description from publisher.json and hashes the tree", async () => {
      const staged = await store.stage(
         "sales",
         writes({ version: "1.2.0+build.7", description: "Q3 cut" }),
      );
      expect(staged).toMatchObject({
         packageName: "sales",
         versionId: "1.2.0+build.7",
         dirName: "1.2.0_build.7",
         description: "Q3 cut",
      });
      expect(staged.contentHash).toBe(
         await hashPackageTree(staged.stagingPath),
      );
      expect(
         staged.stagingPath.startsWith(path.join(envPath, ".staging")),
      ).toBe(true);
   });

   it("refuses a tree without a version, or with one that is not semver, and cleans up", async () => {
      await expectReason(
         store.stage("sales", writes(null)),
         "PACKAGE_VERSION_MISSING",
      );
      await expectReason(
         store.stage("sales", writes({ description: "no version" })),
         "PACKAGE_VERSION_MISSING",
      );
      await expectReason(
         store.stage("sales", writes({ version: "v1" })),
         "PACKAGE_VERSION_INVALID",
      );
      await expectReason(
         store.stage("sales", writes({ version: 1 })),
         "PACKAGE_VERSION_INVALID",
      );
      await expectReason(
         store.stage("sales", writes("{ not json")),
         "PACKAGE_VERSION_INVALID",
      );
      expect(stagingEntries()).toEqual([]);
   });

   it("removes the staging folder when the download fails", async () => {
      await expect(
         store.stage("sales", async (target) => {
            fs.mkdirSync(target);
            fs.writeFileSync(path.join(target, "half"), "x");
            throw new Error("network");
         }),
      ).rejects.toThrow("network");
      expect(stagingEntries()).toEqual([]);
   });
});

describe("VersionStore flushes what it places", () => {
   const WINDOWS = process.platform === "win32";
   const target = () => path.join(envPath, "sales", "1.0.0");
   let restore: { mockRestore(): void }[] = [];
   afterEach(() => {
      for (const spy of restore) spy.mockRestore();
      restore = [];
   });

   /** The flushes, and the rename of a tree into place, in order. */
   function recordEvents(): string[] {
      const events: string[] = [];
      const rename = fs.promises.rename;
      restore.push(
         recordFlushes((p) => events.push(`flush ${p}`)),
         spyOn(fs.promises, "rename").mockImplementation(async (from, to) => {
            await rename(from, to);
            if (String(to) === target()) events.push("placed");
         }),
      );
      return events;
   }

   it("each file and folder before the rename, and the folders that name it before the commit", async () => {
      const staged = await store.stage("sales", async (dir) => {
         await writes({ version: "1.0.0" })(dir);
         fs.mkdirSync(path.join(dir, "data"));
         fs.writeFileSync(path.join(dir, "data", "x.csv"), "a\n1\n");
         fs.mkdirSync(path.join(dir, ".git"));
         fs.writeFileSync(path.join(dir, ".git", "HEAD"), "ref");
      });
      const events = recordEvents();

      await store.place(staged, { pending: true });
      const from = (...names: string[]) =>
         `flush ${path.join(staged.stagingPath, ...names)}`;
      // The marker last, whole on disk before the folder it is for.
      const marker = path.join(envPath, PENDING_PLACEMENTS_DIR, "sales");
      const treeFlushes = WINDOWS ? 3 : 5;
      expect(path.dirname(events[treeFlushes] ?? "")).toBe(`flush ${marker}`);
      expect(events.slice(treeFlushes + 1)).toEqual([
         ...(WINDOWS ? [] : [`flush ${marker}`]),
         "placed",
      ]);
      expect(events.slice(0, treeFlushes).sort()).toEqual(
         [
            from("publisher.json"),
            from("model.malloy"),
            from("data", "x.csv"),
            ...(WINDOWS ? [] : [from(), from("data")]),
         ].sort(),
      );

      events.length = 0;
      await store.markCommitting("sales", "1.0.0");
      if (WINDOWS) return;
      // After the marker, so a folder that survives a power loss always has
      // its marker beside it.
      expect(events.slice(events.indexOf(`flush ${marker}`) + 1)).toEqual([
         `flush ${path.join(envPath, "sales")}`,
         `flush ${envPath}`,
         `flush ${root}`,
      ]);
   });

   it("the copy a link became", async () => {
      const staged = await store.stage("sales", async (dir) => {
         await writes({ version: "1.0.0" })(dir);
         fs.symlinkSync("model.malloy", path.join(dir, "linked.malloy"));
      });
      const events = recordEvents();
      await store.place(staged);
      expect(events).toContain(
         `flush ${path.join(staged.stagingPath, "linked.malloy")}`,
      );
   });

   it("nothing of a version already in place", async () => {
      await store.place(
         await store.stage("sales", writes({ version: "1.0.0" })),
      );
      const again = await store.stage("sales", writes({ version: "1.0.0" }));
      const events = recordEvents();
      expect(await store.place(again)).toBe(false);
      expect(events).toEqual([]);
   });

   it("a flush that fails places nothing and leaves nothing", async () => {
      const staged = await store.stage("sales", writes({ version: "1.0.0" }));
      restore.push(
         failFlushOf((p) => path.basename(p) === "model.malloy", "EIO"),
      );
      await expect(
         store.place(staged, { pending: true }),
      ).rejects.toMatchObject({ code: "EIO" });
      expect(fs.existsSync(target())).toBe(false);
      expect(stagingEntries()).toEqual([]);
   });

   it.skipIf(WINDOWS)(
      "a folder flush that fails fails the step before the commit",
      async () => {
         await store.place(
            await store.stage("sales", writes({ version: "1.0.0" })),
            { pending: true },
         );
         restore.push(
            failFlushOf((p) => p === path.join(envPath, "sales"), "EIO"),
         );
         await expect(
            store.markCommitting("sales", "1.0.0"),
         ).rejects.toMatchObject({ code: "EIO" });
      },
   );

   it.skipIf(WINDOWS).each(["", ".staging", PENDING_PLACEMENTS_DIR])(
      "a disk error the system reports once, on the first flush of <env>/%s, fails that step",
      async (folder) => {
         await store.place(
            await store.stage("sales", writes({ version: "1.0.0" })),
            { pending: true },
         );
         let reported = false;
         restore.push(
            failFlushOf((p) => {
               if (reported || p !== path.join(envPath, folder)) return false;
               reported = true;
               return true;
            }, "EIO"),
         );
         await expect(
            store.markCommitting("sales", "1.0.0"),
         ).rejects.toMatchObject({ code: "EIO" });
      },
   );

   // Root opens any folder.
   it.skipIf(WINDOWS || process.getuid?.() === 0)(
      "a folder that cannot be opened to flush fails the step before the commit",
      async () => {
         await store.place(
            await store.stage("sales", writes({ version: "1.0.0" })),
            { pending: true },
         );
         const folder = path.join(envPath, "sales");
         fs.chmodSync(folder, 0o300);
         try {
            await expect(
               store.markCommitting("sales", "1.0.0"),
            ).rejects.toMatchObject({ code: "EACCES" });
         } finally {
            fs.chmodSync(folder, 0o700);
         }
      },
   );

   it("publishes on a file system that flushes files but not folders", async () => {
      restore.push(failFlushOf((p) => fs.statSync(p).isDirectory(), "EINVAL"));
      await store.place(
         await store.stage("sales", writes({ version: "1.0.0" })),
         { pending: true },
      );
      await store.markCommitting("sales", "1.0.0");
      expect(await store.isPlaced("sales", "1.0.0")).toBe(true);
   });

   it("stops when the publish is cancelled", async () => {
      const client = new AbortController();
      const placing = withPackageLoadDeadline(
         "sales",
         async () => {
            const staged = await store.stage(
               "sales",
               writes({ version: "1.0.0" }),
            );
            client.abort(new Error("the client left"));
            await store.place(staged, { pending: true });
         },
         { disconnect: client.signal },
      );
      await expect(placing).rejects.toThrow("the client left");
      expect(fs.existsSync(target())).toBe(false);
      expect(stagingEntries()).toEqual([]);
   });
});

describe("VersionStore.place", () => {
   it("moves the staged tree to <pkg>/<dir>/", async () => {
      const staged = await store.stage("sales", writes({ version: "1.0.0" }));
      expect(await store.place(staged)).toBe(true);
      const target = path.join(envPath, "sales", "1.0.0");
      expect(store.versionPath("sales", "1.0.0")).toBe(target);
      expect(fs.readFileSync(path.join(target, "model.malloy"), "utf8")).toBe(
         "source: s is x",
      );
      expect(fs.existsSync(staged.stagingPath)).toBe(false);
      expect(await store.isPlaced("sales", "1.0.0")).toBe(true);
   });

   it("never replaces a folder that is already there", async () => {
      await store.place(
         await store.stage("sales", writes({ version: "1.0.0" })),
      );
      const second = await store.stage(
         "sales",
         writes({ version: "1.0.0" }, { "model.malloy": "changed" }),
      );
      expect(await store.place(second)).toBe(false);
      expect(
         fs.readFileSync(
            path.join(envPath, "sales", "1.0.0", "model.malloy"),
            "utf8",
         ),
      ).toBe("source: s is x");
      expect(stagingEntries()).toEqual([]);
   });

   it("removes one version folder, or a package's whole folder", async () => {
      await store.place(
         await store.stage("sales", writes({ version: "1.0.0" })),
      );
      await store.place(
         await store.stage("sales", writes({ version: "2.0.0" })),
      );
      await store.remove("sales", "1.0.0");
      expect(fs.readdirSync(path.join(envPath, "sales"))).toEqual(["2.0.0"]);
      await store.removePackage("sales");
      expect(fs.existsSync(path.join(envPath, "sales"))).toBe(false);
   });

   it("keeps a pending placement's marker when its folder's removal and read both fail", async () => {
      await store.place(
         await store.stage("sales", writes({ version: "1.0.0" })),
         { pending: true },
      );
      const marker = path.join(
         envPath,
         PENDING_PLACEMENTS_DIR,
         "sales",
         "1.0.0",
      );
      expect(fs.existsSync(marker)).toBe(true);
      const folder = path.join(envPath, "sales", "1.0.0");
      const denied = () =>
         Object.assign(new Error("EACCES: permission denied"), {
            code: "EACCES",
         });
      const realRm = fs.promises.rm;
      const realLstat = fs.promises.lstat;
      const rm = spyOn(fs.promises, "rm").mockImplementation(((
         target: fs.PathLike,
         options?: fs.RmOptions,
      ) =>
         String(target) === folder
            ? Promise.reject(denied())
            : realRm(target, options)) as typeof fs.promises.rm);
      const lstat = spyOn(fs.promises, "lstat").mockImplementation(((
         target: fs.PathLike,
      ) =>
         String(target) === folder
            ? Promise.reject(denied())
            : realLstat(target)) as typeof fs.promises.lstat);
      try {
         await store.remove("sales", "1.0.0");
      } finally {
         rm.mockRestore();
         lstat.mockRestore();
      }
      // Its folder may still be there: the marker still accounts for it.
      expect(fs.existsSync(marker)).toBe(true);
   });

   it("refuses a folder name that is not a version's", () => {
      for (const bad of ["..", "../x", "latest", ".staging", "1.0.0/../.."]) {
         expect(() => store.versionPath("sales", bad)).toThrow();
      }
      expect(() => store.versionPath("../sales", "1.0.0")).toThrow();
   });
});

describe("VersionStore.removePackage", () => {
   it("removes an older release's link, and not what it links to", async () => {
      const target = path.join(root, "linked");
      fs.mkdirSync(target);
      fs.writeFileSync(path.join(target, "model.malloy"), "source: s is x");
      fs.symlinkSync(
         target,
         path.join(envPath, "sales"),
         process.platform === "win32" ? "junction" : "dir",
      );
      await store.removePackage("sales");
      expect(fs.readdirSync(target)).toEqual(["model.malloy"]);
      expect(fs.readdirSync(envPath)).not.toContain("sales");
   });

   it("never leaves an empty package folder, when stopped partway", async () => {
      await store.place(
         await store.stage(
            "sales",
            writes({ name: "sales", version: "1.0.0" }),
         ),
      );
      // A recursive remove stopped after the children and before the folder.
      const rm = spyOn(fs.promises, "rm").mockImplementation((async (
         target: string,
      ) => {
         for (const entry of fs.readdirSync(target)) {
            fs.rmSync(path.join(target, entry), { recursive: true });
         }
      }) as typeof fs.promises.rm);
      try {
         await store.removePackage("sales");
      } finally {
         rm.mockRestore();
      }
      expect(fs.existsSync(path.join(envPath, "sales"))).toBe(false);
   });
});

describe("VersionStore.restore", () => {
   it("fetches a missing folder again when it hashes to the published hash", async () => {
      const staged = await store.stage("sales", writes({ version: "1.0.0" }));
      const published = { ...staged };
      await store.place(staged);
      fs.rmSync(path.join(envPath, "sales", "1.0.0"), { recursive: true });

      expect(
         await store.restore("sales", published, writes({ version: "1.0.0" })),
      ).toBe("placed");
      expect(await store.isPlaced("sales", "1.0.0")).toBe(true);
   });

   it("leaves it missing when the location now holds different content", async () => {
      const staged = await store.stage("sales", writes({ version: "1.0.0" }));
      const published = { ...staged };
      await store.place(staged);
      fs.rmSync(path.join(envPath, "sales", "1.0.0"), { recursive: true });

      expect(
         await store.restore(
            "sales",
            published,
            writes({ version: "1.0.0" }, { "model.malloy": "edited since" }),
         ),
      ).toBe("mismatch");
      expect(
         await store.restore("sales", published, writes({ version: "1.0.1" })),
      ).toBe("mismatch");
      expect(
         await store.restore("sales", published, async () => {
            throw new Error("gone");
         }),
      ).toBe("failed");
      expect(await store.isPlaced("sales", "1.0.0")).toBe(false);
      expect(stagingEntries()).toEqual([]);
   });

   it("does nothing when the folder is there", async () => {
      const staged = await store.stage("sales", writes({ version: "1.0.0" }));
      await store.place(staged);
      let fetched = false;
      expect(
         await store.restore("sales", staged, async () => {
            fetched = true;
         }),
      ).toBe("placed");
      expect(fetched).toBe(false);
   });
});

describe("VersionStore legacy trees", () => {
   it("holds an unversioned tree aside and puts it back intact", async () => {
      await writes(
         { name: "sales" },
         { "old.malloy": "old" },
      )(path.join(envPath, "sales"));
      const held = await store.holdLegacy("sales");
      expect(held).not.toBeNull();
      expect(fs.existsSync(path.join(envPath, "sales"))).toBe(false);

      // A failed first publish left a version folder behind.
      await store.place(
         await store.stage("sales", writes({ version: "1.0.0" })),
      );
      await store.restoreLegacy(held!);
      expect(fs.readdirSync(path.join(envPath, "sales")).sort()).toEqual([
         "old.malloy",
         "publisher.json",
      ]);
      expect(fs.readdirSync(path.join(envPath, ".legacy"))).toEqual([]);
   });

   it("drops a held tree once the publish commits", async () => {
      await writes({ name: "sales" })(path.join(envPath, "sales"));
      const held = await store.holdLegacy("sales");
      await store.dropLegacy(held!);
      expect(fs.readdirSync(path.join(envPath, ".legacy"))).toEqual([]);
   });

   it("holds nothing for a package with no tree", async () => {
      expect(await store.holdLegacy("sales")).toBeNull();
   });

   it("holds nothing for an empty package folder, and removes the folder", async () => {
      fs.mkdirSync(path.join(envPath, "sales"));
      expect(await store.holdLegacy("sales")).toBeNull();
      expect(fs.existsSync(path.join(envPath, "sales"))).toBe(false);
   });

   it("fails, leaving the path alone, when the package's path cannot be read as a folder", async () => {
      fs.writeFileSync(path.join(envPath, "sales"), "not a folder");
      await expect(store.holdLegacy("sales")).rejects.toThrow();
      expect(fs.readFileSync(path.join(envPath, "sales"), "utf8")).toBe(
         "not a folder",
      );
   });

   it("names a held tree by when it was held", async () => {
      await writes({ name: "a" })(path.join(envPath, "a"));
      const held = await store.holdLegacy("a");
      // `<pkg>-<uuid>`, as before, with a v7 UUID.
      expect(path.basename(held!.heldPath)).toMatch(
         /^a-[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/,
      );
      // Which sorts in the order the trees were held.
      const ids = [1, 2, 1_000, 1_700_000_000_000, 2 ** 47].map((ms) =>
         uuidV7(ms),
      );
      expect([...ids].sort()).toEqual(ids);
   });

   it("holds a tree a failed put-back left held again, rather than the empty folder beside it", async () => {
      await writes(
         { name: "sales" },
         { "old.malloy": "old" },
      )(path.join(envPath, "sales"));
      const held = await store.holdLegacy("sales");
      // What a failed first publish whose put-back also failed leaves.
      fs.mkdirSync(path.join(envPath, "sales"));

      const again = await store.holdLegacy("sales");
      expect(again).toEqual(held);
      expect(fs.readdirSync(path.join(envPath, ".legacy"))).toHaveLength(1);
      expect(fs.existsSync(path.join(envPath, "sales"))).toBe(false);
      await store.restoreLegacy(again!);
      expect(fs.readdirSync(path.join(envPath, "sales")).sort()).toEqual([
         "old.malloy",
         "publisher.json",
      ]);
   });

   it("holds a tree installed since an earlier hold, dropping the older one", async () => {
      await writes(
         { name: "sales" },
         { "old.malloy": "old" },
      )(path.join(envPath, "sales"));
      const older = await store.holdLegacy("sales");
      await writes(
         { name: "sales" },
         { "new.malloy": "new" },
      )(path.join(envPath, "sales"));
      const newer = await store.holdLegacy("sales");
      expect(newer!.heldPath).not.toBe(older!.heldPath);
      expect(fs.existsSync(older!.heldPath)).toBe(false);
      expect(fs.readdirSync(newer!.heldPath).sort()).toEqual([
         "new.malloy",
         "publisher.json",
      ]);
   });

   it("removes the version folders a failed publish left beside a held tree, and holds the held tree again", async () => {
      await writes(
         { name: "sales" },
         { "old.malloy": "old" },
      )(path.join(envPath, "sales"));
      const held = await store.holdLegacy("sales");
      // A failed first publish whose folder removal and put-back both failed:
      // its placed version folder is left where the unversioned tree was.
      await store.place(
         await store.stage("sales", writes({ version: "1.0.0" })),
      );

      const again = await store.holdLegacy("sales");
      expect(again).toEqual(held);
      expect(fs.existsSync(path.join(envPath, "sales"))).toBe(false);
      expect(fs.readdirSync(path.join(envPath, ".legacy"))).toHaveLength(1);
   });

   it("refuses to hold files of no package beside a held tree, moving nothing", async () => {
      await writes({ name: "sales" })(path.join(envPath, "sales"));
      const held = await store.holdLegacy("sales");
      fs.mkdirSync(path.join(envPath, "sales"));
      fs.writeFileSync(path.join(envPath, "sales", "stray.txt"), "?");
      await expect(store.holdLegacy("sales")).rejects.toThrow(/still held/);
      expect(fs.existsSync(held!.heldPath)).toBe(true);
      expect(fs.readdirSync(path.join(envPath, "sales"))).toEqual([
         "stray.txt",
      ]);
   });

   it("leaves no empty package folder when a put-back fails", async () => {
      // The failed publish's leftover is an empty folder; the held tree is
      // gone, so the put-back fails.
      fs.mkdirSync(path.join(envPath, "sales"));
      await expect(
         store.restoreLegacy({
            packageName: "sales",
            heldPath: path.join(envPath, ".legacy", `sales-${"0".repeat(36)}`),
         }),
      ).rejects.toThrow();
      expect(fs.existsSync(path.join(envPath, "sales"))).toBe(false);
   });
});

describe("VersionStore.cleanup", () => {
   it("removes version folders no row owns, only in versioned packages", async () => {
      for (const v of ["1.0.0", "2.0.0", "3.0.0-rc.1"]) {
         await store.place(await store.stage("sales", writes({ version: v })));
      }
      // An unversioned package whose subfolders look like versions: never touched.
      await writes({ name: "plain" })(path.join(envPath, "plain"));
      fs.mkdirSync(path.join(envPath, "plain", "1.0.0"));
      // A non-version folder inside a versioned package is not ours to remove.
      fs.mkdirSync(path.join(envPath, "sales", "notes"));

      await store.cleanup(
         new Map([["sales", new Set(["1.0.0", "3.0.0-rc.1"])]]),
      );

      expect(fs.readdirSync(path.join(envPath, "sales")).sort()).toEqual([
         "1.0.0",
         "3.0.0-rc.1",
         "notes",
      ]);
      expect(fs.existsSync(path.join(envPath, "plain", "1.0.0"))).toBe(true);
   });

   it("drops a held tree whose package has versions, and puts back one whose package has none", async () => {
      await writes({ name: "a" }, { "a.malloy": "a" })(path.join(envPath, "a"));
      await writes({ name: "b" }, { "b.malloy": "b" })(path.join(envPath, "b"));
      await store.holdLegacy("a");
      await store.holdLegacy("b");
      // The crash: a's publish committed, b's did not (it left an orphan).
      await store.place(await store.stage("a", writes({ version: "1.0.0" })));
      await store.place(await store.stage("b", writes({ version: "1.0.0" })));

      await store.cleanup(new Map([["a", new Set(["1.0.0"])]]));

      expect(fs.readdirSync(path.join(envPath, ".legacy"))).toEqual([]);
      expect(fs.readdirSync(path.join(envPath, "a"))).toEqual(["1.0.0"]);
      expect(fs.readdirSync(path.join(envPath, "b")).sort()).toEqual([
         "b.malloy",
         "publisher.json",
      ]);
   });

   /** A tree held as `.legacy/<name>`, as a release may have left it. */
   async function heldOnDisk(
      name: string,
      files: Record<string, string>,
      mtime: Date,
   ): Promise<void> {
      const heldPath = path.join(envPath, ".legacy", name);
      await writes({ name: "c" }, files)(heldPath);
      fs.utimesSync(heldPath, mtime, mtime);
   }

   it("puts back the tree held last by its name, not the newest by mtime", async () => {
      // A rename keeps a folder's mtime, so the tree held last can look
      // older than one held before it (an empty folder held on a retry).
      const earlier = new Date(Date.now() - 60_000);
      await heldOnDisk(
         "c-0190a1b2-c3d4-7e5f-8a6b-7c8d9e0f1a2b",
         { "old.malloy": "first held" },
         new Date(),
      );
      await heldOnDisk(
         "c-0190a1b2-c3d5-7e5f-8a6b-7c8d9e0f1a2b",
         { "new.malloy": "held last" },
         earlier,
      );
      // A v4 name, which a release before this one wrote: below any v7 name.
      await heldOnDisk(
         "c-ffffffff-ffff-4fff-bfff-ffffffffffff",
         { "v4.malloy": "older release" },
         new Date(),
      );

      await store.cleanup(new Map());

      expect(fs.readdirSync(path.join(envPath, "c")).sort()).toEqual([
         "new.malloy",
         "publisher.json",
      ]);
      expect(fs.readdirSync(path.join(envPath, ".legacy"))).toEqual([]);
   });

   it("puts back the newest by mtime among trees an older release held", async () => {
      await heldOnDisk(
         "c-ffffffff-ffff-4fff-bfff-ffffffffffff",
         { "old.malloy": "older" },
         new Date(Date.now() - 60_000),
      );
      await heldOnDisk(
         "c-00000000-0000-4000-8000-000000000000",
         { "new.malloy": "newer" },
         new Date(),
      );
      await store.cleanup(new Map());
      expect(fs.readdirSync(path.join(envPath, "c")).sort()).toEqual([
         "new.malloy",
         "publisher.json",
      ]);
   });

   it("never puts a held tree back over a package installed since", async () => {
      await writes(
         { name: "c" },
         { "old.malloy": "held" },
      )(path.join(envPath, "c"));
      await store.holdLegacy("c");
      // Installed again, unversioned, before the next start.
      await writes(
         { name: "c" },
         { "new.malloy": "installed" },
      )(path.join(envPath, "c"));

      await store.cleanup(new Map());

      expect(fs.readdirSync(path.join(envPath, "c")).sort()).toEqual([
         "new.malloy",
         "publisher.json",
      ]);
      expect(fs.readdirSync(path.join(envPath, ".legacy"))).toEqual([]);
   });
});

describe("VersionStore.cleanup: a package folder no row owns", () => {
   it("removes a new package's version folders a crashed first publish left with no row", async () => {
      // Placed, then the server died before the commit wrote the rows.
      await store.place(
         await store.stage("ghost", writes({ version: "1.0.0" })),
      );
      await store.cleanup(new Map(), new Set());
      expect(fs.existsSync(path.join(envPath, "ghost"))).toBe(false);
   });

   it("keeps anything that is not only version folders, or that a row owns", async () => {
      // An unversioned package's tree: its own publisher.json.
      await writes({ name: "plain" })(path.join(envPath, "plain"));
      fs.mkdirSync(path.join(envPath, "plain", "1.0.0"));
      // Version-shaped, beside a file that is not.
      await store.place(
         await store.stage("mixed", writes({ version: "1.0.0" })),
      );
      fs.writeFileSync(path.join(envPath, "mixed", "notes.txt"), "keep me");
      // Version-shaped, but with no publisher.json inside: not a placement.
      fs.mkdirSync(path.join(envPath, "bare", "1.0.0"), { recursive: true });
      // A placement whose package has a row (an unversioned package's row).
      await store.place(
         await store.stage("owned", writes({ version: "1.0.0" })),
      );
      // A watch mount.
      const outside = path.join(root, "src-pkg");
      await store.place(
         await store.stage("linked-src", writes({ version: "1.0.0" })),
      );
      fs.renameSync(path.join(envPath, "linked-src"), outside);
      fs.symlinkSync(outside, path.join(envPath, "linked"));

      await store.cleanup(new Map(), new Set(["owned"]));
      for (const name of ["plain", "mixed", "bare", "owned", "linked"]) {
         expect([name, fs.existsSync(path.join(envPath, name))]).toEqual([
            name,
            true,
         ]);
      }
   });

   it("removes nothing when the caller does not say which packages have rows", async () => {
      await store.place(
         await store.stage("ghost", writes({ version: "1.0.0" })),
      );
      await store.cleanup(new Map());
      expect(fs.existsSync(path.join(envPath, "ghost", "1.0.0"))).toBe(true);
   });
});

describe("VersionStore path containment", () => {
   it("refuses to remove or move a staged or held path outside its folder", async () => {
      const outside = path.join(root, "outside");
      fs.mkdirSync(outside);
      fs.writeFileSync(path.join(outside, "keep"), "x");
      const staged = {
         packageName: "sales",
         stagingPath: outside,
         versionId: "1.0.0",
         dirName: "1.0.0",
         contentHash: "h",
         description: null,
      };
      await expect(store.discard(staged)).rejects.toThrow(/Not a path under/);
      await expect(store.place(staged)).rejects.toThrow(/Not a path under/);
      await expect(
         store.dropLegacy({ packageName: "sales", heldPath: outside }),
      ).rejects.toThrow(/Not a path under/);
      await expect(
         store.restoreLegacy({
            packageName: "sales",
            heldPath: path.join(envPath, ".legacy", "..", "..", "outside"),
         }),
      ).rejects.toThrow(/Not a path under/);
      expect(fs.readdirSync(outside)).toEqual(["keep"]);
   });
});

describe("a staging that fails", () => {
   it("answers its own failure, not a cancel that lands during its cleanup", async () => {
      const disconnect = new AbortController();
      const cloneFailed = new Error("the clone failed");
      // The client goes while the failed staging is removed.
      const realRm = fs.promises.rm;
      const rm = spyOn(fs.promises, "rm").mockImplementation((async (
         ...args: Parameters<typeof fs.promises.rm>
      ) => {
         disconnect.abort(new Error("client disconnected"));
         return realRm(...args);
      }) as typeof fs.promises.rm);
      try {
         const failure = await withPackageLoadDeadline(
            "sales",
            () =>
               store.stage("sales", async () => {
                  throw cloneFailed;
               }),
            { disconnect: disconnect.signal, startedAt: performance.now() },
         ).catch((error: unknown) => error);
         expect(disconnect.signal.aborted).toBe(true);
         expect(failure).toBe(cloneFailed);
      } finally {
         rm.mockRestore();
      }
   });
});
