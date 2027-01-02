// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import { execFileSync, spawnSync } from "child_process";
import crypto from "crypto";
import fs from "fs";
import fsp from "fs/promises";
import os from "os";
import path from "path";
import { logger } from "../../logger";
import { settings } from "../../settings";
import { installSettings, dltFlags } from "../../test_helpers/settings_env";
import {
   chmodDirectory,
   claimStagedObject,
   claimStagedObjects,
   reopenWorkDir,
   createRunDirs,
   directoryBytes,
   emptyStaging,
   prepareWorkDir,
   removeRunDirs,
   StagedObjectError,
   StagingTreeTooLargeError,
   WorkDirUnsafeError,
   type RunDirs,
} from "./work_dir";

// Windows has no modes, FIFOs or O_NOFOLLOW, and a server there refuses dlt.command.
const describePosix = describe.skipIf(process.platform === "win32");

/** Startup of a server that holds its store. */
const prepare = () => prepareWorkDir(Promise.resolve(true));

let scratch: string;
let restore: () => void = () => undefined;

beforeAll(() => {
   scratch = fs.mkdtempSync(path.join(os.tmpdir(), "ingest-work-"));
});
afterEach(async () => {
   for (const undo of hooks.splice(0)) undo();
   restore();
   // A test that failed a cleanup closed the work directory for the process: a clean startup opens it.
   restore = installSettings({
      argv: dltFlags({
         command: ["uv"],
         workDir: path.join(scratch, "reopened"),
      }),
   }).restore;
   await prepare();
   restore();
   restore = () => undefined;
});
afterAll(() => {
   fs.rmSync(scratch, { recursive: true, force: true });
});

const hooks: (() => void)[] = [];
/** Runs `act` once, right after the first real `fsp[call]` of a path that ends in `suffix`, until the test ends. */
function after(
   call: "open" | "lstat" | "mkdir",
   suffix: string,
   act: (result: fsp.FileHandle) => void,
): void {
   const real = fsp[call].bind(fsp) as (...args: unknown[]) => Promise<never>;
   let done = false;
   const spy = spyOn(fsp, call).mockImplementation((async (
      ...args: unknown[]
   ) => {
      const result = await real(...args);
      if (!done && String(args[0]).endsWith(suffix)) {
         done = true;
         act(result);
      }
      return result;
   }) as never);
   hooks.push(() => spy.mockRestore());
}

/** What was logged as a warning while `run` ran. */
async function warnings(run: () => Promise<unknown>): Promise<unknown[]> {
   const warn = spyOn(logger, "warn");
   try {
      await run();
      return (warn.mock.calls as unknown[][]).map(([, meta]) => meta);
   } finally {
      warn.mockRestore();
   }
}

/** A claim by a run with bytes to spare, unless the test says what is left. */
const claim = (
   object: string,
   dirs: RunDirs,
   options: { maxBytes?: number; hostUid?: number } = {},
) => claimStagedObject(object, dirs, { maxBytes: 1 << 30, ...options });

describePosix("emptyStaging", () => {
   function made() {
      restore = installSettings({
         argv: dltFlags({
            workDir: path.join(scratch, `empty-${Date.now()}`),
         }),
      }).restore;
      return createRunDirs("run-1");
   }
   const nest = (dir: string, levels: number) => {
      let at = dir;
      for (let level = 0; level < levels; level += 1) {
         at = path.join(at, `d${level}`);
         fs.mkdirSync(at);
      }
   };

   it("empties everything the child left in staging, makes dlt/ and out/ again, and touches no host directory", async () => {
      const dirs = await made();
      fs.writeFileSync(path.join(dirs.out, "a.parquet"), "x");
      fs.mkdirSync(path.join(dirs.staging, "dlt", "pipelines"));
      fs.writeFileSync(path.join(dirs.staging, "stray"), "y");
      fs.writeFileSync(path.join(dirs.host, "g"), "y");
      const before = fs.statSync(dirs.staging).ino;
      await emptyStaging(dirs);
      expect(fs.readdirSync(dirs.staging).sort()).toEqual(["dlt", "out"]);
      expect(fs.readdirSync(dirs.out)).toEqual([]);
      expect(fs.readdirSync(path.join(dirs.staging, "dlt"))).toEqual([]);
      expect(fs.statSync(dirs.staging).ino).toBe(before);
      expect(fs.statSync(dirs.out).mode & 0o7777).toBe(0o2770);
      expect(fs.readdirSync(dirs.host)).toEqual(["g"]);
      await removeRunDirs(dirs);
   });

   it("does not follow a link a child put where out/ was, and makes out/ again", async () => {
      const dirs = await made();
      const elsewhere = fs.mkdtempSync(path.join(scratch, "elsewhere-"));
      fs.writeFileSync(path.join(elsewhere, "keep"), "k");
      fs.rmSync(dirs.out, { recursive: true });
      fs.symlinkSync(elsewhere, dirs.out);
      await emptyStaging(dirs);
      expect(fs.readFileSync(path.join(elsewhere, "keep"), "utf8")).toBe("k");
      expect(fs.lstatSync(dirs.out).isDirectory()).toBe(true);
      await removeRunDirs(dirs);
   });

   /** A directory whose file cannot be removed until its mode is given back. */
   const stick = (dir: string): (() => void) => {
      const locked = path.join(dir, "locked");
      fs.mkdirSync(locked);
      fs.writeFileSync(path.join(locked, "f"), "x");
      fs.chmodSync(locked, 0o500);
      return () => fs.chmodSync(locked, 0o700);
   };

   it("empties a tree deeper than one pass goes", async () => {
      const dirs = await made();
      nest(dirs.out, 100);
      await emptyStaging(dirs);
      expect(fs.readdirSync(dirs.staging).sort()).toEqual(["dlt", "out"]);
      expect(fs.readdirSync(dirs.out)).toEqual([]);
   });

   it("gives up on a tree a child still writes, closing the work directory until it stops", async () => {
      const dirs = await made();
      nest(dirs.out, 40);
      const rename = fsp.rename.bind(fsp);
      const readdir = fsp.readdir.bind(fsp) as unknown as (
         ...args: unknown[]
      ) => Promise<Buffer[]>;
      let moves = 0;
      // Every pass finds a new deep tree. It ends on its own, so a removal with no bound fails the test and does not hang it.
      const deepening = spyOn(fsp, "rename").mockImplementation(
         async (from, to) => {
            await rename(from, to);
            if ((moves += 1) < 12) nest(String(to), 40);
         },
      );
      // Each listing also has many files that are gone by the time they are read, so no pass alone reaches the bound.
      const gone = Array.from({ length: 1_000 }, (_, i) =>
         Buffer.from(`gone-${i}`),
      );
      const listing = spyOn(fsp, "readdir").mockImplementation((async (
         ...args: unknown[]
      ) => [...(await readdir(...args)), ...gone]) as never);
      // Answered here: a slow disk takes longer than the test has to look up every one.
      const lstat = fsp.lstat.bind(fsp);
      const lookup = spyOn(fsp, "lstat").mockImplementation((async (
         entry: string | Buffer,
      ) => {
         if (!path.basename(String(entry)).startsWith("gone-")) {
            return lstat(entry);
         }
         throw Object.assign(new Error("gone"), { code: "ENOENT" });
      }) as never);
      try {
         await expect(emptyStaging(dirs)).rejects.toMatchObject({
            code: "ingest-staging-unreadable",
         });
         expect(moves).toBeGreaterThan(1);
      } finally {
         deepening.mockRestore();
         listing.mockRestore();
         lookup.mockRestore();
      }
      await reopenWorkDir();
      expect(fs.readdirSync(dirs.staging).sort()).toEqual(["dlt", "out"]);
   }, 60_000);

   // Elsewhere only Publisher's own user runs a child, and a path is read as it is.
   it.skipIf(process.platform !== "linux")(
      "removes nothing through a directory swapped for a link while it is emptied",
      async () => {
         const dirs = await made();
         const elsewhere = fs.mkdtempSync(path.join(scratch, "elsewhere-"));
         fs.writeFileSync(path.join(elsewhere, "keep"), "k");
         const orders = path.join(dirs.out, "orders");
         fs.mkdirSync(orders);
         fs.writeFileSync(path.join(orders, "keep"), "x");
         after("open", "/orders", () => {
            fs.renameSync(orders, `${orders}-old`);
            fs.symlinkSync(elsewhere, orders);
         });
         await emptyStaging(dirs).catch(() => undefined);
         expect(fs.readFileSync(path.join(elsewhere, "keep"), "utf8")).toBe(
            "k",
         );
         await reopenWorkDir();
      },
   );

   it("names the run directory it could not empty in the log", async () => {
      const dirs = await made();
      const unstick = stick(dirs.out);
      expect(
         await warnings(() => emptyStaging(dirs).catch(() => undefined)),
      ).toEqual([{ code: "EACCES", entry: path.basename(dirs.staging) }]);
      unstick();
      await reopenWorkDir();
   });

   it("holds the work directory closed while staging cannot be emptied, and opens it once a retry can", async () => {
      const dirs = await made();
      const unstick = stick(dirs.out);
      await expect(emptyStaging(dirs)).rejects.toMatchObject({
         code: "ingest-staging-unreadable",
      });
      await expect(reopenWorkDir()).rejects.toMatchObject({
         code: "ingest-staging-unreadable",
      });
      unstick();
      await reopenWorkDir();
      expect(fs.readdirSync(dirs.staging).sort()).toEqual(["dlt", "out"]);
      expect(fs.readdirSync(dirs.out)).toEqual([]);
      await reopenWorkDir();
   });

   it("clears a failed cleanup while the run removes the same directories, refusing nothing", async () => {
      for (let round = 0; round < 10; round += 1) {
         const dirs = await made();
         const unstick = stick(dirs.out);
         await emptyStaging(dirs).catch(() => undefined);
         unstick();
         for (let i = 0; i < 50; i += 1)
            fs.writeFileSync(path.join(dirs.out, `${i}`), "x");
         await Promise.all([removeRunDirs(dirs), reopenWorkDir()]);
         await reopenWorkDir();
         expect(fs.existsSync(dirs.staging)).toBe(false);
      }
   });

   // Only Linux takes a file name that is not UTF-8.
   describe.skipIf(process.platform !== "linux")(
      "a name that is not UTF-8",
      () => {
         const raw = (dir: string) =>
            Buffer.concat([Buffer.from(`${dir}/`), Buffer.from([0xff, 0x30])]);

         it("is removed at every level, a directory of one included", async () => {
            const dirs = await made();
            fs.writeFileSync(raw(dirs.staging), "x");
            fs.mkdirSync(raw(dirs.out));
            fs.writeFileSync(
               Buffer.concat([raw(dirs.out), Buffer.from("/f")]),
               "x",
            );
            await emptyStaging(dirs);
            expect(fs.readdirSync(dirs.staging).sort()).toEqual(["dlt", "out"]);
            expect(fs.readdirSync(dirs.out)).toEqual([]);
         });

         it("is swept from the staging root at startup", async () => {
            const root = path.join(scratch, `raw-${Date.now()}`);
            restore = installSettings({
               argv: dltFlags({ command: ["uv"], workDir: root }),
            }).restore;
            await prepare();
            fs.writeFileSync(raw(path.join(root, "staging")), "x");
            await prepare();
            expect(fs.readdirSync(path.join(root, "staging"))).toEqual([]);
            await reopenWorkDir();
         });

         it("fails the measure of its tree, never counts as nothing", async () => {
            const dirs = await made();
            fs.writeFileSync(raw(dirs.out), "x");
            await expect(directoryBytes(dirs.staging)).rejects.toBeInstanceOf(
               StagingTreeTooLargeError,
            );
         });
      },
   );

   it("refuses with the retryable code while a child still running makes dlt/ again under each cleanup", async () => {
      const dirs = await made();
      const mkdir = fsp.mkdir;
      const taken = spyOn(fsp, "mkdir").mockImplementation((async (
         dir: string,
         options: { mode: number },
      ) => {
         await mkdir(dir, options);
         return mkdir(dir, options);
      }) as never);
      try {
         await emptyStaging(dirs).catch(() => undefined);
         await expect(reopenWorkDir()).rejects.toMatchObject({
            code: "ingest-staging-unreadable",
         });
      } finally {
         taken.mockRestore();
      }
      await reopenWorkDir();
   });

   it("refuses the next run for a stuck entry that is neither dlt/ nor out/", async () => {
      const dirs = await made();
      const unstick = stick(dirs.staging);
      await expect(emptyStaging(dirs)).rejects.toMatchObject({
         code: "ingest-staging-unreadable",
      });
      await expect(reopenWorkDir()).rejects.toBeInstanceOf(WorkDirUnsafeError);
      unstick();
      await reopenWorkDir();
      expect(fs.readdirSync(dirs.staging).sort()).toEqual(["dlt", "out"]);
   });

   it("still holds the second of two stuck directories once a retry failed on both and the first is freed", async () => {
      const [a, b] = [await made(), await made()];
      const unstickA = stick(a.staging);
      const unstickB = stick(b.staging);
      await removeRunDirs(a);
      await removeRunDirs(b);
      await expect(reopenWorkDir()).rejects.toBeInstanceOf(WorkDirUnsafeError);
      unstickA();
      await expect(reopenWorkDir()).rejects.toBeInstanceOf(WorkDirUnsafeError);
      unstickB();
      await reopenWorkDir();
      expect(fs.existsSync(b.staging)).toBe(false);
   });

   it("retries every cleanup that failed, and stays closed for the one that still does", async () => {
      const [a, b] = [await made(), await made()];
      const unstickA = stick(a.staging);
      const unstickB = stick(b.staging);
      await removeRunDirs(a);
      await removeRunDirs(b);
      unstickA();
      await expect(reopenWorkDir()).rejects.toBeInstanceOf(WorkDirUnsafeError);
      expect(fs.existsSync(a.staging)).toBe(false);
      unstickB();
      await reopenWorkDir();
      expect(fs.existsSync(b.staging)).toBe(false);
   });

   it("opens for a staging the run's own removal has since taken away", async () => {
      const dirs = await made();
      const unstick = stick(dirs.out);
      await expect(emptyStaging(dirs)).rejects.toBeInstanceOf(
         WorkDirUnsafeError,
      );
      unstick();
      await removeRunDirs(dirs);
      await reopenWorkDir();
      expect(fs.existsSync(dirs.staging)).toBe(false);
   });

   it("holds closed after a startup sweep that cannot clear a leftover, and a retry sweeps again without touching this process's runs", async () => {
      const root = path.join(scratch, `sweep-${Date.now()}`);
      restore = installSettings({
         argv: dltFlags({ command: ["uv"], workDir: root }),
      }).restore;
      await prepare();
      const unstick = stick(path.join(root, "staging"));
      await prepare();
      await expect(reopenWorkDir()).rejects.toMatchObject({
         code: "ingest-staging-unreadable",
      });
      const mine = await createRunDirs("run-1");
      unstick();
      await reopenWorkDir();
      expect(fs.readdirSync(path.join(root, "staging"))).toEqual([
         path.basename(mine.staging),
      ]);
   });
});

describePosix("directoryBytes", () => {
   const blocksOf = (...paths: string[]) =>
      paths.reduce((total, p) => total + fs.lstatSync(p).blocks * 512, 0);

   it("counts each directory's own blocks, the root's included, and the files the child never listed", async () => {
      const root = fs.mkdtempSync(path.join(scratch, "walk-"));
      const dirs = [0, 1, 2].map((i) => path.join(root, `d${i}`));
      for (const d of dirs) fs.mkdirSync(d);
      const file = path.join(dirs[0], "f");
      fs.writeFileSync(file, Buffer.alloc(64 * 1024, 1));
      expect(await directoryBytes(root)).toBe(blocksOf(root, ...dirs, file));
   });

   it("counts a sparse file by its length", async () => {
      const root = fs.mkdtempSync(path.join(scratch, "walk-"));
      const sparse = path.join(root, "sparse");
      fs.writeFileSync(sparse, "");
      fs.truncateSync(sparse, 32 * 1024 * 1024);
      expect(await directoryBytes(root)).toBe(
         blocksOf(root) + 32 * 1024 * 1024,
      );
   });

   it("does not follow a link out of the tree", async () => {
      const outside = fs.mkdtempSync(path.join(scratch, "outside-"));
      fs.writeFileSync(path.join(outside, "big"), Buffer.alloc(256 * 1024, 1));
      const root = fs.mkdtempSync(path.join(scratch, "walk-"));
      fs.symlinkSync(outside, path.join(root, "link"));
      expect(await directoryBytes(root)).toBe(
         blocksOf(root, path.join(root, "link")),
      );
   });

   it("refuses a tree with more entries than the limit, and one nested deeper than it is removed", async () => {
      const root = fs.mkdtempSync(path.join(scratch, "walk-"));
      for (let i = 0; i < 5; i++)
         fs.writeFileSync(path.join(root, `f${i}`), "");
      await expect(directoryBytes(root, 4)).rejects.toBeInstanceOf(
         StagingTreeTooLargeError,
      );
      await expect(directoryBytes(root, 5)).resolves.toBeGreaterThanOrEqual(0);
      let deep = fs.mkdtempSync(path.join(scratch, "deep-"));
      const top = deep;
      for (let i = 0; i < 40; i++) {
         deep = path.join(deep, "d");
         fs.mkdirSync(deep);
      }
      await expect(directoryBytes(top)).rejects.toBeInstanceOf(
         StagingTreeTooLargeError,
      );
   });
});

describePosix("run directories", () => {
   function useWorkDir(extra: { command?: string[] } = {}): string {
      const root = path.join(
         scratch,
         `work-${Math.random().toString(36).slice(2)}`,
      );
      restore = installSettings({
         argv: dltFlags({ workDir: root, ...extra }),
      }).restore;
      return root;
   }
   const modeOf = (dir: string) => fs.statSync(dir).mode & 0o7777;
   /** A work directory whose subtrees already exist, as an init container leaves them. */
   function preparedRoot(staging: number, host = 0o700): string {
      const root = useWorkDir();
      fs.mkdirSync(root, { recursive: true });
      fs.chmodSync(root, 0o755);
      for (const [name, mode] of [
         ["staging", staging],
         ["host", host],
      ] as const) {
         fs.mkdirSync(path.join(root, name), { recursive: true });
         fs.chmodSync(path.join(root, name), mode);
      }
      return root;
   }

   it("creates the missing subtrees (staging 3770, host 700) and one directory of a run in each", async () => {
      const root = useWorkDir();
      const a = await createRunDirs("run-1");
      expect(modeOf(path.join(root, "staging"))).toBe(0o3770);
      expect(modeOf(path.join(root, "host"))).toBe(0o700);
      expect(fs.readdirSync(root).sort()).toEqual(["host", "staging"]);
      const leaf = path.basename(a.staging);
      expect(leaf).toMatch(new RegExp(`^run-1-0-${process.pid}-[0-9a-f]{16}$`));
      expect(a.staging).toBe(path.join(root, "staging", leaf));
      expect(a.host).toBe(path.join(root, "host", leaf));
      expect(modeOf(a.staging)).toBe(0o2770);
      expect(modeOf(a.host)).toBe(0o700);
      // The child's two directories are Publisher's, made exclusively: dlt's own files and what it stages.
      expect(a.out).toBe(path.join(a.staging, "out"));
      expect(fs.readdirSync(a.staging).sort()).toEqual(["dlt", "out"]);
      expect(modeOf(a.out)).toBe(0o2770);
      expect(modeOf(path.join(a.staging, "dlt"))).toBe(0o2770);
   });

   it("survives a crash at any step of making the work directory: no name appears with a mode that is refused from then on", async () => {
      const root = useWorkDir();
      const umask = process.umask(0);
      try {
         let rootMode: number | undefined;
         const open = fsp.open.bind(fsp);
         const crashed = spyOn(fsp, "open").mockImplementation(
            async (target, ...rest) => {
               if (target === root) rootMode = modeOf(root);
               if (path.dirname(String(target)) === root) {
                  // The chmod of a subtree: the process dies here, so its name must not exist yet.
                  expect(fs.existsSync(path.join(root, "staging"))).toBe(false);
                  throw new Error("crash");
               }
               return open(target, ...rest);
            },
         );
         hooks.push(() => crashed.mockRestore());
         await expect(createRunDirs("run-1")).rejects.toThrow("crash");
         crashed.mockRestore();
         expect(rootMode! & 0o022).toBe(0);
         await createRunDirs("run-1");
         expect(modeOf(path.join(root, "staging"))).toBe(0o3770);
         expect(fs.readdirSync(root).sort()).toEqual(["host", "staging"]);
      } finally {
         process.umask(umask);
      }
   });

   it("takes a subtree another server made first, and leaves what is in it", async () => {
      const root = useWorkDir();
      const rename = fsp.rename.bind(fsp);
      const raced = spyOn(fsp, "rename").mockImplementation(
         async (from, to) => {
            const theirs = path.join(String(to), "theirs");
            fs.mkdirSync(theirs, { recursive: true });
            fs.chmodSync(String(to), modeOf(String(from)));
            await rename(from, to);
         },
      );
      try {
         await createRunDirs("run-1");
      } finally {
         raced.mockRestore();
      }
      expect(fs.readdirSync(root).sort()).toEqual(["host", "staging"]);
      for (const subtree of ["staging", "host"]) {
         expect(fs.existsSync(path.join(root, subtree, "theirs"))).toBe(true);
      }
   });

   it("removes both directories of a run, and leaves the other run's", async () => {
      useWorkDir();
      const a = await createRunDirs("run-1");
      const b = await createRunDirs("run-2");
      fs.writeFileSync(path.join(a.staging, "x.parquet"), "data");
      fs.mkdirSync(path.join(a.staging, "nested"));
      fs.writeFileSync(path.join(a.staging, "nested", "y.parquet"), "data");
      await removeRunDirs(a);
      for (const dir of [a.staging, a.host]) {
         expect(fs.existsSync(dir)).toBe(false);
      }
      for (const dir of [b.staging, b.host]) {
         expect(fs.existsSync(dir)).toBe(true);
      }
      // Removing what is gone is not an error.
      await removeRunDirs(a);
   });

   it("removes a tree deeper than one pass goes, one the startup sweep finds included, and follows no link in it", async () => {
      const root = useWorkDir({ command: ["uv"] });
      const outside = fs.mkdtempSync(path.join(scratch, "outside-"));
      fs.writeFileSync(path.join(outside, "precious"), "keep");
      const nest = (dir: string, levels: number) => {
         let at = dir;
         for (let level = 0; level < levels; level += 1) {
            at = path.join(at, `d${level}`);
            fs.mkdirSync(at);
            fs.writeFileSync(path.join(at, "leaf"), "x");
         }
         fs.symlinkSync(outside, path.join(at, "link"));
      };
      const deep = await createRunDirs("run-1");
      nest(deep.staging, 100);
      nest(deep.host, 40);
      await removeRunDirs(deep);
      expect(fs.existsSync(deep.staging)).toBe(false);
      expect(fs.existsSync(deep.host)).toBe(false);
      fs.mkdirSync(path.join(root, "staging", "left"));
      nest(path.join(root, "staging", "left"), 100);
      await prepare();
      expect(fs.readdirSync(path.join(root, "staging"))).toEqual([]);
      expect(fs.readFileSync(path.join(outside, "precious"), "utf8")).toBe(
         "keep",
      );
   });

   it("removes a symlink in staging without following it", async () => {
      useWorkDir();
      const a = await createRunDirs("run-1");
      const outside = fs.mkdtempSync(path.join(scratch, "outside-"));
      fs.writeFileSync(path.join(outside, "precious"), "keep");
      fs.symlinkSync(outside, path.join(a.staging, "link"));
      await removeRunDirs(a);
      expect(fs.existsSync(a.staging)).toBe(false);
      expect(fs.readFileSync(path.join(outside, "precious"), "utf8")).toBe(
         "keep",
      );
   });

   it("accepts subtrees that already exist with the right modes", async () => {
      const root = preparedRoot(0o3770);
      const dirs = await createRunDirs("run-1");
      expect(path.dirname(dirs.staging)).toBe(path.join(root, "staging"));
      // Existing subtrees are checked, not changed.
      expect(modeOf(path.join(root, "staging"))).toBe(0o3770);
   });

   it("names each run's directories at random, so the same run twice gives different paths and a pre-created predictable name blocks nothing", async () => {
      const root = preparedRoot(0o3770);
      fs.mkdirSync(path.join(root, "staging", "run-1-0"));
      fs.symlinkSync(root, path.join(root, "staging", "run-1-1"));
      const first = await createRunDirs("run-1");
      const second = await createRunDirs("run-1");
      expect(second.staging).not.toBe(first.staging);
   });

   it("refuses a name that already exists, a symlink or a directory, and removes only what it made", async () => {
      const root = preparedRoot(0o3770);
      const outside = fs.mkdtempSync(path.join(scratch, "outside-"));
      const fixed = spyOn(crypto, "randomBytes").mockReturnValue(
         Buffer.alloc(8, 1) as never,
      );
      try {
         const leaf = `run-1-0-${process.pid}-0101010101010101`;
         const planted = path.join(root, "staging", leaf);
         fs.symlinkSync(outside, planted);
         await expect(createRunDirs("run-1")).rejects.toBeInstanceOf(
            WorkDirUnsafeError,
         );
         // What it made is rolled back; the planted link is not touched.
         expect(fs.existsSync(path.join(root, "host", leaf))).toBe(false);
         expect(fs.lstatSync(planted).isSymbolicLink()).toBe(true);
         expect(fs.readdirSync(outside)).toEqual([]);

         fs.unlinkSync(planted);
         fs.mkdirSync(planted);
         await expect(createRunDirs("run-1")).rejects.toBeInstanceOf(
            WorkDirUnsafeError,
         );
         // With the name fixed, the same run's directories are never made twice.
         fs.rmdirSync(planted);
         await createRunDirs("run-1");
         await expect(createRunDirs("run-1")).rejects.toBeInstanceOf(
            WorkDirUnsafeError,
         );
      } finally {
         fixed.mockRestore();
      }
   });

   it("rolls back what it made innermost first and one at a time, and a removal that fails does not hide the refusal", async () => {
      const root = preparedRoot(0o3770);
      const refuseOnce = (
         call: "mkdir" | "rmdir",
         name: string,
         code: string,
         seen: string[] = [],
      ) => {
         const real = fsp[call].bind(fsp) as (...args: unknown[]) => unknown;
         return spyOn(fsp, call).mockImplementation((async (
            ...args: unknown[]
         ) => {
            const base = path.basename(String(args[0]));
            seen.push(base);
            if (base === name && seen.indexOf(name) === seen.length - 1) {
               throw Object.assign(new Error(code), { code });
            }
            return real(...args);
         }) as never);
      };
      const removed: string[] = [];
      const mkdir = refuseOnce("mkdir", "out", "ENOSPC");
      const rmdir = refuseOnce("rmdir", "dlt", "EBUSY", removed);
      try {
         await expect(createRunDirs("run-1")).rejects.toThrow("ENOSPC");
         // The failing removal does not stop the ones after it: the parent removes what is left.
         const leaf = expect.stringMatching(/^run-1-0-/);
         expect(removed).toEqual(["dlt", "dlt", leaf, leaf]);
         for (const subtree of ["staging", "host"]) {
            expect(fs.readdirSync(path.join(root, subtree))).toEqual([]);
         }
      } finally {
         mkdir.mockRestore();
         rmdir.mockRestore();
      }
   });

   it("refuses a staging directory its group cannot write, that is not sticky, or that others can write", async () => {
      const root = preparedRoot(0o3750);
      await expect(createRunDirs("run-1")).rejects.toBeInstanceOf(
         WorkDirUnsafeError,
      );
      fs.chmodSync(path.join(root, "staging"), 0o2770);
      await expect(createRunDirs("run-1")).rejects.toBeInstanceOf(
         WorkDirUnsafeError,
      );
      fs.chmodSync(path.join(root, "staging"), 0o3777);
      await expect(createRunDirs("run-1")).rejects.toBeInstanceOf(
         WorkDirUnsafeError,
      );
   });

   it("refuses a host directory that is not mode 700, or is a symlink", async () => {
      const root = preparedRoot(0o3770, 0o750);
      await expect(createRunDirs("run-1")).rejects.toBeInstanceOf(
         WorkDirUnsafeError,
      );
      fs.chmodSync(path.join(root, "host"), 0o700);
      await createRunDirs("run-1");
      fs.rmSync(path.join(root, "host"), { recursive: true });
      const target = fs.mkdtempSync(path.join(scratch, "host-target-"));
      fs.symlinkSync(target, path.join(root, "host"));
      await expect(createRunDirs("run-2")).rejects.toBeInstanceOf(
         WorkDirUnsafeError,
      );
   });

   it("refuses a work directory its group or others can write", async () => {
      const root = preparedRoot(0o3770);
      fs.chmodSync(root, 0o775);
      await expect(createRunDirs("run-1")).rejects.toBeInstanceOf(
         WorkDirUnsafeError,
      );
   });

   it("refuses an unsafe root before making anything in it", async () => {
      const root = useWorkDir();
      fs.mkdirSync(root, { recursive: true });
      fs.chmodSync(root, 0o775);
      await expect(createRunDirs("run-1")).rejects.toBeInstanceOf(
         WorkDirUnsafeError,
      );
      expect(fs.readdirSync(root)).toEqual([]);
   });

   it("refuses a subtree that is a symlink, and the startup sweep leaves its target alone", async () => {
      const root = useWorkDir({ command: ["uv"] });
      const target = fs.mkdtempSync(path.join(scratch, "target-"));
      fs.writeFileSync(path.join(target, "precious"), "keep");
      fs.mkdirSync(root, { recursive: true });
      fs.chmodSync(root, 0o755);
      fs.symlinkSync(target, path.join(root, "host"));
      fs.mkdirSync(path.join(root, "staging"));
      fs.chmodSync(path.join(root, "staging"), 0o3770);
      await expect(createRunDirs("run-1")).rejects.toBeInstanceOf(
         WorkDirUnsafeError,
      );
      await prepare();
      expect(fs.readFileSync(path.join(target, "precious"), "utf8")).toBe(
         "keep",
      );
   });

   it("resolves a relative work directory, so every path is absolute", async () => {
      restore = installSettings({
         argv: dltFlags({
            workDir: path.relative(".", path.join(scratch, "rel-work")),
         }),
      }).restore;
      const dirs = await createRunDirs("run-1");
      expect(
         [dirs.staging, dirs.host].every((dir) => path.isAbsolute(dir)),
      ).toBe(true);
   });

   it("keeps a hostile run id inside the work directory", async () => {
      const root = useWorkDir();
      const dirs = await createRunDirs("../../etc/x");
      expect(path.dirname(dirs.staging)).toBe(path.join(root, "staging"));
      expect(path.dirname(dirs.host)).toBe(path.join(root, "host"));
   });

   it("chmods through a handle that refuses a symlink", async () => {
      const real = fs.mkdtempSync(path.join(scratch, "real-"));
      const link = path.join(
         scratch,
         `link-${Math.random().toString(36).slice(2)}`,
      );
      fs.symlinkSync(real, link);
      fs.chmodSync(real, 0o755);
      await expect(chmodDirectory(link, 0o700)).rejects.toThrow();
      expect(modeOf(real)).toBe(0o755);
      await chmodDirectory(real, 0o2750);
      expect(modeOf(real)).toBe(0o2750);
   });

   describe("claimStagedObject", () => {
      it("refuses an object over the bytes the run has left before it copies one, and takes one of exactly that size", async () => {
         useWorkDir();
         const dirs = await createRunDirs("run-1");
         const file = path.join(dirs.out, "a.parquet");
         fs.writeFileSync(file, "x".repeat(8192));
         const hostUid = (process.getuid?.() ?? 0) + 1;
         const stat = fs.statSync(file);
         const bytes = Math.max(stat.blocks * 512, stat.size);
         for (const options of [{ hostUid }, {}]) {
            await expect(
               claim(file, dirs, { maxBytes: bytes - 1, ...options }),
            ).rejects.toMatchObject({ code: "ingest-staging-full" });
         }
         expect(fs.readdirSync(dirs.host)).toEqual([]);
         expect(await claim(file, dirs, { maxBytes: bytes, hostUid })).toEqual({
            path: path.join(dirs.host, "a.parquet"),
            bytes,
         });
         expect(fs.readdirSync(dirs.host)).toEqual(["a.parquet"]);
      });

      it("returns what an object occupies, a sparse one by its length, whichever way it is taken", async () => {
         useWorkDir();
         const dirs = await createRunDirs("run-1");
         const hostUid = (process.getuid?.() ?? 0) + 1;
         for (const [name, options] of [
            ["moved.parquet", {}],
            ["copied.parquet", { hostUid }],
         ] as const) {
            const file = path.join(dirs.out, name);
            fs.writeFileSync(file, "");
            fs.truncateSync(file, 8 * 1024 * 1024);
            expect((await claim(file, dirs, options)).bytes).toBe(
               8 * 1024 * 1024,
            );
         }
      });

      async function staged(content = "parquet") {
         useWorkDir();
         const dirs = await createRunDirs("run-1");
         const file = path.join(dirs.out, "orders", "part-0.parquet");
         fs.mkdirSync(path.dirname(file));
         fs.writeFileSync(file, content);
         return { dirs, file };
      }

      it("moves a regular file into the host's directory, keeping its relative path", async () => {
         const { dirs, file } = await staged();
         const { path: claimed } = await claim(file, dirs);
         expect(claimed).toBe(path.join(dirs.host, "orders", "part-0.parquet"));
         expect(fs.readFileSync(claimed, "utf8")).toBe("parquet");
         expect(fs.existsSync(file)).toBe(false);
         expect(modeOf(path.dirname(claimed))).toBe(0o700);
      });

      it("refuses a symlink, even one to a real file", async () => {
         const { dirs } = await staged();
         const real = path.join(scratch, "real-object");
         fs.writeFileSync(real, "x");
         const link = path.join(dirs.out, "link.parquet");
         fs.symlinkSync(real, link);
         await expect(claim(link, dirs)).rejects.toBeInstanceOf(
            StagedObjectError,
         );
         expect(fs.existsSync(real)).toBe(true);
      });

      it("refuses a file swapped for a symlink before the claim", async () => {
         const { dirs, file } = await staged();
         const secret = path.join(scratch, "swap-target");
         fs.writeFileSync(secret, "SEKRET");
         fs.rmSync(file);
         fs.symlinkSync(secret, file);
         await expect(claim(file, dirs)).rejects.toMatchObject({
            code: "ingest-path-outside-staging",
         });
         expect(fs.existsSync(path.join(dirs.host, "orders"))).toBe(false);
      });

      it("refuses a directory that is a symlink on the way", async () => {
         const { dirs } = await staged();
         const outside = fs.mkdtempSync(path.join(scratch, "outside-"));
         fs.writeFileSync(path.join(outside, "stolen.parquet"), "x");
         fs.symlinkSync(outside, path.join(dirs.out, "linked"));
         await expect(
            claim(path.join(dirs.out, "linked", "stolen.parquet"), dirs),
         ).rejects.toBeInstanceOf(StagedObjectError);
         expect(fs.existsSync(path.join(outside, "stolen.parquet"))).toBe(true);
      });

      // The message too: another check could refuse the same path for another reason.
      const OUTSIDE = {
         message: "A staged object lies outside its out directory",
         code: "ingest-path-outside-staging",
      };
      it("collects only from out/: an object in dlt/ or beside it in the run's staging is refused and left", async () => {
         const { dirs } = await staged();
         for (const where of [
            path.join(dirs.staging, "dlt", "x.parquet"),
            path.join(dirs.staging, "x.parquet"),
         ]) {
            fs.writeFileSync(where, "x");
            await expect(claim(where, dirs)).rejects.toMatchObject(OUTSIDE);
            expect(fs.existsSync(where)).toBe(true);
         }
         expect(fs.existsSync(path.join(dirs.host, "x.parquet"))).toBe(false);
      });

      it("refuses paths outside the run's staging: elsewhere, a .. path, the directory itself, a sibling run", async () => {
         const { dirs } = await staged();
         const other = await createRunDirs("run-2");
         const elsewhere = path.join(scratch, "elsewhere.parquet");
         fs.writeFileSync(elsewhere, "x");
         fs.writeFileSync(path.join(other.out, "o.parquet"), "x");
         for (const object of [
            elsewhere,
            path.join(dirs.out, "..", "elsewhere.parquet"),
            [
               dirs.out,
               "orders/../../..",
               path.relative(path.dirname(dirs.staging), other.out),
               "o.parquet",
            ].join("/"),
            dirs.out,
            dirs.staging,
            path.join(other.out, "o.parquet"),
            `${dirs.out}-evil/x.parquet`,
         ]) {
            await expect(claim(object, dirs)).rejects.toMatchObject(OUTSIDE);
         }
         expect(fs.existsSync(elsewhere)).toBe(true);
         expect(fs.existsSync(path.join(other.out, "o.parquet"))).toBe(true);
      });

      it("refuses a FIFO without blocking", async () => {
         const { dirs } = await staged();
         const fifo = path.join(dirs.out, "pipe.parquet");
         execFileSync("mkfifo", [fifo]);
         await expect(claim(fifo, dirs)).rejects.toBeInstanceOf(
            StagedObjectError,
         );
         expect(fs.existsSync(fifo)).toBe(true);
      });

      for (const [how, options] of [
         ["moves", {}],
         ["copies", { hostUid: (process.getuid?.() ?? 0) + 1 }],
      ] as const) {
         describe(`where it ${how}`, () => {
            it("refuses a file with another name, which may be one of the host's own, and leaves nothing in host", async () => {
               const { dirs, file } = await staged();
               const alias = path.join(dirs.out, "alias.parquet");
               fs.linkSync(file, alias);
               await expect(claim(file, dirs, options)).rejects.toMatchObject({
                  message: "A staged object has other links",
                  code: "ingest-path-outside-staging",
               });
               expect(fs.readdirSync(dirs.host)).toEqual([]);
               expect(fs.readFileSync(file, "utf8")).toBe("parquet");
               expect(fs.existsSync(alias)).toBe(true);
            });

            it("refuses a directory swapped in after the check, and a later claim beneath its name stays in host", async () => {
               const { dirs, file } = await staged();
               const outside = fs.mkdtempSync(path.join(scratch, "outside-"));
               after("lstat", "part-0.parquet", () => {
                  fs.unlinkSync(file);
                  fs.mkdirSync(file);
                  fs.symlinkSync(outside, path.join(file, "link"));
               });
               await expect(claim(file, dirs, options)).rejects.toBeInstanceOf(
                  StagedObjectError,
               );
               expect(fs.readdirSync(path.join(dirs.host, "orders"))).toEqual(
                  [],
               );

               fs.rmSync(file, { recursive: true, force: true });
               const beneath = path.join(file, "link", "x.parquet");
               fs.mkdirSync(path.dirname(beneath), { recursive: true });
               fs.writeFileSync(beneath, "later");
               const { path: claimed } = await claim(beneath, dirs, options);
               expect(fs.realpathSync(claimed)).toStartWith(
                  fs.realpathSync(dirs.host),
               );
               expect(fs.readdirSync(outside)).toEqual([]);
            });

            it("refuses a file swapped after the check for a link to that same file", async () => {
               const { dirs, file } = await staged();
               const real = path.join(dirs.out, "real");
               after("lstat", "part-0.parquet", () => {
                  fs.renameSync(file, real);
                  fs.symlinkSync(real, file);
               });
               await expect(claim(file, dirs, options)).rejects.toMatchObject({
                  message: "A staged object is a symbolic link",
               });
               expect(fs.readdirSync(path.join(dirs.host, "orders"))).toEqual(
                  [],
               );
            });

            it("does not wait on a FIFO swapped in after the check", async () => {
               const { dirs, file } = await staged();
               after("lstat", "part-0.parquet", () => {
                  fs.unlinkSync(file);
                  execFileSync("mkfifo", [file]);
               });
               // A writer frees an open that does wait, so a failure ends the test and does not hang the process.
               hooks.push(() => {
                  for (const at of [
                     file,
                     path.join(dirs.host, "orders", "part-0.parquet"),
                  ]) {
                     if (!fs.existsSync(at)) continue;
                     fs.closeSync(
                        fs.openSync(
                           at,
                           fs.constants.O_RDWR | fs.constants.O_NONBLOCK,
                        ),
                     );
                  }
               });
               await expect(claim(file, dirs, options)).rejects.toMatchObject({
                  message: "A staged object is not a regular file",
               });
            }, 5_000);

            it("refuses a path through a link above the last directory", async () => {
               const { dirs } = await staged();
               const outside = fs.mkdtempSync(path.join(scratch, "outside-"));
               const theirs = path.join(outside, "sub", "x.parquet");
               fs.mkdirSync(path.dirname(theirs));
               fs.writeFileSync(theirs, "x");
               fs.symlinkSync(outside, path.join(dirs.out, "linked"));
               await expect(
                  claim(
                     path.join(dirs.out, "linked", "sub", "x.parquet"),
                     dirs,
                     options,
                  ),
               ).rejects.toMatchObject({
                  message: "A staged object cannot be reached",
               });
               expect(fs.existsSync(theirs)).toBe(true);
            });

            // Elsewhere only Publisher's own user runs a child, and a path is read as it is.
            it.skipIf(process.platform !== "linux")(
               "takes the file from the directory it opened, not from a link swapped in for that directory",
               async () => {
                  const { dirs, file } = await staged();
                  const outside = fs.mkdtempSync(
                     path.join(scratch, "outside-"),
                  );
                  const theirs = path.join(outside, path.basename(file));
                  fs.writeFileSync(theirs, "secret!");
                  const orders = path.dirname(file);
                  after("open", "/orders", () => {
                     fs.renameSync(orders, `${orders}-old`);
                     fs.symlinkSync(outside, orders);
                  });
                  const { path: claimed } = await claim(file, dirs, options);
                  expect(fs.readFileSync(claimed, "utf8")).toBe("parquet");
                  expect(fs.readFileSync(theirs, "utf8")).toBe("secret!");
               },
            );

            it("closes a file it opened but could not check", async () => {
               const { dirs, file } = await staged();
               let closed = false;
               after("open", "part-0.parquet", (handle) => {
                  const close = handle.close.bind(handle);
                  handle.close = async () => {
                     closed = true;
                     await close();
                  };
                  handle.stat = (() =>
                     Promise.reject(
                        Object.assign(new Error("EIO"), { code: "EIO" }),
                     )) as never;
               });
               await expect(claim(file, dirs, options)).rejects.toMatchObject({
                  code: "ingest-staging-unreadable",
               });
               expect(closed).toBe(true);
            });
         });
      }

      it("refuses a file given another name between the check and the move, and clears the claim", async () => {
         const { dirs, file } = await staged();
         const alias = path.join(dirs.out, "alias.parquet");
         after("lstat", "part-0.parquet", () => fs.linkSync(file, alias));
         await expect(claim(file, dirs)).rejects.toMatchObject({
            message: "A staged object has other links",
         });
         expect(fs.readdirSync(path.join(dirs.host, "orders"))).toEqual([]);
         // The child's other name is left where it is.
         expect(fs.existsSync(alias)).toBe(true);
      });

      it.each([
         [
            "it can be",
            (_run: string, locked: string) => fs.chmodSync(locked, 0o700),
         ],
         [
            "someone removes the run directory",
            (run: string, locked: string) => {
               fs.chmodSync(locked, 0o700);
               fs.rmSync(run, { recursive: true });
            },
         ],
      ])(
         "ends the run and closes the work directory when what a refused claim moved cannot be removed, until %s",
         async (_until, recover) => {
            const { dirs, file } = await staged();
            const next = path.join(dirs.out, "next.parquet");
            fs.writeFileSync(next, "x");
            // The host makes its own `orders` only once it has checked the object.
            after("mkdir", "/orders", () => {
               fs.unlinkSync(file);
               fs.mkdirSync(path.join(file, "CHILD-locked"), {
                  recursive: true,
               });
               fs.writeFileSync(path.join(file, "CHILD-locked", "f"), "x");
               fs.chmodSync(path.join(file, "CHILD-locked"), 0o500);
            });
            const logged = await warnings(async () => {
               await expect(
                  claimStagedObjects([file, next], dirs, 1 << 30),
               ).rejects.toMatchObject({
                  constructor: WorkDirUnsafeError,
                  code: "ingest-staging-unreadable",
               });
            });
            expect(logged).toEqual([
               { code: "EACCES", entry: path.basename(dirs.host) },
            ]);
            // The run stopped: it claimed nothing after it.
            expect(fs.readdirSync(dirs.host)).toEqual(["orders"]);
            await expect(reopenWorkDir()).rejects.toBeInstanceOf(
               WorkDirUnsafeError,
            );
            const moved = path.join(dirs.host, "orders", "part-0.parquet");
            recover(dirs.host, path.join(moved, "CHILD-locked"));
            await reopenWorkDir();
            expect(fs.existsSync(moved)).toBe(false);
         },
      );

      it("refuses a file swapped for a link between the check and the move, and removes what it moved", async () => {
         const { dirs, file } = await staged();
         const outside = path.join(scratch, "outside-object");
         fs.writeFileSync(outside, "secret");
         const original = fsp.rename.bind(fsp);
         const rename = spyOn(fsp, "rename").mockImplementation(
            async (from, to) => {
               fs.unlinkSync(String(from));
               fs.symlinkSync(outside, String(from));
               return original(from, to);
            },
         );
         try {
            await expect(claim(file, dirs)).rejects.toMatchObject({
               code: "ingest-path-outside-staging",
            });
         } finally {
            rename.mockRestore();
         }
         expect(
            fs.existsSync(path.join(dirs.host, "orders", "part-0.parquet")),
         ).toBe(false);
         expect(fs.readFileSync(outside, "utf8")).toBe("secret");
      });

      it("checks what it moved, not what it measured: another file, a file that changed size, or one past the bytes left is refused and removed", async () => {
         const real = fsp.rename.bind(fsp);
         const swap = (from: string, bytes: number) => {
            const next = `${from}.next`;
            fs.writeFileSync(next, Buffer.alloc(bytes, 1));
            fs.renameSync(next, from);
         };
         for (const [change, maxBytes, code] of [
            [
               (from: string) => swap(from, 7),
               undefined,
               "ingest-path-outside-staging",
            ],
            [
               (from: string) => fs.appendFileSync(from, "more"),
               undefined,
               "ingest-path-outside-staging",
            ],
            [
               (from: string) => fs.appendFileSync(from, Buffer.alloc(1 << 20)),
               64 * 1024,
               "ingest-staging-full",
            ],
         ] as const) {
            const { dirs, file } = await staged("parquet");
            const rename = spyOn(fsp, "rename").mockImplementation(
               async (from, to) => {
                  change(String(from));
                  return real(from, to);
               },
            );
            try {
               await expect(
                  claim(file, dirs, { maxBytes: maxBytes ?? 1 << 30 }),
               ).rejects.toMatchObject({ code });
            } finally {
               rename.mockRestore();
            }
            expect(fs.readdirSync(path.join(dirs.host, "orders"))).toEqual([]);
         }
      });

      it("fails a path it cannot open ingest-staging-unreadable, with the host's own text", async () => {
         const { dirs, file } = await staged();
         const closed = path.join(dirs.out, "CHILD-closed");
         fs.mkdirSync(closed);
         fs.writeFileSync(path.join(closed, "part.parquet"), "x");
         fs.chmodSync(closed, 0);
         const unreadable = path.join(dirs.out, "CHILD-unreadable.parquet");
         fs.writeFileSync(unreadable, "x", { mode: 0 });
         try {
            for (const object of [
               path.join(closed, "part.parquet"),
               unreadable,
               path.join(dirs.out, "CHILD-nul\0.parquet"),
               path.join(dirs.out, `CHILD-${"n".repeat(300)}.parquet`),
               path.join(dirs.out, "CHILD-gone", "part.parquet"),
            ]) {
               const error = await claim(object, dirs).catch(
                  (thrown: unknown) => thrown,
               );
               expect(error).toBeInstanceOf(StagedObjectError);
               expect(error).toMatchObject({
                  code: "ingest-staging-unreadable",
               });
               expect(String(error)).not.toContain("CHILD");
            }
            const refused = Object.assign(new Error(`EPERM: ${file}`), {
               code: "EPERM",
            });
            const rename = spyOn(fsp, "rename").mockRejectedValueOnce(refused);
            try {
               const error = await claim(file, dirs).catch(
                  (thrown: unknown) => thrown,
               );
               expect(error).toMatchObject({
                  code: "ingest-staging-unreadable",
               });
               expect(String(error)).not.toContain(file);
            } finally {
               rename.mockRestore();
            }
         } finally {
            fs.chmodSync(closed, 0o700);
         }
         expect(fs.readdirSync(dirs.host)).not.toContain(
            "CHILD-unreadable.parquet",
         );
      });

      it("maps a rename across filesystems to ingest-child-unavailable and logs the cause", async () => {
         const { dirs, file } = await staged();
         const rename = spyOn(fsp, "rename").mockRejectedValueOnce(
            Object.assign(new Error("cross-device"), { code: "EXDEV" }),
         );
         const warn = spyOn(logger, "warn");
         try {
            await expect(claim(file, dirs)).rejects.toMatchObject({
               code: "ingest-child-unavailable",
            });
            expect(
               (warn.mock.calls as unknown[][]).some(([, meta]) =>
                  JSON.stringify(meta).includes("EXDEV"),
               ),
            ).toBe(true);
         } finally {
            rename.mockRestore();
            warn.mockRestore();
         }
      });

      describe("when the child runs as another user than the host", () => {
         // A spec cannot chown, so the host's uid is told to be someone else's.
         const other = () => ({ hostUid: (process.getuid?.() ?? 0) + 1 });

         it("copies the bytes into the host's directory and removes the original", async () => {
            const content = "x".repeat(3 * 1024 * 1024 + 5);
            const { dirs, file } = await staged(content);
            const before = fs.statSync(file);
            const { path: claimed } = await claim(file, dirs, other());
            const after = fs.statSync(claimed);
            expect(after.ino === before.ino && after.dev === before.dev).toBe(
               false,
            );
            expect(after.nlink).toBe(1);
            expect(modeOf(claimed)).toBe(0o600);
            expect(fs.readFileSync(claimed, "utf8")).toBe(content);
            expect(fs.existsSync(file)).toBe(false);
         });

         it("copies every byte when a write takes only part of what it is given", async () => {
            const content = "y".repeat(2 * 1024 * 1024 + 7);
            const { dirs, file } = await staged(content);
            const open = fsp.open.bind(fsp);
            const opened = spyOn(fsp, "open").mockImplementation(
               async (target, flags, mode) => {
                  const handle = await open(target, flags, mode);
                  if (flags !== "wx") return handle;
                  const write = handle.write.bind(handle) as (
                     ...args: unknown[]
                  ) => Promise<{ bytesWritten: number }>;
                  // A disk that takes at most 1000 bytes of each call, as a short write does.
                  handle.write = ((
                     buffer: Buffer,
                     offset: number,
                     length: number,
                  ) => write(buffer, offset, Math.min(length, 1000))) as never;
                  return handle;
               },
            );
            try {
               const { path: claimed } = await claim(file, dirs, other());
               expect(fs.readFileSync(claimed, "utf8")).toBe(content);
            } finally {
               opened.mockRestore();
            }
         });

         it("refuses an object that grew past its measured size while it was copied, and leaves no partial copy", async () => {
            const { dirs, file } = await staged("parquet");
            const open = fsp.open.bind(fsp);
            const opened = spyOn(fsp, "open").mockImplementation(
               async (target, flags, mode) => {
                  // The child appends once the host has started the copy.
                  if (flags === "wx") fs.appendFileSync(file, "more bytes");
                  return open(target, flags, mode);
               },
            );
            try {
               await expect(claim(file, dirs, other())).rejects.toBeInstanceOf(
                  StagedObjectError,
               );
            } finally {
               opened.mockRestore();
            }
            expect(fs.existsSync(path.join(dirs.host, "orders"))).toBe(true);
            expect(
               fs.existsSync(path.join(dirs.host, "orders", "part-0.parquet")),
            ).toBe(false);
         });

         it("keeps what the host reads unchanged when the child writes through a descriptor it kept", async () => {
            const { dirs, file } = await staged("parquet");
            const kept = fs.openSync(file, "r+");
            try {
               const { path: claimed } = await claim(file, dirs, other());
               fs.writeSync(kept, "EVIL!!!", 0);
               fs.ftruncateSync(kept, 2);
               expect(fs.readFileSync(claimed, "utf8")).toBe("parquet");
            } finally {
               fs.closeSync(kept);
            }
         });

         it("refuses a symlink and an object already claimed, and leaves no partial copy", async () => {
            const { dirs, file } = await staged();
            const link = path.join(dirs.out, "link.parquet");
            fs.symlinkSync(file, link);
            await expect(claim(link, dirs, other())).rejects.toBeInstanceOf(
               StagedObjectError,
            );
            await claim(file, dirs, other());
            fs.writeFileSync(file, "again");
            await expect(claim(file, dirs, other())).rejects.toBeInstanceOf(
               StagedObjectError,
            );
            expect(
               fs.readFileSync(
                  path.join(dirs.host, "orders", "part-0.parquet"),
                  "utf8",
               ),
            ).toBe("parquet");
         });
      });

      it("moves, and makes no copy, when the child runs as the host's own user", async () => {
         const { dirs, file } = await staged();
         const before = fs.statSync(file);
         const { path: claimed } = await claim(file, dirs);
         const after = fs.statSync(claimed);
         expect(after.ino).toBe(before.ino);
         expect(after.dev).toBe(before.dev);
         expect(fs.existsSync(file)).toBe(false);
      });

      it("refuses a missing object, and one already claimed", async () => {
         const { dirs, file } = await staged();
         await expect(
            claim(path.join(dirs.out, "nope.parquet"), dirs),
         ).rejects.toMatchObject({ code: "ingest-staging-unreadable" });
         await claim(file, dirs);
         fs.writeFileSync(file, "again");
         await expect(claim(file, dirs)).rejects.toBeInstanceOf(
            StagedObjectError,
         );
      });
   });

   describe("claimStagedObject's names", () => {
      it("takes a name that starts with two dots, and refuses one DuckDB reads as a pattern", async () => {
         useWorkDir();
         const dirs = await createRunDirs("run-1");
         const put = (name: string) => {
            const file = path.join(dirs.out, name);
            fs.writeFileSync(file, "x");
            return file;
         };
         expect((await claim(put("..a"), dirs)).path).toBe(
            path.join(dirs.host, "..a"),
         );
         // A read of the claimed path would match this one too.
         put("a.parquet");
         for (const name of ["*.parquet", "?", "[a].parquet", "{a}"]) {
            await expect(claim(put(name), dirs), name).rejects.toMatchObject({
               code: "ingest-path-outside-staging",
            });
         }
         expect(fs.readdirSync(dirs.host)).toEqual(["..a"]);
      });
   });

   describe("claimStagedObjects", () => {
      const BOUND = 1 << 20;
      async function staged(...names: string[]) {
         useWorkDir();
         const dirs = await createRunDirs("run-1");
         const files = names.map((name) => path.join(dirs.out, name));
         for (const file of files) fs.writeFileSync(file, "parquet");
         return { dirs, files };
      }

      it("answers the host's path of each object, in order", async () => {
         const { dirs, files } = await staged("b.parquet", "a.parquet");
         expect(await claimStagedObjects(files, dirs, BOUND)).toEqual([
            path.join(dirs.host, "b.parquet"),
            path.join(dirs.host, "a.parquet"),
         ]);
      });

      it("takes none of a run past its bound: a file the child did not name counts, and what the host already holds", async () => {
         for (const where of ["out", "staging", "host"] as const) {
            const { dirs, files } = await staged("a.parquet");
            // Sparse, so it counts at its full length and fills no disk.
            const big = path.join(dirs[where], "big");
            fs.writeFileSync(big, "");
            fs.truncateSync(big, BOUND);
            await expect(
               claimStagedObjects(files, dirs, BOUND),
               where,
            ).rejects.toMatchObject({ code: "ingest-staging-full" });
            expect(fs.existsSync(files[0])).toBe(true);
            fs.rmSync(big);
            expect(await claimStagedObjects(files, dirs, BOUND)).toHaveLength(
               1,
            );
            restore();
         }
      });

      it("copies no more than is left: a file the child grows after the walk is refused at its claim", async () => {
         const { dirs, files } = await staged("a.parquet", "b.parquet");
         const rename = fsp.rename;
         const during = spyOn(fsp, "rename").mockImplementationOnce(
            async (from, to) => {
               // Within the bound by itself, past it beside the first.
               fs.truncateSync(files[1], BOUND);
               await rename(from, to);
            },
         );
         try {
            await expect(
               claimStagedObjects(files, dirs, BOUND),
            ).rejects.toMatchObject({ code: "ingest-staging-full" });
         } finally {
            during.mockRestore();
         }
         expect(fs.readdirSync(dirs.host)).toEqual(["a.parquet"]);
      });

      it("holds a range that staged nothing to the bound too", async () => {
         const { dirs } = await staged("a.parquet");
         await expect(claimStagedObjects([], dirs, 1)).rejects.toMatchObject({
            code: "ingest-staging-full",
         });
      });

      it("fails a tree too deep to sum as one past its bound", async () => {
         const { dirs } = await staged();
         fs.mkdirSync(path.join(dirs.out, ...Array(40).fill("d")), {
            recursive: true,
         });
         await expect(
            claimStagedObjects([], dirs, BOUND),
         ).rejects.toMatchObject({ code: "ingest-staging-full" });
      });

      it("refuses a staging directory the child swapped for a link", async () => {
         const { dirs, files } = await staged("a.parquet");
         fs.renameSync(dirs.staging, `${dirs.staging}-old`);
         fs.symlinkSync(`${dirs.staging}-old`, dirs.staging);
         await expect(
            claimStagedObjects(files, dirs, BOUND),
         ).rejects.toMatchObject({ code: "ingest-path-outside-staging" });
      });
   });

   it("defaults dlt.workDir under the server root's publisher_data, as main_server resolves root", () => {
      restore = installSettings({}).restore;
      expect(settings.get("dlt.workDir")).toBe(
         path.join(path.resolve("."), "publisher_data", ".dlt"),
      );
      restore();
      restore = installSettings({ argv: ["--root", "elsewhere"] }).restore;
      expect(settings.get("dlt.workDir")).toBe(
         path.resolve("elsewhere", "publisher_data", ".dlt"),
      );
   });

   describe("prepareWorkDir at startup", () => {
      // The shape createRunDirs gives a run's directory: <run>-0-<pid>-<16 hex>.
      const leafFor = (pid: number) => `run-0-${pid}-0123456789abcdef`;
      // A process that has exited: its pid is free, so an earlier server's directory names it.
      const DEAD = spawnSync(process.execPath, ["-e", ""]).pid!;
      const LEAF = leafFor(DEAD);
      const LIVE = leafFor(process.ppid);
      const longAgo = new Date(Date.now() - process.uptime() * 1000 - 60_000);
      /** Makes this process's own run directories look like an earlier process's: older than it. */
      const fromEarlierProcess = (...dirs: string[]) => {
         for (const dir of dirs) fs.utimesSync(dir, longAgo, longAgo);
      };
      it("without dlt.command makes no work directory, and sweeps one a server with it set left", async () => {
         const root = useWorkDir();
         await prepare();
         expect(fs.existsSync(root)).toBe(false);
         await reopenWorkDir();
         const dirs = await createRunDirs("old-run");
         fs.writeFileSync(path.join(dirs.out, "rows.parquet"), "data");
         fromEarlierProcess(dirs.staging, dirs.host);
         await prepare();
         for (const subtree of ["staging", "host"]) {
            expect(fs.readdirSync(path.join(root, subtree))).toEqual([]);
         }
      });

      it("runs no child before it is called", async () => {
         const fresh = (await import(
            `./work_dir?unprepared=${Date.now()}`
         )) as { reopenWorkDir: typeof reopenWorkDir };
         await expect(fresh.reopenWorkDir()).rejects.toMatchObject({
            code: "ingest-staging-unreadable",
         });
      });

      it("removes nothing and runs no child until the server holds its store, and never when another server holds it", async () => {
         const root = useWorkDir({ command: ["uv"] });
         await prepare();
         const left = [
            path.join(root, "staging", LEAF),
            path.join(root, "host", LEAF),
         ];
         for (const held of [false, true]) {
            for (const dir of left) fs.mkdirSync(dir);
            const store = Promise.withResolvers<boolean>();
            const prepared = prepareWorkDir(store.promise);
            await expect(reopenWorkDir()).rejects.toMatchObject({
               code: "ingest-staging-unreadable",
            });
            expect(left.map((dir) => fs.existsSync(dir))).toEqual([true, true]);
            store.resolve(held);
            await prepared;
            expect(left.map((dir) => fs.existsSync(dir))).toEqual([
               !held,
               !held,
            ]);
            if (held) await reopenWorkDir();
            else {
               await expect(reopenWorkDir()).rejects.toMatchObject({
                  code: "ingest-staging-unreadable",
               });
               for (const dir of left) fs.rmdirSync(dir);
            }
         }
      });

      it("makes the subtrees and sweeps what an earlier process left in both", async () => {
         const root = useWorkDir({ command: ["uv"] });
         await prepare();
         expect(modeOf(path.join(root, "staging"))).toBe(0o3770);
         expect(modeOf(path.join(root, "host"))).toBe(0o700);
         const dirs = await createRunDirs("old-run");
         fs.writeFileSync(path.join(dirs.staging, "x.parquet"), "data");
         fromEarlierProcess(dirs.staging, dirs.host);
         await prepare();
         for (const subtree of ["staging", "host"]) {
            expect(fs.readdirSync(path.join(root, subtree))).toEqual([]);
         }
      });

      it("leaves the run directories of a live process, whichever subtree, and sweeps those of one that has exited", async () => {
         const root = useWorkDir({ command: ["uv"] });
         await prepare();
         for (const subtree of ["staging", "host"]) {
            fs.mkdirSync(path.join(root, subtree, LIVE));
            fs.writeFileSync(path.join(root, subtree, LIVE, "mid-run"), "x");
            fs.mkdirSync(path.join(root, subtree, LEAF));
         }
         fs.mkdirSync(path.join(root, "staging", "stray"));
         // A second server starting on this root while the first is running.
         await prepare();
         for (const subtree of ["staging", "host"]) {
            expect(
               fs.readFileSync(
                  path.join(root, subtree, LIVE, "mid-run"),
                  "utf8",
               ),
            ).toBe("x");
            expect(fs.existsSync(path.join(root, subtree, LEAF))).toBe(false);
         }
         expect(fs.existsSync(path.join(root, "staging", "stray"))).toBe(false);
      });

      it("sweeps a directory of another user's that has a live process's name", async () => {
         const root = useWorkDir({ command: ["uv"] });
         await prepare();
         const forged = path.join(root, "staging", LIVE);
         fs.mkdirSync(forged);
         const lstat = fsp.lstat.bind(fsp);
         // A spec cannot chown.
         const foreign = spyOn(fsp, "lstat").mockImplementation((async (
            target: string,
         ) => {
            const stat = await lstat(target);
            if (String(target).endsWith(LIVE)) {
               stat.uid = (process.getuid?.() ?? 0) + 1;
            }
            return stat;
         }) as never);
         try {
            await prepare();
         } finally {
            foreign.mockRestore();
         }
         expect(fs.existsSync(forged)).toBe(false);
      });

      it("names in the log a run directory it could not remove, and never a name the child chose", async () => {
         const root = useWorkDir({ command: ["uv"] });
         await prepare();
         const stuck = [LEAF, "CHILD-made"].map((name) =>
            path.join(root, "staging", name, "locked"),
         );
         for (const dir of stuck) {
            fs.mkdirSync(dir, { recursive: true });
            fs.writeFileSync(path.join(dir, "f"), "x");
            fs.chmodSync(dir, 0o500);
         }
         const logged = await warnings(prepare);
         for (const dir of stuck) fs.chmodSync(dir, 0o700);
         expect(logged).toContainEqual({
            code: "EACCES",
            subtree: "staging",
            entry: LEAF,
         });
         expect(logged).toContainEqual({ code: "EACCES", subtree: "staging" });
         expect(JSON.stringify(logged)).not.toContain("CHILD");
      });

      it("takes a directory named for its own pid only if it is older than this process: a restarted container reuses its pids", async () => {
         const root = useWorkDir({ command: ["uv"] });
         await prepare();
         const fresh = await createRunDirs("fresh");
         const old = await createRunDirs("old");
         fromEarlierProcess(old.staging, old.host);
         await prepare();
         expect(fs.existsSync(fresh.staging)).toBe(true);
         expect(fs.existsSync(fresh.host)).toBe(true);
         expect(fs.existsSync(old.staging)).toBe(false);
         expect(fs.existsSync(old.host)).toBe(false);
         expect(fs.readdirSync(path.join(root, "staging"))).toEqual([
            path.basename(fresh.staging),
         ]);
      });

      it("leaves an entry in the staging root that Publisher cannot remove and the child owns to the supervisor, and stays clean; one it owns still closes the work directory", async () => {
         const root = useWorkDir({ command: ["uv"] });
         await prepare();
         const theirs = path.join(root, "staging", "child-made");
         fs.writeFileSync(theirs, "x");
         const denied = () =>
            Object.assign(new Error("denied"), { code: "EPERM" });
         const real = {
            unlink: fsp.unlink.bind(fsp),
            lstat: fsp.lstat.bind(fsp),
         };
         const unlink = spyOn(fsp, "unlink").mockImplementation(
            async (target) => {
               if (String(target).endsWith("child-made")) throw denied();
               return real.unlink(target);
            },
         );
         const foreign = spyOn(fsp, "lstat").mockImplementation((async (
            target: string,
         ) => {
            const stat = await real.lstat(target);
            return String(target).endsWith("child-made")
               ? Object.assign(
                    Object.create(Object.getPrototypeOf(stat)),
                    stat,
                    {
                       uid: (process.getuid?.() ?? 0) + 1,
                    },
                 )
               : stat;
         }) as never);
         try {
            await prepare();
            await reopenWorkDir();
            // The same refusal on an entry Publisher owns is a fault.
            foreign.mockRestore();
            await prepare();
            await expect(reopenWorkDir()).rejects.toBeInstanceOf(
               WorkDirUnsafeError,
            );
         } finally {
            foreign.mockRestore();
            unlink.mockRestore();
         }
      });

      it("sweeps a crashed run's deep tree", async () => {
         const root = useWorkDir({ command: ["uv"] });
         await prepare();
         let at = path.join(root, "staging", LEAF);
         fs.mkdirSync(at);
         for (let level = 0; level < 30; level += 1) {
            at = path.join(at, `d${level}`);
            fs.mkdirSync(at);
         }
         await prepare();
         expect(fs.readdirSync(path.join(root, "staging"))).toEqual([]);
      });

      it("sweeps a symlink named like a run directory without touching its target", async () => {
         const root = useWorkDir({ command: ["uv"] });
         await prepare();
         const outside = fs.mkdtempSync(path.join(scratch, "outside-"));
         fs.writeFileSync(path.join(outside, "precious"), "keep");
         fs.symlinkSync(outside, path.join(root, "staging", LEAF));
         await prepare();
         expect(fs.readdirSync(path.join(root, "staging"))).toEqual([]);
         expect(fs.existsSync(path.join(outside, "precious"))).toBe(true);
      });

      it("removes only the names a run makes from host: an entry of another shape is left in place and logged, and children still run", async () => {
         const root = useWorkDir({ command: ["uv"] });
         await prepare();
         const dirs = await createRunDirs("old-run");
         fromEarlierProcess(dirs.staging, dirs.host);
         fs.writeFileSync(path.join(root, "host", "tool.py"), "keep");
         const warn = spyOn(logger, "warn");
         try {
            await prepare();
            expect(
               (warn.mock.calls as unknown[][])
                  .filter(([message]) =>
                     String(message).includes("not a run directory"),
                  )
                  .map(([, meta]) => meta),
            ).toEqual([{ subtree: "host", entry: "tool.py" }]);
         } finally {
            warn.mockRestore();
         }
         expect(
            fs.readFileSync(path.join(root, "host", "tool.py"), "utf8"),
         ).toBe("keep");
         // What is a run's own is removed all the same.
         expect(fs.existsSync(dirs.staging)).toBe(false);
         await reopenWorkDir();
      });

      it("sweeps staging whole: what a child left there under the shared umask is removed, and startup stays clean", async () => {
         const root = useWorkDir({ command: ["uv"] });
         await prepare();
         fs.writeFileSync(path.join(root, "staging", "tool.py"), "stray");
         fs.mkdirSync(path.join(root, "staging", "not-a-run-leaf"));
         await prepare();
         expect(fs.readdirSync(path.join(root, "staging"))).toEqual([]);
         const dirs = await createRunDirs("run-2");
         expect(fs.existsSync(dirs.staging)).toBe(true);
      });

      it("leaves a name that only looks like part of a run directory: no pid, a wrong hex length or case, no group number", async () => {
         const root = useWorkDir({ command: ["uv"] });
         await prepare();
         const names = [
            "run-0-0123456789abcdef",
            `run-0-${DEAD}-0123456789abcde`,
            `run-0-${DEAD}-0123456789ABCDEF`,
            `run-x-${DEAD}-0123456789abcdef`,
            `${LEAF}.bak`,
         ];
         for (const name of names) {
            fs.mkdirSync(path.join(root, "host", name));
            await prepare();
            expect(fs.existsSync(path.join(root, "host", name))).toBe(true);
            fs.rmdirSync(path.join(root, "host", name));
         }
      });

      it("logs and leaves the server up when a subtree is unsafe, sweeping nothing", async () => {
         const root = useWorkDir({ command: ["uv"] });
         const run = path.join(root, "host", LEAF);
         fs.mkdirSync(run, { recursive: true });
         fs.chmodSync(root, 0o755);
         fs.mkdirSync(path.join(root, "staging"));
         fs.writeFileSync(path.join(root, "staging", "left"), "x");
         fs.chmodSync(path.join(root, "host"), 0o770);
         fs.chmodSync(path.join(root, "staging"), 0o3770);
         await prepare();
         expect(fs.existsSync(run)).toBe(true);
         expect(fs.existsSync(path.join(root, "staging", "left"))).toBe(true);
      });

      it("refuses for good, not to be retried, a work directory that cannot be made", async () => {
         const file = path.join(scratch, "a-file");
         fs.writeFileSync(file, "x");
         restore = installSettings({
            argv: dltFlags({ command: ["uv"], workDir: path.join(file, "w") }),
         }).restore;
         await prepare();
         await expect(reopenWorkDir()).rejects.toMatchObject({
            code: "ingest-child-unavailable",
         });
      });

      it("holds every child while the directories cannot be prepared, and none once the fault is fixed", async () => {
         const root = useWorkDir({ command: ["uv"] });
         fs.mkdirSync(path.join(root, "host"), { recursive: true });
         fs.chmodSync(root, 0o755);
         fs.chmodSync(path.join(root, "host"), 0o770);
         await prepare();
         await expect(reopenWorkDir()).rejects.toMatchObject({
            code: "ingest-child-unavailable",
         });
         fs.chmodSync(path.join(root, "host"), 0o700);
         await reopenWorkDir();
      });
   });
});
