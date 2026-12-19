// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import { execFileSync } from "child_process";
import crypto from "crypto";
import fs from "fs";
import fsp from "fs/promises";
import os from "os";
import path from "path";
import { logger } from "../../logger";
import { operatorOwned } from "../../test_helpers/operator_owned";
import { installSettings, syncFlags } from "../../test_helpers/settings_env";
import { SOURCE_UNAVAILABLE_MESSAGES } from "./child_protocol";
import {
   chmodDirectory,
   claimStagedObject,
   copySources,
   createRunDirs,
   directoryBytes,
   emptyStaging,
   prepareWorkDir,
   removeRunDirs,
   resolveSourceFile,
   SourcesTooLargeError,
   SourceUnavailableError,
   StagedObjectError,
   StagingTreeTooLargeError,
   stagedBytes,
   WorkDirUnsafeError,
} from "./work_dir";

let scratch: string;
let restore: () => void = () => undefined;

beforeAll(() => {
   scratch = fs.mkdtempSync(path.join(os.tmpdir(), "ingest-work-"));
});
afterEach(async () => {
   restore();
   // A test that failed a cleanup closed the work directory for the process: a clean startup opens it.
   restore = installSettings({
      argv: syncFlags({
         command: ["uv"],
         workDir: path.join(scratch, "reopened"),
      }),
   }).restore;
   await prepareWorkDir();
   restore();
   restore = () => undefined;
});
afterAll(() => {
   fs.rmSync(scratch, { recursive: true, force: true });
});

describe("emptyStaging", () => {
   function made() {
      restore = installSettings({
         argv: syncFlags({
            workDir: path.join(scratch, `empty-${Date.now()}`),
         }),
      }).restore;
      return createRunDirs("run-1", ["stripe"]).then(([dirs]) => dirs);
   }
   const nest = (dir: string, levels: number) => {
      let at = dir;
      for (let level = 0; level < levels; level += 1) {
         at = path.join(at, `d${level}`);
         fs.mkdirSync(at);
      }
   };

   it("empties everything the child left in staging, makes dlt/ and out/ again, and touches neither sources nor host", async () => {
      const dirs = await made();
      fs.writeFileSync(path.join(dirs.out, "a.parquet"), "x");
      fs.mkdirSync(path.join(dirs.staging, "dlt", "pipelines"));
      fs.writeFileSync(path.join(dirs.staging, "stray"), "y");
      fs.writeFileSync(path.join(dirs.host, "g"), "y");
      fs.writeFileSync(path.join(dirs.sources, "s.py"), "z");
      const before = fs.statSync(dirs.staging).ino;
      await emptyStaging(dirs);
      expect(fs.readdirSync(dirs.staging).sort()).toEqual(["dlt", "out"]);
      expect(fs.readdirSync(dirs.out)).toEqual([]);
      expect(fs.readdirSync(path.join(dirs.staging, "dlt"))).toEqual([]);
      expect(fs.statSync(dirs.staging).ino).toBe(before);
      expect(fs.statSync(dirs.out).mode & 0o7777).toBe(0o2770);
      expect(fs.readdirSync(dirs.host)).toEqual(["g"]);
      expect(fs.readdirSync(dirs.sources)).toEqual(["s.py"]);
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

   it("fails closed when staging cannot be emptied: the error is ingest-child-unavailable and no later run gets directories", async () => {
      const dirs = await made();
      nest(dirs.out, 40);
      await expect(emptyStaging(dirs)).rejects.toMatchObject({
         code: "ingest-child-unavailable",
      });
      await expect(createRunDirs("run-2", ["stripe"])).rejects.toBeInstanceOf(
         WorkDirUnsafeError,
      );
   });

   it("fails closed when a run's directories cannot be removed, and a clean sweep at the next startup lifts it", async () => {
      const dirs = await made();
      nest(dirs.staging, 40);
      await removeRunDirs(dirs);
      await expect(createRunDirs("run-2", ["stripe"])).rejects.toBeInstanceOf(
         WorkDirUnsafeError,
      );
      const root = path.dirname(path.dirname(dirs.staging));
      fs.rmSync(root, { recursive: true, force: true });
      restore();
      restore = installSettings({
         argv: syncFlags({ command: ["uv"], workDir: root }),
      }).restore;
      await prepareWorkDir();
      await expect(createRunDirs("run-3", ["stripe"])).resolves.toHaveLength(1);
   });

   it("fails closed when the startup sweep cannot clear a leftover", async () => {
      const root = path.join(scratch, `sweep-${Date.now()}`);
      restore = installSettings({
         argv: syncFlags({ command: ["uv"], workDir: root }),
      }).restore;
      await prepareWorkDir();
      nest(path.join(root, "staging"), 40);
      await prepareWorkDir();
      await expect(createRunDirs("run-1", ["stripe"])).rejects.toBeInstanceOf(
         WorkDirUnsafeError,
      );
   });
});

describe("directoryBytes", () => {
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

describe("stagedBytes", () => {
   it("sums what files occupy on disk, a sparse file by its blocks and not its length", async () => {
      const dir = fs.mkdtempSync(path.join(scratch, "staged-"));
      const full = path.join(dir, "full.parquet");
      const sparse = path.join(dir, "sparse.parquet");
      fs.writeFileSync(full, Buffer.alloc(256 * 1024, 1));
      fs.writeFileSync(sparse, "");
      fs.truncateSync(sparse, 64 * 1024 * 1024);
      const total = await stagedBytes([full, sparse]);
      expect(total).toBeGreaterThanOrEqual(256 * 1024);
      expect(total).toBeLessThan(8 * 1024 * 1024);
      expect(await stagedBytes([])).toBe(0);
      await expect(stagedBytes([path.join(dir, "gone")])).rejects.toThrow();
      const link = path.join(dir, "link.parquet");
      fs.symlinkSync(full, link);
      await expect(stagedBytes([link])).rejects.toBeInstanceOf(
         StagedObjectError,
      );
      const fifo = path.join(dir, "pipe.parquet");
      execFileSync("mkfifo", [fifo]);
      await expect(stagedBytes([fifo])).rejects.toThrow();
   });
});

describe("run directories", () => {
   function useWorkDir(extra: { command?: string[] } = {}): string {
      const root = path.join(
         scratch,
         `work-${Math.random().toString(36).slice(2)}`,
      );
      restore = installSettings({
         argv: syncFlags({ workDir: root, ...extra }),
      }).restore;
      return root;
   }
   const modeOf = (dir: string) => fs.statSync(dir).mode & 0o7777;
   const one = async (runId: string, name = "stripe") =>
      (await createRunDirs(runId, [name]))[0];
   /** A work directory whose subtrees already exist, as an init container leaves them. */
   function preparedRoot(
      sources: number,
      staging: number,
      host = 0o700,
   ): string {
      const root = useWorkDir();
      fs.mkdirSync(root, { recursive: true });
      fs.chmodSync(root, 0o755);
      for (const [name, mode] of [
         ["sources", sources],
         ["staging", staging],
         ["host", host],
      ] as const) {
         fs.mkdirSync(path.join(root, name), { recursive: true });
         fs.chmodSync(path.join(root, name), mode);
      }
      return root;
   }

   it("creates the missing subtrees (sources 2750, staging 3770, host 700) and one directory per (run, sync) in each", async () => {
      const root = useWorkDir();
      const [a, b] = await createRunDirs("run-1", ["stripe", "hubspot"]);
      expect(modeOf(path.join(root, "sources"))).toBe(0o2750);
      expect(modeOf(path.join(root, "staging"))).toBe(0o3770);
      expect(modeOf(path.join(root, "host"))).toBe(0o700);
      const leaf = path.basename(a.sources);
      expect(leaf).toMatch(/^run-1-stripe-[0-9a-f]{16}$/);
      expect(a.sources).toBe(path.join(root, "sources", leaf));
      expect(a.staging).toBe(path.join(root, "staging", leaf));
      expect(a.host).toBe(path.join(root, "host", leaf));
      expect(path.basename(b.staging)).toMatch(/^run-1-hubspot-[0-9a-f]{16}$/);
      expect(modeOf(a.sources)).toBe(0o2750);
      expect(modeOf(a.staging)).toBe(0o2770);
      expect(modeOf(a.host)).toBe(0o700);
      // The child's two directories are Publisher's, made exclusively: dlt's own files and what it stages.
      expect(a.out).toBe(path.join(a.staging, "out"));
      expect(fs.readdirSync(a.staging).sort()).toEqual(["dlt", "out"]);
      expect(modeOf(a.out)).toBe(0o2770);
      expect(modeOf(path.join(a.staging, "dlt"))).toBe(0o2770);
   });

   it("removes all three directories of a run, and leaves the other run's", async () => {
      useWorkDir();
      const a = await one("run-1");
      const b = await one("run-2");
      fs.writeFileSync(path.join(a.staging, "x.parquet"), "data");
      fs.mkdirSync(path.join(a.staging, "nested"));
      fs.writeFileSync(path.join(a.staging, "nested", "y.parquet"), "data");
      await removeRunDirs(a);
      for (const dir of [a.sources, a.staging, a.host]) {
         expect(fs.existsSync(dir)).toBe(false);
      }
      for (const dir of [b.sources, b.staging, b.host]) {
         expect(fs.existsSync(dir)).toBe(true);
      }
      // Removing what is gone is not an error.
      await removeRunDirs(a);
   });

   it("removes a tree 30 levels deep, and leaves one past 32 with a logged failure", async () => {
      useWorkDir();
      const nest = (dir: string, levels: number) => {
         let at = dir;
         for (let level = 0; level < levels; level += 1) {
            at = path.join(at, `d${level}`);
            fs.mkdirSync(at);
         }
         fs.writeFileSync(path.join(at, "leaf"), "x");
      };
      const shallow = await one("run-1");
      nest(shallow.staging, 30);
      await removeRunDirs(shallow);
      expect(fs.existsSync(shallow.staging)).toBe(false);

      const deep = await one("run-2");
      nest(deep.staging, 40);
      const warn = spyOn(logger, "warn");
      try {
         // Cleanup reports and does not throw.
         await removeRunDirs(deep);
         expect(
            (warn.mock.calls as unknown[][]).some(([message, meta]) =>
               JSON.stringify([message, meta]).includes("ETOODEEP"),
            ),
         ).toBe(true);
      } finally {
         warn.mockRestore();
      }
      expect(fs.existsSync(deep.staging)).toBe(true);
      // The other two directories of the run are still removed.
      expect(fs.existsSync(deep.sources) || fs.existsSync(deep.host)).toBe(
         false,
      );
   });

   it("removes a symlink in staging without following it", async () => {
      useWorkDir();
      const a = await one("run-1");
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
      const root = preparedRoot(0o2750, 0o3770);
      const dirs = await one("run-1");
      expect(path.dirname(dirs.sources)).toBe(path.join(root, "sources"));
      // Existing subtrees are checked, not changed.
      expect(modeOf(path.join(root, "sources"))).toBe(0o2750);
   });

   it("names each run's directories at random, so the same (run, sync) twice gives different paths and a pre-created predictable name blocks nothing", async () => {
      const root = preparedRoot(0o2750, 0o3770);
      fs.mkdirSync(path.join(root, "staging", "run-1-stripe"));
      fs.symlinkSync(root, path.join(root, "staging", "run-1-hubspot"));
      const first = await one("run-1");
      const second = await one("run-1");
      expect(second.staging).not.toBe(first.staging);
      await expect(one("run-1", "hubspot")).resolves.toBeDefined();
   });

   it("refuses a name that already exists, a symlink or a directory, and removes only what it made", async () => {
      const root = preparedRoot(0o2750, 0o3770);
      const outside = fs.mkdtempSync(path.join(scratch, "outside-"));
      const fixed = spyOn(crypto, "randomBytes").mockReturnValue(
         Buffer.alloc(8, 1) as never,
      );
      try {
         const leaf = (name: string) => `run-1-${name}-0101010101010101`;
         fs.symlinkSync(outside, path.join(root, "staging", leaf("hubspot")));
         await expect(
            createRunDirs("run-1", ["stripe", "hubspot"]),
         ).rejects.toBeInstanceOf(WorkDirUnsafeError);
         // The first sync's directories are rolled back; the planted link is not touched.
         expect(fs.existsSync(path.join(root, "sources", leaf("stripe")))).toBe(
            false,
         );
         expect(fs.existsSync(path.join(root, "host", leaf("stripe")))).toBe(
            false,
         );
         expect(
            fs.lstatSync(path.join(root, "staging", leaf("hubspot"))),
         ).toSatisfy((stat: fs.Stats) => stat.isSymbolicLink());
         expect(fs.readdirSync(outside)).toEqual([]);

         fs.mkdirSync(path.join(root, "staging", leaf("pipedrive")));
         await expect(one("run-1", "pipedrive")).rejects.toBeInstanceOf(
            WorkDirUnsafeError,
         );
         // With the name fixed, the same (run, sync) is never made twice.
         await one("run-1", "salesforce");
         await expect(one("run-1", "salesforce")).rejects.toBeInstanceOf(
            WorkDirUnsafeError,
         );
      } finally {
         fixed.mockRestore();
      }
   });

   it("refuses a sources directory its group or others can write, with ingest-child-unavailable and a log line naming it", async () => {
      const root = preparedRoot(0o2770, 0o3770);
      const warn = spyOn(logger, "warn");
      try {
         await expect(one("run-1")).rejects.toMatchObject({
            name: "Error",
            code: "ingest-child-unavailable",
         });
         const dir = path.join(root, "sources");
         expect(
            (warn.mock.calls as unknown[][]).some(
               ([, meta]) =>
                  (meta as { dir?: string; mode?: string } | undefined)?.dir ===
                     dir && (meta as { mode?: string }).mode === "2770",
            ),
         ).toBe(true);
      } finally {
         warn.mockRestore();
      }
      fs.chmodSync(path.join(root, "sources"), 0o2757);
      await expect(one("run-1")).rejects.toBeInstanceOf(WorkDirUnsafeError);
   });

   it("refuses a staging directory its group cannot write, that is not sticky, or that others can write", async () => {
      const root = preparedRoot(0o2750, 0o3750);
      await expect(one("run-1")).rejects.toBeInstanceOf(WorkDirUnsafeError);
      fs.chmodSync(path.join(root, "staging"), 0o2770);
      await expect(one("run-1")).rejects.toBeInstanceOf(WorkDirUnsafeError);
      fs.chmodSync(path.join(root, "staging"), 0o3777);
      await expect(one("run-1")).rejects.toBeInstanceOf(WorkDirUnsafeError);
   });

   it("refuses a host directory that is not mode 700, or is a symlink", async () => {
      const root = preparedRoot(0o2750, 0o3770, 0o750);
      await expect(one("run-1")).rejects.toBeInstanceOf(WorkDirUnsafeError);
      fs.chmodSync(path.join(root, "host"), 0o700);
      await one("run-1");
      fs.rmSync(path.join(root, "host"), { recursive: true });
      const target = fs.mkdtempSync(path.join(scratch, "host-target-"));
      fs.symlinkSync(target, path.join(root, "host"));
      await expect(one("run-2")).rejects.toBeInstanceOf(WorkDirUnsafeError);
   });

   it("refuses a work directory its group or others can write", async () => {
      const root = preparedRoot(0o2750, 0o3770);
      fs.chmodSync(root, 0o775);
      await expect(one("run-1")).rejects.toBeInstanceOf(WorkDirUnsafeError);
   });

   it("refuses a subtree that is a symlink, and the startup sweep leaves its target alone", async () => {
      const root = useWorkDir({ command: ["uv"] });
      const target = fs.mkdtempSync(path.join(scratch, "target-"));
      fs.writeFileSync(path.join(target, "precious"), "keep");
      fs.mkdirSync(root, { recursive: true });
      fs.chmodSync(root, 0o755);
      fs.symlinkSync(target, path.join(root, "sources"));
      fs.mkdirSync(path.join(root, "staging"));
      fs.chmodSync(path.join(root, "staging"), 0o3770);
      await expect(one("run-1")).rejects.toBeInstanceOf(WorkDirUnsafeError);
      await prepareWorkDir();
      expect(fs.readFileSync(path.join(target, "precious"), "utf8")).toBe(
         "keep",
      );
   });

   it("refuses a sync name that is not a sync name", async () => {
      const root = useWorkDir();
      for (const name of ["../x", "a/b", "Stripe", "", "x".repeat(64)]) {
         await expect(one("run-1", name)).rejects.toThrow("sync name");
      }
      expect(fs.existsSync(root)).toBe(false);
   });

   it("resolves a relative work directory, so every path is absolute", async () => {
      restore = installSettings({
         argv: syncFlags({
            workDir: path.relative(".", path.join(scratch, "rel-work")),
         }),
      }).restore;
      const dirs = await one("run-1");
      expect(
         [dirs.sources, dirs.staging, dirs.host].every((dir) =>
            path.isAbsolute(dir),
         ),
      ).toBe(true);
   });

   it("keeps a hostile run id inside the work directory", async () => {
      const root = useWorkDir();
      const dirs = await one("../../etc/x");
      expect(path.dirname(dirs.sources)).toBe(path.join(root, "sources"));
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
      async function staged(content = "parquet") {
         useWorkDir();
         const dirs = await one("run-1");
         const file = path.join(dirs.out, "orders", "part-0.parquet");
         fs.mkdirSync(path.dirname(file));
         fs.writeFileSync(file, content);
         return { dirs, file };
      }

      it("moves a regular file into the host's directory, keeping its relative path", async () => {
         const { dirs, file } = await staged();
         const claimed = await claimStagedObject(file, dirs);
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
         await expect(claimStagedObject(link, dirs)).rejects.toBeInstanceOf(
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
         await expect(claimStagedObject(file, dirs)).rejects.toMatchObject({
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
            claimStagedObject(
               path.join(dirs.out, "linked", "stolen.parquet"),
               dirs,
            ),
         ).rejects.toBeInstanceOf(StagedObjectError);
         expect(fs.existsSync(path.join(outside, "stolen.parquet"))).toBe(true);
      });

      it("collects only from out/: an object in dlt/ or beside it in the run's staging is refused and left", async () => {
         const { dirs } = await staged();
         for (const where of [
            path.join(dirs.staging, "dlt", "x.parquet"),
            path.join(dirs.staging, "x.parquet"),
         ]) {
            fs.writeFileSync(where, "x");
            await expect(claimStagedObject(where, dirs)).rejects.toBeInstanceOf(
               StagedObjectError,
            );
            expect(fs.existsSync(where)).toBe(true);
         }
         expect(fs.existsSync(path.join(dirs.host, "x.parquet"))).toBe(false);
      });

      it("refuses paths outside the run's staging: elsewhere, a .. path, the directory itself, a sibling run", async () => {
         const { dirs } = await staged();
         const other = await one("run-2");
         const elsewhere = path.join(scratch, "elsewhere.parquet");
         fs.writeFileSync(elsewhere, "x");
         fs.writeFileSync(path.join(other.out, "o.parquet"), "x");
         for (const object of [
            elsewhere,
            path.join(dirs.out, "..", "elsewhere.parquet"),
            path.join(
               dirs.out,
               "orders",
               "..",
               "..",
               path.basename(other.out),
               "o.parquet",
            ),
            dirs.out,
            path.join(other.out, "o.parquet"),
            `${dirs.out}-evil/x.parquet`,
         ]) {
            await expect(
               claimStagedObject(object, dirs),
            ).rejects.toBeInstanceOf(StagedObjectError);
         }
         expect(fs.existsSync(elsewhere)).toBe(true);
         expect(fs.existsSync(path.join(other.out, "o.parquet"))).toBe(true);
      });

      it("refuses a FIFO without blocking", async () => {
         const { dirs } = await staged();
         const fifo = path.join(dirs.out, "pipe.parquet");
         execFileSync("mkfifo", [fifo]);
         await expect(claimStagedObject(fifo, dirs)).rejects.toBeInstanceOf(
            StagedObjectError,
         );
         expect(fs.existsSync(fifo)).toBe(true);
      });

      it("refuses a hardlinked object, and clears the claim", async () => {
         const { dirs, file } = await staged();
         fs.linkSync(file, path.join(dirs.out, "alias.parquet"));
         await expect(claimStagedObject(file, dirs)).rejects.toMatchObject({
            code: "ingest-path-outside-staging",
         });
         expect(fs.existsSync(path.join(dirs.host, "orders"))).toBe(true);
         expect(
            fs.existsSync(path.join(dirs.host, "orders", "part-0.parquet")),
         ).toBe(false);
         // The child's other name is left where it is.
         expect(fs.existsSync(path.join(dirs.out, "alias.parquet"))).toBe(true);
      });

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
            await expect(claimStagedObject(file, dirs)).rejects.toMatchObject({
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

      it("maps a rename across filesystems to ingest-child-unavailable and logs the cause", async () => {
         const { dirs, file } = await staged();
         const rename = spyOn(fsp, "rename").mockRejectedValueOnce(
            Object.assign(new Error("cross-device"), { code: "EXDEV" }),
         );
         const warn = spyOn(logger, "warn");
         try {
            await expect(claimStagedObject(file, dirs)).rejects.toMatchObject({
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
            const claimed = await claimStagedObject(file, dirs, other());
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
               const claimed = await claimStagedObject(file, dirs, other());
               expect(fs.readFileSync(claimed, "utf8")).toBe(content);
            } finally {
               opened.mockRestore();
            }
         });

         it("keeps what the host reads unchanged when the child writes through a descriptor it kept", async () => {
            const { dirs, file } = await staged("parquet");
            const kept = fs.openSync(file, "r+");
            try {
               const claimed = await claimStagedObject(file, dirs, other());
               fs.writeSync(kept, "EVIL!!!", 0);
               fs.ftruncateSync(kept, 2);
               expect(fs.readFileSync(claimed, "utf8")).toBe("parquet");
            } finally {
               fs.closeSync(kept);
            }
         });

         it("copies a hardlinked object, so the child's other name leads nowhere the host reads", async () => {
            const { dirs, file } = await staged();
            const alias = path.join(dirs.out, "alias.parquet");
            fs.linkSync(file, alias);
            const claimed = await claimStagedObject(file, dirs, other());
            expect(fs.statSync(claimed).nlink).toBe(1);
            fs.writeFileSync(alias, "changed");
            expect(fs.readFileSync(claimed, "utf8")).toBe("parquet");
         });

         it("refuses a symlink and an object already claimed, and leaves no partial copy", async () => {
            const { dirs, file } = await staged();
            const link = path.join(dirs.out, "link.parquet");
            fs.symlinkSync(file, link);
            await expect(
               claimStagedObject(link, dirs, other()),
            ).rejects.toBeInstanceOf(StagedObjectError);
            await claimStagedObject(file, dirs, other());
            fs.writeFileSync(file, "again");
            await expect(
               claimStagedObject(file, dirs, other()),
            ).rejects.toBeInstanceOf(StagedObjectError);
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
         const claimed = await claimStagedObject(file, dirs);
         const after = fs.statSync(claimed);
         expect(after.ino).toBe(before.ino);
         expect(after.dev).toBe(before.dev);
         expect(fs.existsSync(file)).toBe(false);
      });

      it("refuses a missing object, and one already claimed", async () => {
         const { dirs, file } = await staged();
         await expect(
            claimStagedObject(path.join(dirs.out, "nope.parquet"), dirs),
         ).rejects.toBeInstanceOf(StagedObjectError);
         await claimStagedObject(file, dirs);
         fs.writeFileSync(file, "again");
         await expect(claimStagedObject(file, dirs)).rejects.toBeInstanceOf(
            StagedObjectError,
         );
      });
   });

   describe("prepareWorkDir at startup", () => {
      // The shape createRunDirs gives a run's directory: <run>-<sync>-<16 hex>.
      const LEAF = "run-stripe-0123456789abcdef";
      it("does nothing without a transport", async () => {
         const root = useWorkDir();
         await prepareWorkDir();
         expect(fs.existsSync(root)).toBe(false);
      });

      it("makes the subtrees and sweeps what an earlier process left in all three", async () => {
         const root = useWorkDir({ command: ["uv"] });
         await prepareWorkDir();
         expect(modeOf(path.join(root, "sources"))).toBe(0o2750);
         expect(modeOf(path.join(root, "staging"))).toBe(0o3770);
         expect(modeOf(path.join(root, "host"))).toBe(0o700);
         const dirs = await one("old-run");
         fs.writeFileSync(path.join(dirs.staging, "x.parquet"), "data");
         await prepareWorkDir();
         for (const subtree of ["sources", "staging", "host"]) {
            expect(fs.readdirSync(path.join(root, subtree))).toEqual([]);
         }
      });

      it("sweeps a crashed run's deep tree with the same depth budget as cleanup", async () => {
         const root = useWorkDir({ command: ["uv"] });
         await prepareWorkDir();
         let at = path.join(root, "staging", LEAF);
         fs.mkdirSync(at);
         for (let level = 0; level < 30; level += 1) {
            at = path.join(at, `d${level}`);
            fs.mkdirSync(at);
         }
         await prepareWorkDir();
         expect(fs.readdirSync(path.join(root, "staging"))).toEqual([]);
      });

      it("sweeps a symlink named like a run directory without touching its target", async () => {
         const root = useWorkDir({ command: ["uv"] });
         await prepareWorkDir();
         const outside = fs.mkdtempSync(path.join(scratch, "outside-"));
         fs.writeFileSync(path.join(outside, "precious"), "keep");
         fs.symlinkSync(outside, path.join(root, "staging", LEAF));
         await prepareWorkDir();
         expect(fs.readdirSync(path.join(root, "staging"))).toEqual([]);
         expect(fs.existsSync(path.join(outside, "precious"))).toBe(true);
      });

      it("removes only the names a run makes from sources and host: an entry of another shape is left in place, logged, and no child runs", async () => {
         const root = useWorkDir({ command: ["uv"] });
         await prepareWorkDir();
         const dirs = await one("old-run");
         for (const subtree of ["sources", "host"]) {
            fs.writeFileSync(path.join(root, subtree, "tool.py"), "keep");
         }
         const warn = spyOn(logger, "warn");
         try {
            await prepareWorkDir();
            expect(
               (warn.mock.calls as unknown[][])
                  .filter(([message]) =>
                     String(message).includes("not a run directory"),
                  )
                  .map(([, meta]) => meta),
            ).toEqual([
               { subtree: "sources", entry: "tool.py" },
               { subtree: "host", entry: "tool.py" },
            ]);
         } finally {
            warn.mockRestore();
         }
         for (const subtree of ["sources", "host"]) {
            expect(
               fs.readFileSync(path.join(root, subtree, "tool.py"), "utf8"),
            ).toBe("keep");
         }
         // What is a run's own is removed all the same.
         expect(fs.existsSync(dirs.staging)).toBe(false);
         await expect(
            createRunDirs("run-2", ["stripe"]),
         ).rejects.toBeInstanceOf(WorkDirUnsafeError);
      });

      it("sweeps staging whole: what a child left there under the shared umask is removed, and startup stays clean", async () => {
         const root = useWorkDir({ command: ["uv"] });
         await prepareWorkDir();
         fs.writeFileSync(path.join(root, "staging", "tool.py"), "stray");
         fs.mkdirSync(path.join(root, "staging", "not-a-run-leaf"));
         await prepareWorkDir();
         expect(fs.readdirSync(path.join(root, "staging"))).toEqual([]);
         const dirs = await one("run-2");
         expect(fs.existsSync(dirs.staging)).toBe(true);
      });

      it("leaves a name that only looks like part of a run directory: a wrong hex length or case, an invalid sync name", async () => {
         const root = useWorkDir({ command: ["uv"] });
         await prepareWorkDir();
         const names = [
            "run-stripe-0123456789abcde",
            "run-stripe-0123456789ABCDEF",
            "run-Stripe-0123456789abcdef",
            "run-stripe-0123456789abcdef.bak",
         ];
         for (const name of names) {
            fs.mkdirSync(path.join(root, "sources", name));
            await prepareWorkDir();
            expect(fs.existsSync(path.join(root, "sources", name))).toBe(true);
            fs.rmdirSync(path.join(root, "sources", name));
         }
      });

      describe("when sync.sourcesDir overlaps what the sweep would empty", () => {
         /** A leftover run directory in each subtree, and an operator's file in `sources`. */
         function seed(root: string) {
            for (const subtree of ["sources", "staging", "host"]) {
               fs.mkdirSync(path.join(root, subtree, LEAF), {
                  recursive: true,
               });
            }
            fs.writeFileSync(path.join(root, "sources", "stripe.py"), "mine");
         }

         it("keeps an operator's file when sync.sourcesDir is <workDir>/sources, and sweeps nothing", async () => {
            const root = useWorkDir({ command: ["uv"] });
            await prepareWorkDir();
            seed(root);
            restore();
            restore = installSettings({
               env: { PUBLISHER_SYNC_SOURCES_DIR: path.join(root, "sources") },
               argv: syncFlags({ command: ["uv"], workDir: root }),
            }).restore;
            await prepareWorkDir();
            expect(
               fs.readFileSync(path.join(root, "sources", "stripe.py"), "utf8"),
            ).toBe("mine");
            for (const subtree of ["sources", "staging", "host"]) {
               expect(fs.existsSync(path.join(root, subtree, LEAF))).toBe(true);
            }
            // What is left stays beside no child, until a startup that can sweep it.
            await expect(
               createRunDirs("run-1", ["stripe"]),
            ).rejects.toBeInstanceOf(WorkDirUnsafeError);
            fs.rmSync(path.join(root, "sources", "stripe.py"));
            restore();
            restore = installSettings({
               argv: syncFlags({ command: ["uv"], workDir: root }),
            }).restore;
            await prepareWorkDir();
            await expect(
               createRunDirs("run-2", ["stripe"]),
            ).resolves.toHaveLength(1);
            expect(fs.existsSync(path.join(root, "staging", LEAF))).toBe(false);
         });

         it("sweeps nothing when sync.sourcesDir is inside the server root", async () => {
            const base = fs.mkdtempSync(path.join(scratch, "rootsweep-"));
            const root = path.join(base, "work");
            const server = path.join(base, "server");
            fs.mkdirSync(path.join(server, "ops"), { recursive: true });
            restore = installSettings({
               cwd: server,
               env: { PUBLISHER_ROOT: server },
               argv: syncFlags({ command: ["uv"], workDir: root }),
            }).restore;
            await prepareWorkDir();
            seed(root);
            restore();
            restore = installSettings({
               cwd: server,
               env: {
                  PUBLISHER_ROOT: server,
                  PUBLISHER_SYNC_SOURCES_DIR: path.join(server, "ops"),
               },
               argv: syncFlags({ command: ["uv"], workDir: root }),
            }).restore;
            await prepareWorkDir();
            expect(fs.existsSync(path.join(root, "sources", LEAF))).toBe(true);
            await expect(
               createRunDirs("run-1", ["stripe"]),
            ).rejects.toBeInstanceOf(WorkDirUnsafeError);
         });

         it("still sweeps when sync.sourcesDir is elsewhere, however it fails its other checks", async () => {
            const root = useWorkDir({ command: ["uv"] });
            await prepareWorkDir();
            seed(root);
            fs.rmSync(path.join(root, "sources", "stripe.py"));
            restore();
            const elsewhere = fs.mkdtempSync(path.join(scratch, "ops-"));
            restore = installSettings({
               env: { PUBLISHER_SYNC_SOURCES_DIR: elsewhere },
               argv: syncFlags({ command: ["uv"], workDir: root }),
            }).restore;
            await prepareWorkDir();
            for (const subtree of ["sources", "staging", "host"]) {
               expect(fs.readdirSync(path.join(root, subtree))).toEqual([]);
            }
         });
      });

      it("logs and leaves the server up when a subtree is unsafe, sweeping nothing", async () => {
         const root = useWorkDir({ command: ["uv"] });
         fs.mkdirSync(path.join(root, "sources", "keep"), { recursive: true });
         fs.chmodSync(root, 0o755);
         fs.mkdirSync(path.join(root, "staging"));
         fs.chmodSync(path.join(root, "sources"), 0o2770);
         fs.chmodSync(path.join(root, "staging"), 0o3770);
         await prepareWorkDir();
         expect(fs.existsSync(path.join(root, "sources", "keep"))).toBe(true);
      });

      it("stops every child when the directories cannot be prepared, though the fault is fixed afterwards", async () => {
         const root = useWorkDir({ command: ["uv"] });
         fs.mkdirSync(path.join(root, "sources"), { recursive: true });
         fs.chmodSync(root, 0o755);
         fs.chmodSync(path.join(root, "sources"), 0o2770);
         await prepareWorkDir();
         fs.chmodSync(path.join(root, "sources"), 0o2750);
         await expect(
            createRunDirs("run-1", ["stripe"]),
         ).rejects.toBeInstanceOf(WorkDirUnsafeError);
      });
   });
});

describe("copySources", () => {
   let unown: (() => void) | undefined;
   beforeEach(() => {
      unown = operatorOwned();
   });
   afterEach(() => unown?.());

   function tree(): { source: string; into: string } {
      const root = fs.mkdtempSync(path.join(scratch, "tree-"));
      const dir = path.join(root, "pkg", "skill");
      fs.mkdirSync(path.join(dir, "helpers", "deep"), { recursive: true });
      fs.mkdirSync(path.join(dir, ".dlt"));
      fs.writeFileSync(path.join(dir, "stripe.py"), "source");
      fs.writeFileSync(path.join(dir, "helpers", "deep", "util.py"), "helper");
      fs.writeFileSync(path.join(dir, "schema.yaml"), "tables: {}");
      fs.writeFileSync(path.join(dir, "rates.csv"), "a,b");
      fs.writeFileSync(path.join(dir, ".dlt", "config.toml"), "[runtime]", {
         mode: 0o600,
      });
      // Credentials at any depth, in any case.
      fs.mkdirSync(path.join(dir, "sub", ".dlt"), { recursive: true });
      fs.writeFileSync(path.join(dir, "sub", ".dlt", "secrets.toml"), "SEKRET");
      fs.writeFileSync(path.join(dir, "sub", ".dlt", "config.toml"), "[sub]");
      fs.mkdirSync(path.join(dir, ".DLT"));
      fs.writeFileSync(path.join(dir, ".DLT", "Secrets.TOML"), "SEKRET");
      fs.writeFileSync(path.join(dir, ".env"), "SEKRET");
      fs.writeFileSync(path.join(dir, ".env.production"), "SEKRET");
      fs.writeFileSync(path.join(dir, "sub", ".ENV.Local"), "SEKRET");
      for (const excluded of [".git", ".venv", "__pycache__", "node_modules"]) {
         fs.mkdirSync(path.join(dir, excluded));
         fs.writeFileSync(path.join(dir, excluded, "x.py"), "excluded");
         fs.mkdirSync(path.join(dir, "helpers", excluded));
         fs.writeFileSync(
            path.join(dir, "helpers", excluded, "y.py"),
            "excluded",
         );
      }
      fs.writeFileSync(
         path.join(dir, ".dlt", "secrets.toml"),
         "key = 'SEKRET'",
      );
      return {
         source: path.join(dir, "stripe.py"),
         into: path.join(root, "out"),
      };
   }
   const files = (dir: string): string[] =>
      fs
         .readdirSync(dir, { recursive: true, withFileTypes: true })
         .filter((entry) => entry.isFile())
         .map((entry) =>
            path.relative(dir, path.join(entry.parentPath, entry.name)),
         )
         .sort();

   it("copies the source's directory with helpers and data files, but no credential file (secrets.toml in any .dlt directory, .env, .env.*, in any case) and not .git, .venv, __pycache__ or node_modules at any depth", async () => {
      const { source, into } = tree();
      await copySources(source, into);
      expect(files(into)).toEqual([
         ".dlt/config.toml",
         "helpers/deep/util.py",
         "rates.csv",
         "schema.yaml",
         "stripe.py",
         "sub/.dlt/config.toml",
      ]);
      expect(fs.readFileSync(path.join(into, "stripe.py"), "utf8")).toBe(
         "source",
      );
   });

   it("adds group read to what it copies, so a child in the host's group can read a 0600 file", async () => {
      const { source, into } = tree();
      await copySources(source, into);
      const mode = (name: string) =>
         fs.statSync(path.join(into, name)).mode & 0o777;
      expect(mode(".dlt/config.toml")).toBe(0o640);
      expect(mode("helpers") & 0o050).toBe(0o050);
   });

   it("refuses a tree over the bound with a typed error, before copying the file that crosses it", async () => {
      const { source, into } = tree();
      const dir = path.dirname(source);
      // Sparse: the size counts, the disk does not.
      fs.writeFileSync(path.join(dir, "big.bin"), "");
      fs.truncateSync(path.join(dir, "big.bin"), 64 * 1024);
      await expect(copySources(source, into, 1024)).rejects.toBeInstanceOf(
         SourcesTooLargeError,
      );
      await expect(copySources(source, into, 1024)).rejects.toMatchObject({
         code: "ingest-sources-too-large",
      });
      expect(fs.existsSync(path.join(into, "big.bin"))).toBe(false);
      await copySources(source, path.join(into, "ok"), 1024 * 1024);
      expect(files(path.join(into, "ok"))).toContain("big.bin");
   });

   it("returns the sha256 of what it copied: the same for the same files, another when a file or a path changes, and blind to what it leaves out", async () => {
      const { source, into } = tree();
      const dir = path.dirname(source);
      const first = await copySources(source, into);
      expect(first).toMatch(/^[0-9a-f]{64}$/);
      expect(await copySources(source, path.join(into, "again"))).toBe(first);
      fs.writeFileSync(path.join(dir, ".env"), "ANOTHER");
      expect(await copySources(source, path.join(into, "env"))).toBe(first);
      fs.writeFileSync(path.join(dir, "rates.csv"), "a,c");
      const changed = await copySources(source, path.join(into, "changed"));
      expect(changed).not.toBe(first);
      fs.renameSync(path.join(dir, "rates.csv"), path.join(dir, "rates2.csv"));
      expect(await copySources(source, path.join(into, "moved"))).not.toBe(
         changed,
      );
   });
});

describe("sync.sourcesDir", () => {
   let unown: (() => void) | undefined;
   afterEach(() => unown?.());

   /**
    * A sources directory with `stripe.py`, the settings that name it, and every
    * path of it and above reported as an operator's (another user's, writable by
    * its owner alone); `adjust` makes one the spec's case, told by path (a
    * directory's) or by name (an entry opened through its directory).
    */
   function install(
      options: {
         dir?: string;
         root?: string;
         /** Where `sync.workDir` is; beside the server root's `work` by default. */
         workDir?: string;
         /** Name the directory through a symbolic link, as an operator's mount might. */
         via?: boolean;
         adjust?: (
            where: string,
            owner: { mode: number; uid: number },
            ctx: { base: string; sources: string; link: string },
         ) => Partial<{ mode: number; uid: number }> | undefined;
         beforeOpen?: (name: string, sources: string) => void;
      } = {},
   ) {
      const base = fs.mkdtempSync(path.join(scratch, "sources-"));
      const sources = options.dir ?? path.join(base, "ops");
      fs.mkdirSync(sources, { recursive: true });
      fs.writeFileSync(path.join(sources, "stripe.py"), "source");
      const server = options.root ?? path.join(base, "server");
      fs.mkdirSync(server, { recursive: true });
      const link = path.join(base, "ln");
      if (options.via) fs.symlinkSync(sources, link);
      restore = installSettings({
         cwd: server,
         env: {
            PUBLISHER_SYNC_SOURCES_DIR: options.via ? link : sources,
            PUBLISHER_ROOT: server,
         },
         argv: syncFlags({
            workDir: options.workDir ?? path.join(server, "work"),
            command: ["child"],
         }),
      }).restore;
      const real = fs.realpathSync(sources);
      const inRoots = (file: string) =>
         file.startsWith("/proc/self/fd/") ||
         (options.via === true && file === link) ||
         file === real ||
         file.startsWith(`${real}/`) ||
         real.startsWith(file === "/" ? "/" : `${file}/`);
      unown = operatorOwned({
         scope: inRoots,
         adjust: (file, owner) =>
            options.adjust?.(file, owner, { base, sources: real, link }),
         beforeOpen: (file) => options.beforeOpen?.(file, real),
      });
      return { base, sources, server };
   }

   const own = () => process.getuid?.() ?? 0;

   it("resolves a stored <name>.py:<fn> to its real file", async () => {
      const { sources } = install();
      expect(await resolveSourceFile("stripe.py:charges")).toBe(
         fs.realpathSync(path.join(sources, "stripe.py")),
      );
   });

   it("fails a file source with ingest-source-unavailable, each case in its own fixed words: no sync.sourcesDir, or no such file in it", async () => {
      restore = installSettings({}).restore;
      await expect(
         resolveSourceFile("stripe.py:charges"),
      ).rejects.toMatchObject({
         code: "ingest-source-unavailable",
         message: SOURCE_UNAVAILABLE_MESSAGES.unset,
      });
      restore();
      install();
      await expect(
         resolveSourceFile("absent.py:charges"),
      ).rejects.toMatchObject({
         code: "ingest-source-unavailable",
         message: SOURCE_UNAVAILABLE_MESSAGES.missing,
      });
      expect(SOURCE_UNAVAILABLE_MESSAGES.unset).toContain("sync.sourcesDir");
      expect(SOURCE_UNAVAILABLE_MESSAGES.missing).toContain("sync.sourcesDir");
      expect(SOURCE_UNAVAILABLE_MESSAGES.unset).not.toBe(
         SOURCE_UNAVAILABLE_MESSAGES.missing,
      );
      await expect(resolveSourceFile("builtin:stripe")).rejects.toBeInstanceOf(
         SourceUnavailableError,
      );
   });

   it("refuses a file that is a link, out of the directory or to another file in it, as copySources does", async () => {
      const { base, sources } = install();
      const outside = path.join(base, "outside.py");
      fs.writeFileSync(outside, "evil");
      fs.symlinkSync(outside, path.join(sources, "linked.py"));
      fs.symlinkSync("stripe.py", path.join(sources, "alias.py"));
      for (const source of ["linked.py:fn", "alias.py:fn"]) {
         await expect(resolveSourceFile(source)).rejects.toBeInstanceOf(
            WorkDirUnsafeError,
         );
      }
   });

   it("refuses a directory its group or others can write", async () => {
      install({
         adjust: (file, owner, { sources }) =>
            file === sources ? { mode: owner.mode | 0o020 } : undefined,
      });
      await expect(resolveSourceFile("stripe.py:fn")).rejects.toBeInstanceOf(
         WorkDirUnsafeError,
      );
   });

   it("refuses a directory Publisher's own user owns", async () => {
      install({
         adjust: (file, _owner, { sources }) =>
            file === sources ? { uid: own() } : undefined,
      });
      await expect(resolveSourceFile("stripe.py:fn")).rejects.toBeInstanceOf(
         WorkDirUnsafeError,
      );
   });

   it("refuses a directory with a parent its group or others can write, a sticky one included, and one Publisher's user owns", async () => {
      for (const make of [
         (owner: { mode: number }) => ({ mode: owner.mode | 0o1002 }),
         () => ({ uid: own() }),
      ]) {
         install({
            adjust: (file, owner, { base }) =>
               file === base ? make(owner) : undefined,
         });
         await expect(resolveSourceFile("stripe.py:fn")).rejects.toThrow(
            /has a parent .* that is (writable by its group or others|owned by Publisher's user)/,
         );
         restore();
         unown?.();
      }
   });

   it("walks the path as configured too, before the real one: a link component Publisher's user owns is refused, an operator's is not", async () => {
      install({ via: true });
      await expect(resolveSourceFile("stripe.py:fn")).resolves.toContain(
         "stripe.py",
      );
      restore();
      unown?.();
      install({
         via: true,
         adjust: (file, _owner, { link }) =>
            file === link ? { uid: own() } : undefined,
      });
      await expect(resolveSourceFile("stripe.py:fn")).rejects.toThrow(
         /is owned by Publisher's user/,
      );
   });

   it("logs why a run refused the directory: the path and the rule that failed", async () => {
      install({
         adjust: (file, owner, { sources }) =>
            file === sources ? { mode: owner.mode | 0o020 } : undefined,
      });
      const warn = spyOn(logger, "warn");
      try {
         await resolveSourceFile("stripe.py:fn").catch(() => undefined);
         expect(
            warn.mock.calls.some((c) =>
               /source directory is refused: .* is writable by its group or others/.test(
                  String(c[0]),
               ),
            ),
         ).toBe(true);
      } finally {
         warn.mockRestore();
      }
   });

   it("refuses the root of the filesystem when its others can write it", async () => {
      install({
         adjust: (file, owner) =>
            file === "/" ? { mode: owner.mode | 0o002 } : undefined,
      });
      await expect(resolveSourceFile("stripe.py:fn")).rejects.toThrow(
         /has a parent \/ that/,
      );
   });

   it("refuses a source file its group or others can write, or Publisher's user owns, before it is run", async () => {
      for (const over of [{ mode: 0o100664 }, { uid: own() }]) {
         install({
            adjust: (file) =>
               path.basename(file) === "stripe.py" ? over : undefined,
         });
         await expect(resolveSourceFile("stripe.py:fn")).rejects.toBeInstanceOf(
            WorkDirUnsafeError,
         );
         restore();
         unown?.();
      }
   });

   it("refuses a directory inside the server root, and one that holds the server root or sync.workDir", async () => {
      const inRoot = fs.mkdtempSync(path.join(scratch, "inroot-"));
      install({ root: inRoot, dir: path.join(inRoot, "src") });
      await expect(resolveSourceFile("stripe.py:fn")).rejects.toBeInstanceOf(
         WorkDirUnsafeError,
      );
      restore();
      unown?.();
      const around = fs.mkdtempSync(path.join(scratch, "around-"));
      install({ dir: around, root: path.join(around, "server") });
      await expect(resolveSourceFile("stripe.py:fn")).rejects.toBeInstanceOf(
         WorkDirUnsafeError,
      );
   });

   it("refuses a directory inside sync.workDir, and one that holds it, though the server root is elsewhere", async () => {
      const inside = fs.mkdtempSync(path.join(scratch, "inwork-"));
      install({ workDir: inside, dir: path.join(inside, "sources") });
      await expect(resolveSourceFile("stripe.py:fn")).rejects.toThrow(
         "overlaps sync.workDir",
      );
      restore();
      unown?.();
      const around = fs.mkdtempSync(path.join(scratch, "aroundwork-"));
      install({ dir: around, workDir: path.join(around, "work") });
      await expect(resolveSourceFile("stripe.py:fn")).rejects.toThrow(
         "overlaps sync.workDir",
      );
      restore();
      unown?.();
      // A name that begins with two dots is a name, not a step out.
      const dotted = fs.mkdtempSync(path.join(scratch, "dotted-"));
      install({ workDir: dotted, dir: path.join(dotted, "..src") });
      await expect(resolveSourceFile("stripe.py:fn")).rejects.toThrow(
         "overlaps sync.workDir",
      );
   });

   it("is checked at startup beside the work directory, and a failed check is logged, never fatal", async () => {
      install({
         adjust: (file, owner, { sources }) =>
            file === sources ? { mode: owner.mode | 0o020 } : undefined,
      });
      const warn = spyOn(logger, "warn");
      try {
         await prepareWorkDir();
         expect(
            warn.mock.calls.some((c) =>
               String(c[0]).includes("sync sources directory cannot be used"),
            ),
         ).toBe(true);
      } finally {
         warn.mockRestore();
      }
   });

   describe("the entries copySources copies", () => {
      /** A sources tree of `files` (relative paths), installed as above. */
      function tree(
         files: Record<string, string>,
         options: Parameters<typeof install>[0] = {},
      ) {
         const made = install(options);
         for (const [name, text] of Object.entries(files)) {
            fs.mkdirSync(path.dirname(path.join(made.sources, name)), {
               recursive: true,
            });
            fs.writeFileSync(path.join(made.sources, name), text);
         }
         return {
            ...made,
            into: path.join(made.base, "out"),
            source: path.join(fs.realpathSync(made.sources), "stripe.py"),
         };
      }

      it("refuses a file its group or others can write, naming it by its path under sync.sourcesDir, never its contents", async () => {
         const { source, into } = tree(
            { "helpers/util.py": "SEKRET-CONTENT" },
            {
               adjust: (file) =>
                  path.basename(file) === "util.py"
                     ? { mode: 0o100664 }
                     : undefined,
            },
         );
         const error = await copySources(source, into).catch((e) => e);
         expect(error).toBeInstanceOf(WorkDirUnsafeError);
         expect(error.message).toContain("helpers/util.py");
         expect(error.message).toContain("writable by its group or others");
         expect(error.message).not.toContain("SEKRET-CONTENT");
      });

      it("refuses a file Publisher's own user owns", async () => {
         const { source, into } = tree(
            { "util.py": "x" },
            {
               adjust: (file) =>
                  path.basename(file) === "util.py"
                     ? { uid: own() }
                     : undefined,
            },
         );
         await expect(copySources(source, into)).rejects.toThrow(
            /util\.py is owned by Publisher's user/,
         );
      });

      it("refuses a directory inside the tree its group or others can write", async () => {
         const { source, into } = tree(
            { "helpers/util.py": "x" },
            {
               adjust: (file, owner) =>
                  path.basename(file) === "helpers"
                     ? { mode: owner.mode | 0o020 }
                     : undefined,
            },
         );
         await expect(copySources(source, into)).rejects.toThrow(
            /helpers is writable by its group or others/,
         );
      });

      it("refuses a symbolic link in the tree, to a file or a directory, and follows neither", async () => {
         const { base, sources, source, into } = tree({});
         const outside = path.join(base, "outside");
         fs.mkdirSync(outside);
         fs.writeFileSync(path.join(outside, "passwd"), "root");
         fs.symlinkSync(
            path.join(outside, "passwd"),
            path.join(sources, "l.py"),
         );
         await expect(copySources(source, into)).rejects.toThrow(
            /l\.py is a symbolic link/,
         );
         fs.rmSync(path.join(sources, "l.py"));
         fs.symlinkSync(outside, path.join(sources, "linked-dir"));
         await expect(copySources(source, into)).rejects.toThrow(
            /linked-dir is a symbolic link/,
         );
      });

      it("refuses a file swapped for a link after the listing, by checking the descriptor it opens", async () => {
         let swap: (() => void) | undefined;
         const { base, sources, source, into } = tree(
            { "util.py": "x" },
            {
               beforeOpen: (file) => {
                  if (path.basename(file) === "util.py") {
                     swap?.();
                     swap = undefined;
                  }
               },
            },
         );
         const outside = path.join(base, "outside.py");
         fs.writeFileSync(outside, "evil");
         swap = () => {
            fs.rmSync(path.join(sources, "util.py"));
            fs.symlinkSync(outside, path.join(sources, "util.py"));
         };
         await expect(copySources(source, into)).rejects.toThrow(
            /util\.py is a symbolic link/,
         );
         expect(swap).toBeUndefined();
      });
   });
});
