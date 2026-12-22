// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The watch-mode controller: what it watches, how a save becomes a reload,
 * and the watched environment `GET /status` names.
 */

import { afterAll, afterEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import request from "supertest";
import { logger } from "../logger";
import { linesMentioning } from "../test_helpers/log_lines";
import { API_PREFIX, buildRouteApp } from "../test_helpers/route_app";
import {
   coalescedReloads,
   ignoredByWatch,
   liveReloadEventData,
   locateWatched,
   shadowedByLiveRoot,
   WatchModeController,
   type WatchedChange,
   watchedPackageOf,
} from "./watch-mode.controller";
import { fakeOf } from "../test_helpers/store_fakes";
import { restoredSpies } from "../test_helpers/restored_spies";
import type { PackageLookup } from "../service/server_root/environment_ports";

const root = fs.mkdtempSync(path.join(os.tmpdir(), "watch-mode-spec-"));
afterAll(() => fs.rmSync(root, { recursive: true, force: true }));

// Every platform can report a created file as an add and then a change (Windows often, macOS and Linux under load), so a new file can be announced twice, and recompiled for each.
const EVENTS_PER_SAVE = 2;

/** How long a write may go unreported before {@link writeUntil} writes it again. */
const RESAVE_MS = 1_000;

/**
 * How long a removed file stays gone before {@link writeUntil} creates it
 * again: chokidar (`atomic`, on by default) reports a file created within
 * 100 ms of its removal as a change, not a new file.
 */
const RECREATE_MS = 500;

/**
 * Writes `content` to `file` until `seen()` holds, and returns how many
 * writes that took. On macOS a directory watch can drop an event outright:
 * under load, a file's first write raises no event in its directory at all,
 * and only a later write is reported. A spec that waited on the one write
 * would wait until it timed out, so the same bytes are written again.
 *
 * A file the first write creates is removed before each later one, and stays
 * gone for {@link RECREATE_MS}, so every attempt is a create: rewritten in
 * place, a retry would be a change, and a watcher that never handles a new
 * file would pass.
 */
async function writeUntil(
   file: string,
   content: string,
   seen: () => boolean,
): Promise<number> {
   const fresh = !fs.existsSync(file);
   const deadline = Date.now() + 8_000;
   for (let writes = 1; ; writes++) {
      if (fresh && writes > 1) {
         fs.rmSync(file);
         await new Promise((resolve) => setTimeout(resolve, RECREATE_MS));
      }
      fs.writeFileSync(file, content);
      const resave = Date.now() + RESAVE_MS;
      while (!seen() && Date.now() < resave) {
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      if (seen()) return writes;
      if (Date.now() > deadline) {
         throw new Error(`the watcher reported no write of ${file}`);
      }
   }
}

function setup() {
   const controller = new WatchModeController(
      fakeOf<PackageLookup & { serverRootPath: string }>({
         serverRootPath: root,
      }),
   );
   return {
      controller,
      app: buildRouteApp({ watchModeController: controller }),
   };
}

describe("GET /status names the watched environment", () => {
   const app = (controller: WatchModeController) =>
      buildRouteApp({
         watchModeController: controller,
         environmentStore: {
            getStatus: async () => ({
               timestamp: 0,
               environments: [],
               initialized: true,
               frozenConfig: false,
               operationalState: "serving",
               version: "0.0.0",
            }),
         },
         themeStore: { isReady: () => false },
      });

   it("leaves watchedEnvironment off while nothing is watched", async () => {
      const res = await request(app(setup().controller)).get(
         `${API_PREFIX}/status`,
      );
      expect(res.status).toBe(200);
      expect(res.body).not.toHaveProperty("watchedEnvironment");
   });

   it("names the environment watch mode mounts", async () => {
      const { controller } = setup();
      spyOn(controller, "current").mockReturnValue({
         enabled: true,
         watchingPath: "/srv/env",
         environmentName: "env",
      });
      const res = await request(app(controller)).get(`${API_PREFIX}/status`);
      expect(res.status).toBe(200);
      expect(res.body.watchedEnvironment).toBe("env");
   });
});

describe("live reload of what a package's workflows serve", () => {
   const SET = "sets/main";
   let envDir: string;
   let controller: WatchModeController | undefined;
   /** Writes repeated because the watcher dropped the first (see {@link writeUntil}); each may be announced too. */
   let resaves = 0;
   /** Files the controller announced as removed: a retry's removal of a file the spec created (see {@link writeUntil}), which may recompile too. */
   let removed: string[] = [];
   /**
    * Spies restored after each spec rather than in the spec's own `finally`,
    * which a spec that times out never reaches (see restoredSpies).
    */
   const spied = restoredSpies();

   afterEach(async () => {
      await controller?.unwatch();
      controller = undefined;
      fs.rmSync(envDir, { recursive: true, force: true });
   });

   /**
    * A watcher over a real directory: the package names the environment is asked to recompile, and the files the controller then announced.
    * `onReload` stands in for the package adopting a manifest on a reload: it may change the paths the package reports as watched, and the reload waits for what it returns.
    * `before` writes into the package directory before the watcher starts.
    */
   async function watchPackage(
      onReload: (watched: string[]) => void | Promise<void> = () => undefined,
      before: (pkgDir: string) => void = () => undefined,
   ) {
      envDir = fs.mkdtempSync(path.join(root, "env-"));
      resaves = 0;
      removed = [];
      fs.mkdirSync(path.join(envDir, "pkg", SET, "skill"), { recursive: true });
      fs.mkdirSync(path.join(envDir, "pkg", "scripts"), { recursive: true });
      fs.mkdirSync(path.join(envDir, "pkg", "data"), { recursive: true });
      before(path.join(envDir, "pkg"));
      const watched = [SET, "wf/instructions.md"];
      const reloaded: string[] = [];
      const announced: string[] = [];
      const changes: WatchedChange[] = [];
      const waiting = new Map<string, () => void>();
      /** Resolves once the controller has announced `file`, which it does after any recompile the file calls for. */
      const announcedFile = (file: string) =>
         new Promise<void>((resolve) => {
            if (announced.includes(file)) resolve();
            else waiting.set(file, resolve);
         });
      const environment = {
         getEnvironmentPath: () => envDir,
         getLiveRoots: () => new Map(),
         getLoadedPackages: () => [
            {
               getPackageName: () => "pkg",
               workflowPaths: () => watched,
               extractHashedFiles: () => ["data/orders.csv"],
               extractReadsFile: (relative: string) =>
                  /^data\/orders.*\.csv$/.test(relative),
               dataNames: [
                  "data/read.xlsx",
                  "SELECT * FROM 'data/part-*.parquet'",
               ].flatMap((text) => [text, ...text.split("'")]),
            },
         ],
         getPackage: async (name: string, reload: boolean) => {
            if (reload) {
               reloaded.push(name);
               await onReload(watched);
            }
         },
      };
      controller = new WatchModeController(
         fakeOf<PackageLookup & { serverRootPath: string }>({
            serverRootPath: root,
            getEnvironment: async () => environment,
         }),
      );
      controller.events.on("env/pkg", (change: WatchedChange) => {
         changes.push(change);
      });
      controller.events.on(
         "env/pkg",
         ({ path: file, kind }: { path: string; kind: string }) => {
            // A removal is never the save a spec waits on.
            if (kind === "unlink") {
               removed.push(file);
               return;
            }
            announced.push(file);
            waiting.get(file)?.();
         },
      );
      await controller.ensureWatching("env");
      // Awaiting the setup takes microtasks only, so the initial scan has not reported yet.
      await new Promise<void>((resolve) =>
         controller!.watcher!.on("ready", resolve),
      );
      await watcherSettled();
      /** Writes `file` and resolves once the controller has announced it, writing it again if the watcher dropped the event. */
      const save = async (file: string, content: string) => {
         let done = false;
         const announcedNow = announcedFile(file).then(() => {
            done = true;
         });
         resaves += (await writeUntil(file, content, () => done)) - 1;
         await announcedNow;
      };
      return { reloaded, announced, changes, announcedFile, save };
   }

   let probes = 0;
   /**
    * Resolves once a file written now is reported, so the files a spec
    * writes next are not lost. On macOS a directory watch is an FSEvents
    * stream that libuv rebuilds each time a directory is added to the
    * watched set (the initial scan, a directory created after it): an event
    * that lands while it is rebuilt, or before the stream reports at all, is
    * never delivered, and the spec would wait for it until it timed out. A
    * probe at the environment's root (no package's, so nothing recompiles
    * or is announced for it) is written again until one write is reported.
    */
   async function watcherSettled(): Promise<void> {
      const probe = path.join(envDir, `watch-probe-${++probes}.css`);
      let seen = false;
      const onEvent = (file: string) => {
         if (file === probe) seen = true;
      };
      const watcher = controller!.watcher!;
      watcher.on("add", onEvent);
      watcher.on("change", onEvent);
      try {
         const deadline = Date.now() + 8_000;
         for (let write = 0; !seen; write++) {
            if (Date.now() > deadline) {
               throw new Error("the watcher reported no write of its probe");
            }
            fs.writeFileSync(probe, String(write));
            const wait = Date.now() + 250;
            while (!seen && Date.now() < wait) {
               await new Promise((resolve) => setTimeout(resolve, 10));
            }
         }
      } finally {
         watcher.off("add", onEvent);
         watcher.off("change", onEvent);
      }
   }

   /**
    * Resolves once the watcher holds each of the empty directories `dirs`,
    * then once it reports again (see {@link watcherSettled}). A directory
    * whose creation the watcher dropped (see {@link writeUntil}) is created
    * again.
    */
   const isWatchingDirs = async (...dirs: string[]) => {
      const unwatched = () =>
         dirs.filter(
            (dir) => controller!.watcher!.getWatched()[dir] === undefined,
         );
      const deadline = Date.now() + 8_000;
      for (;;) {
         const recreate = Date.now() + RESAVE_MS;
         while (unwatched().length > 0 && Date.now() < recreate) {
            await new Promise((resolve) => setTimeout(resolve, 10));
         }
         const dropped = unwatched();
         if (dropped.length === 0) break;
         if (Date.now() > deadline)
            throw new Error(`${dropped} are not watched`);
         for (const dir of dropped) {
            fs.rmdirSync(dir);
            fs.mkdirSync(dir);
         }
      }
      await watcherSettled();
   };

   /** A model save always recompiles, so its announcement closes the window in which an earlier file save would have shown up. */
   const sentinelSaved = async (
      save: (file: string, content: string) => Promise<void>,
   ) => {
      const sentinel = path.join(envDir, "pkg", "scripts", "sentinel.malloy");
      await save(sentinel, "source: s is duckdb.sql('select 1')");
      return sentinel;
   };

   /** What was announced, once per file in first-announced order, and the recompiles it took: events that arrive during one share the next. */
   function expectSaves(
      { reloaded, announced }: { reloaded: string[]; announced: string[] },
      files: string[],
   ) {
      expect([...new Set(announced)]).toEqual(files);
      expect(announced.length).toBeLessThanOrEqual(
         (files.length + resaves) * EVENTS_PER_SAVE,
      );
      expect(reloaded.length).toBeGreaterThanOrEqual(files.length);
      expect(reloaded.length).toBeLessThanOrEqual(
         announced.length + removed.length,
      );
      expect(reloaded.filter((name) => name !== "pkg")).toEqual([]);
   }

   /** Resolves once the watcher holds `file`: adding a path to it is asynchronous and announces nothing, so this is the one wait on a condition. */
   const isWatching = async (file: string) => {
      for (let i = 0; i < 400; i++) {
         const names = controller!.watcher!.getWatched()[path.dirname(file)];
         if (names?.includes(path.basename(file))) return;
         await new Promise((resolve) => setTimeout(resolve, 5));
      }
      throw new Error(`${file} is not watched`);
   };

   it("recompiles the package for a script saved under a skill set, whatever its extension, and not for one outside any set", async () => {
      const { reloaded, announced, save } = await watchPackage();
      const outside = path.join(envDir, "pkg", "scripts", "other.py");
      // A model save always recompiles, so its announcement closes the window in which `outside` would have shown up.
      const sentinel = path.join(envDir, "pkg", "scripts", "sentinel.malloy");
      const inSet = path.join(envDir, "pkg", SET, "skill", "run.py");
      fs.writeFileSync(outside, "x");
      await save(sentinel, "source: s is duckdb.sql('select 1')");
      await save(inSet, "print(1)");
      expectSaves({ reloaded, announced }, [sentinel, inSet]);
   }, 10_000);

   it("recompiles the package for a data file its extracts read, added or edited, and not for another data file", async () => {
      const { reloaded, announced, save } = await watchPackage();
      const other = path.join(envDir, "pkg", "data", "other.csv");
      const hashed = path.join(envDir, "pkg", "data", "orders.csv");
      const added = path.join(envDir, "pkg", "data", "orders-2.csv");
      fs.writeFileSync(other, "id\n1\n");
      await save(hashed, "id\n1\n");
      await save(added, "id\n2\n");
      // A model save always recompiles, so its announcement closes the window in which `other` would have shown up.
      const sentinel = await sentinelSaved(save);
      expectSaves({ reloaded, announced }, [hashed, added, sentinel]);
   }, 10_000);

   it("recompiles the package for a data file that its load read, by name or by pattern", async () => {
      const { reloaded, announced, save } = await watchPackage();
      const data = path.join(envDir, "pkg", "data");
      const named = path.join(data, "read.xlsx");
      const matched = path.join(data, "part-7.parquet");
      fs.writeFileSync(path.join(data, "other.parquet"), "x");
      await save(named, "x");
      await save(matched, "x");
      const sentinel = await sentinelSaved(save);
      expectSaves({ reloaded, announced }, [named, matched, sentinel]);
   }, 10_000);
   it("recompiles the package when a .malloynb is added or deleted, which changes its warnings", async () => {
      const { reloaded, announced, save } = await watchPackage();
      const notebook = path.join(envDir, "pkg", "scripts", "old.malloynb");
      await save(notebook, ">>>markdown\n# Old\n");
      expect(announced).toContain(notebook);
      const before = reloaded.length;
      const deleted = new Promise<boolean>((resolve) => {
         controller!.events.on("env/pkg", (change: WatchedChange) => {
            if (change.kind === "unlink" && change.path === notebook) {
               resolve(true);
            }
         });
         setTimeout(() => resolve(false), 5_000);
      });
      fs.rmSync(notebook);
      expect(await deleted).toBe(true);
      expect(reloaded.length).toBeGreaterThan(before);
   }, 15_000);

   it("names each change by its path in the package, which the live-reload event carries", async () => {
      const { changes, save } = await watchPackage();
      fs.mkdirSync(path.join(envDir, "pkg", "public"), { recursive: true });
      await watcherSettled();
      await save(
         path.join(envDir, "pkg", "public", "tour-progress.json"),
         "{}",
      );
      const sentinel = await sentinelSaved(save);
      const saved = changes.filter((c) => c.kind !== "unlink");
      expect([...new Set(saved.map((c) => c.packagePath))]).toEqual([
         "public/tour-progress.json",
         "scripts/sentinel.malloy",
      ]);
      expect(saved.at(-1)!.path).toBe(sentinel);
      expect(liveReloadEventData(saved[0]!)).toBe(
         '{"paths":["public/tour-progress.json"]}',
      );
      // The count the live-reload stream sends as each event's id: one per
      // change sent for this package, and none for another.
      expect(controller!.changeCount("env/pkg")).toBe(changes.length);
      expect(controller!.changeCount("env/other")).toBe(0);
   }, 10_000);

   it("recompiles the package for its own publisher.json, which declares the workflows, and for one that appears at a set's root, which refuses them", async () => {
      const { reloaded, announced, save } = await watchPackage();
      const manifest = path.join(envDir, "pkg", "publisher.json");
      const atSet = path.join(envDir, "pkg", SET, "publisher.json");
      await save(manifest, "{}");
      await save(atSet, "{}");
      expectSaves({ reloaded, announced }, [manifest, atSet]);
   }, 10_000);

   it("recompiles for a file in a skill set the manifest declares after the watcher started, from the reload that adopted the manifest", async () => {
      const NEW = "sets/declared-later";
      let declared = false;
      // The set's folder exists when the watcher starts, but no manifest lists it, so the initial scan filters out the file it holds.
      const { reloaded, announced, save } = await watchPackage(
         (watched) => {
            if (declared && !watched.includes(NEW)) watched.push(NEW);
         },
         (pkgDir) => {
            fs.mkdirSync(path.join(pkgDir, NEW, "skill"), { recursive: true });
            fs.writeFileSync(path.join(pkgDir, NEW, "skill", "early.py"), "0");
         },
      );
      const skill = path.join(envDir, "pkg", NEW, "skill");
      const early = path.join(skill, "early.py");
      // While no manifest lists the set, a save under it is no skill's.
      fs.writeFileSync(early, "print(1)");
      const sentinel = await sentinelSaved(save);
      expectSaves({ reloaded, announced }, [sentinel]);

      declared = true;
      const manifest = path.join(envDir, "pkg", "publisher.json");
      await save(manifest, "{}");

      // The file's first save after the declaration must still recompile.
      await isWatching(early);
      // Adding it rebuilt the watch (see watcherSettled).
      await watcherSettled();
      await save(early, "print(2)");
      const late = path.join(skill, "late.py");
      await save(late, "print(1)");
      expectSaves({ reloaded, announced }, [sentinel, manifest, early, late]);
   }, 10_000);

   it("reads a skill's .skillignore when a file is saved, so one added after the watcher started stops the recompile for what it matches", async () => {
      const { reloaded, announced, save } = await watchPackage();
      const skill = path.join(envDir, "pkg", SET, "skill");
      const log = path.join(skill, "debug.log");
      await save(log, "one");

      const skillignore = path.join(skill, ".skillignore");
      await save(skillignore, "*.log\n");

      // The same file, saved again, is now the skill's to ignore.
      fs.writeFileSync(log, "two");
      const sentinel = await sentinelSaved(save);
      expectSaves({ reloaded, announced }, [log, skillignore, sentinel]);
      // The first save's second announcement, where there is one, may come before the `.skillignore`'s, never after it.
      expect(
         announced
            .slice(announced.indexOf(skillignore))
            .filter((f) => f === log),
      ).toEqual([]);
   }, 10_000);

   it("reads a skill's .skillignore without a synchronous fs call when a file is saved, and still applies it", async () => {
      const { announced, save } = await watchPackage();
      const skill = path.join(envDir, "pkg", SET, "skill");
      const skillignore = path.join(skill, ".skillignore");
      await save(skillignore, "*.log\n");

      // Every synchronous way to reach the file by its path: the sync reader opens it (`openSync`, after an `lstatSync` where links must be checked) and then reads the descriptor.
      const syncReads = [
         spied(fs, "readFileSync"),
         spied(fs, "lstatSync"),
         spied(fs, "openSync"),
      ];
      fs.writeFileSync(path.join(skill, "debug.log"), "x");
      const sentinel = await sentinelSaved(save);
      const kept = path.join(skill, "kept.txt");
      await save(kept, "x");
      expect([...new Set(announced)]).toEqual([skillignore, sentinel, kept]);
      expect(announced.length).toBeLessThanOrEqual(
         (3 + resaves) * EVENTS_PER_SAVE,
      );
      for (const spy of syncReads) {
         expect(
            spy.mock.calls.filter(([file]) =>
               String(file).endsWith(".skillignore"),
            ),
         ).toEqual([]);
      }
   }, 10_000);

   it("recompiles twice for a burst of 50 saves, the second after the last save, so the package serves the last write", async () => {
      const BURST = 50;
      const file = (i: number) =>
         path.join(envDir, "pkg", "scripts", `burst-${i}.malloy`);
      // What the last file held each time the package was recompiled.
      const lastSeen: string[] = [];
      let release!: () => void;
      const held = new Promise<void>((resolve) => (release = resolve));
      let started!: () => void;
      const firstStarted = new Promise<void>((resolve) => (started = resolve));
      const { reloaded, announced, announcedFile } = await watchPackage(
         async () => {
            lastSeen.push(
               fs.existsSync(file(BURST - 1))
                  ? fs.readFileSync(file(BURST - 1), "utf8")
                  : "",
            );
            if (lastSeen.length === 1) {
               started();
               await held;
            }
         },
      );
      resaves +=
         (await writeUntil(file(0), "write 0", () => lastSeen.length > 0)) - 1;
      await firstStarted;
      // The controller's listener runs first and reaches the reload before any await, so by the time this one sees a file its event has been handed to the reload.
      const delivered = new Set<string>();
      controller!.watcher!.on("add", (added: string) => delivered.add(added));
      const burst = Array.from({ length: BURST - 1 }, (_, i) => i + 1);
      for (const i of burst) fs.writeFileSync(file(i), `write ${i}`);
      // A write the watcher dropped is written again (see writeUntil), while the first recompile is still held.
      const deadline = Date.now() + 8_000;
      for (;;) {
         const resave = Date.now() + RESAVE_MS;
         while (delivered.size < burst.length && Date.now() < resave) {
            await new Promise((resolve) => setTimeout(resolve, 10));
         }
         const dropped = burst.filter((i) => !delivered.has(file(i)));
         if (dropped.length === 0) break;
         if (Date.now() > deadline) {
            throw new Error(`the watcher reported no write of ${dropped}`);
         }
         // Each one never reported is created again (see writeUntil).
         for (const i of dropped) {
            fs.rmSync(file(i));
            fs.writeFileSync(file(i), `write ${i}`);
         }
         resaves += dropped.length;
      }
      release();
      await announcedFile(file(BURST - 1));
      expect(reloaded).toEqual(["pkg", "pkg"]);
      expect(lastSeen).toEqual(["", `write ${BURST - 1}`]);
      expect(new Set(announced).size).toBe(BURST);
      expect(announced.length).toBeLessThanOrEqual(
         (BURST + resaves) * EVENTS_PER_SAVE,
      );
   }, 15_000);

   it("leaves a file the skill never serves alone, and recompiles for the .skillignore that decides it and for the instructions", async () => {
      const { reloaded, announced, save } = await watchPackage();
      const skill = path.join(envDir, "pkg", SET, "skill");
      fs.mkdirSync(path.join(skill, "__pycache__"));
      fs.mkdirSync(path.join(skill, "scratch"));
      fs.mkdirSync(path.join(envDir, "pkg", "wf"));
      // Each new directory is added to the watched set, which on macOS
      // rebuilds the FSEvents stream: write once that is done.
      await isWatchingDirs(
         path.join(skill, "__pycache__"),
         path.join(skill, "scratch"),
         path.join(envDir, "pkg", "wf"),
      );
      const skillignore = path.join(skill, ".skillignore");
      await save(skillignore, "scratch/\n*.log\n");
      const never = [
         path.join(skill, "__pycache__", "run.pyc"),
         path.join(skill, ".env"),
         path.join(skill, "scratch", "notes.txt"),
         path.join(skill, "debug.log"),
         path.join(envDir, "pkg", SET, "loose.txt"),
      ];
      for (const file of never) fs.writeFileSync(file, "x");
      // A model save always recompiles, so its announcement closes the window in which a file above would have shown up.
      const sentinel = path.join(envDir, "pkg", "scripts", "sentinel.malloy");
      await save(sentinel, "source: s is duckdb.sql('select 1')");
      const served = path.join(skill, "kept.txt");
      await save(served, "x");
      const instructions = path.join(envDir, "pkg", "wf", "instructions.md");
      await save(instructions, "Be brief.");
      expectSaves({ reloaded, announced }, [
         skillignore,
         sentinel,
         served,
         instructions,
      ]);
   }, 10_000);
});

describe("coalescedReloads", () => {
   /** A reload that holds until the test lets it finish, recording the order things happened in. */
   function gatedReload() {
      const log: string[] = [];
      const gates: Array<() => void> = [];
      const reload = async (key: string) => {
         log.push(`start ${key}`);
         await new Promise<void>((resolve) => gates.push(resolve));
         log.push(`end ${key}`);
         return true;
      };
      /** Lets the running reload end, and yields until the next one has started or none follows. */
      const finishOne = async () => {
         gates.shift()!();
         await new Promise<void>((resolve) => setImmediate(resolve));
      };
      return { log, reload, finishOne, running: () => gates.length };
   }

   it("runs one reload and at most one more for a burst of 200 events on one package", async () => {
      const { log, reload, finishOne } = gatedReload();
      const schedule = coalescedReloads(reload);
      const done = Array.from({ length: 200 }, () => schedule("pkg"));
      await finishOne();
      await finishOne();
      expect(await Promise.all(done)).toEqual(Array(200).fill(true));
      expect(log).toEqual(["start pkg", "end pkg", "start pkg", "end pkg"]);
   });

   it("starts the trailing reload after the last event, so it reads the burst's last write", async () => {
      const { log, reload, finishOne } = gatedReload();
      const schedule = coalescedReloads(reload);
      const first = schedule("pkg");
      const last = schedule("pkg");
      log.push("last event");
      await finishOne();
      await finishOne();
      await Promise.all([first, last]);
      expect(log).toEqual([
         "start pkg",
         "last event",
         "end pkg",
         "start pkg",
         "end pkg",
      ]);
   });

   it("keeps packages apart and starts a fresh reload for an event after the run ended", async () => {
      const { log, reload, finishOne } = gatedReload();
      const schedule = coalescedReloads(reload);
      const a = schedule("a");
      const b = schedule("b");
      await finishOne();
      await finishOne();
      await Promise.all([a, b]);
      expect(log).toEqual(["start a", "start b", "end a", "end b"]);
      const again = schedule("a");
      await finishOne();
      await again;
      expect(log.slice(4)).toEqual(["start a", "end a"]);
   });
});

describe("which package a watched file belongs to", () => {
   const env = path.join(root, "env");
   const at = (...segments: string[]) => path.join(env, ...segments);

   it("is the first folder under the environment", () => {
      expect(watchedPackageOf(env, at("sales", "model.malloy"))).toBe("sales");
      expect(watchedPackageOf(env, at("sales", "sub", "a.malloy"))).toBe(
         "sales",
      );
   });

   it("is none for a file at the environment root, or outside it", () => {
      expect(watchedPackageOf(env, at("model.malloy"))).toBeNull();
      expect(
         watchedPackageOf(env, path.join(root, "x", "a.malloy")),
      ).toBeNull();
   });

   it("is none under the server's own directories, which an install writes and removes", () => {
      for (const dir of [
         ".retired",
         ".staging",
         ".legacy",
         ".install-records",
         ".storage-destinations",
      ]) {
         expect(
            watchedPackageOf(env, at(dir, "sales-1234", "model.malloy")),
         ).toBeNull();
      }
   });

   it("does not watch a dot-directory at the environment root at all", () => {
      const dir = { isFile: () => false } as fs.Stats;
      const file = { isFile: () => true } as fs.Stats;
      expect(ignoredByWatch(env, at(".retired"))).toBe(true);
      expect(ignoredByWatch(env, at(".retired"), dir)).toBe(true);
      expect(ignoredByWatch(env, at("sales"), dir)).toBe(false);
      // Inside a package, the extension decides, as before.
      expect(ignoredByWatch(env, at("sales", "model.malloy"), file)).toBe(
         false,
      );
      expect(ignoredByWatch(env, at("sales", "notes.bin"), file)).toBe(true);
      // Not read, but its add or delete refreshes the package's warnings.
      expect(ignoredByWatch(env, at("sales", "old.malloynb"), file)).toBe(
         false,
      );
   });
});

describe("a watched package's file, read from its source directory", () => {
   const env = path.join(root, "env");
   const source = path.join(root, "author", "sales");
   const live = new Map([["sales", source]]);

   it("belongs to the package whose source directory holds it, by its path there", () => {
      expect(
         locateWatched(env, live, path.join(source, "sub", "a.malloy")),
      ).toEqual({
         packageName: "sales",
         packageRoot: source,
         within: ["sub", "a.malloy"],
      });
      // The directory itself, and a sibling that shares its name's prefix, are not.
      expect(locateWatched(env, live, source)).toBeNull();
      expect(
         locateWatched(env, live, path.join(`${source}-old`, "a.malloy")),
      ).toBeNull();
   });

   it("still finds any other package by its folder under the environment", () => {
      expect(
         locateWatched(env, live, path.join(env, "orders", "m.malloy")),
      ).toEqual({
         packageName: "orders",
         packageRoot: path.join(env, "orders"),
         within: ["m.malloy"],
      });
   });

   it("skips a folder under the environment named for a watched package: an older release's link to the source, watched at its root instead", () => {
      const viaLink = path.join(env, "sales", "m.malloy");
      expect(locateWatched(env, live, viaLink)).toBeNull();
      expect(shadowedByLiveRoot(env, live, path.join(env, "sales"))).toBe(true);
      expect(shadowedByLiveRoot(env, live, viaLink)).toBe(true);
      expect(shadowedByLiveRoot(env, live, path.join(env, "orders"))).toBe(
         false,
      );
      expect(shadowedByLiveRoot(env, live, path.join(source, "m.malloy"))).toBe(
         false,
      );
   });
});

describe("WatchModeController with a real watcher", () => {
   it("reloads a watched package for a model saved in its source directory, outside the environment, and once for an older release's link to it", async () => {
      const envDir = fs.mkdtempSync(path.join(root, "env-"));
      const source = fs.realpathSync(
         fs.mkdtempSync(path.join(root, "author-")),
      );
      // An older release's watch mount: a link (a junction on Windows) at
      // the package's folder, to the same source.
      fs.symlinkSync(
         source,
         path.join(envDir, "sales"),
         process.platform === "win32" ? "junction" : "dir",
      );
      const reloaded: string[] = [];
      const environment = {
         getEnvironmentPath: () => envDir,
         getLiveRoots: () => new Map([["sales", source]]),
         isLive: (name: string) => name === "sales",
         getLoadedPackages: () => [],
         getPackage: async (name: unknown) => {
            reloaded.push(String(name));
            return {};
         },
      };
      const controller = new WatchModeController(
         fakeOf<PackageLookup & { serverRootPath: string }>({
            serverRootPath: root,
            getEnvironment: async () => environment,
         }),
      );
      try {
         await controller.ensureWatching("live-env");
         await new Promise<void>((resolve) =>
            controller.watcher!.once("ready", () => resolve()),
         );
         const changes: WatchedChange[] = [];
         controller.events.on("live-env/sales", (change: WatchedChange) => {
            if (change.kind !== "unlink") changes.push(change);
         });
         const model = path.join(source, "m.malloy");
         const writes = await writeUntil(
            model,
            "source: a is duckdb.table('a')\n",
            () => changes.length > 0,
         );
         await new Promise((resolve) => setTimeout(resolve, 300));
         expect(changes[0]).toMatchObject({
            path: model,
            packagePath: "m.malloy",
         });
         // Never through the link as well: once per event its writes raised.
         expect(changes.every((c) => c.path === model)).toBe(true);
         expect(reloaded.filter((name) => name !== "sales")).toEqual([]);
         expect(reloaded.length).toBeLessThanOrEqual(
            writes * EVENTS_PER_SAVE + (writes - 1),
         );
      } finally {
         await controller.watcher?.close();
      }
   }, 10_000);

   it("stops reloading a watched package once it is deleted, though its source directory is still watched", async () => {
      const envDir = fs.mkdtempSync(path.join(root, "env-"));
      const source = fs.realpathSync(
         fs.mkdtempSync(path.join(root, "author-")),
      );
      let live = true;
      const reloaded: string[] = [];
      const environment = {
         getEnvironmentPath: () => envDir,
         getLiveRoots: () => new Map([["sales", source]]),
         isLive: (name: string) => live && name === "sales",
         getLoadedPackages: () => [],
         getPackage: async (name: unknown) => {
            reloaded.push(String(name));
            return {};
         },
      };
      const controller = new WatchModeController(
         fakeOf<PackageLookup & { serverRootPath: string }>({
            serverRootPath: root,
            getEnvironment: async () => environment,
         }),
      );
      try {
         await controller.ensureWatching("live-env");
         await new Promise<void>((resolve) =>
            controller.watcher!.once("ready", () => resolve()),
         );
         const changes: WatchedChange[] = [];
         controller.events.on("live-env/sales", (change: WatchedChange) => {
            changes.push(change);
         });
         const model = path.join(source, "m.malloy");
         await writeUntil(
            model,
            "source: a is duckdb.table('a')\n",
            () => changes.length > 0,
         );
         await new Promise((resolve) => setTimeout(resolve, 300));
         // Deleted: the watcher still holds its source directory.
         live = false;
         const seen = { changes: changes.length, reloaded: reloaded.length };
         fs.writeFileSync(model, "source: b is duckdb.table('b')\n");
         await new Promise((resolve) => setTimeout(resolve, 800));
         expect(changes.length).toBe(seen.changes);
         expect(reloaded.length).toBe(seen.reloaded);
      } finally {
         await controller.watcher?.close();
      }
   }, 10_000);

   it("reloads the package of a changed model, and never recompiles the server's own .retired folder", async () => {
      const envDir = fs.mkdtempSync(path.join(root, "env-"));
      fs.mkdirSync(path.join(envDir, "sales"));
      fs.mkdirSync(path.join(envDir, ".retired", "x"), { recursive: true });
      const reloaded: string[] = [];
      const environment = {
         getEnvironmentPath: () => envDir,
         getLiveRoots: () => new Map(),
         getLoadedPackages: () => [],
         getPackage: async (name: unknown) => {
            reloaded.push(String(name));
            return {};
         },
      };
      const controller = new WatchModeController(
         fakeOf<PackageLookup & { serverRootPath: string }>({
            serverRootPath: root,
            getEnvironment: async () => environment,
         }),
      );
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      try {
         await controller.ensureWatching("retired-wiring-marker");
         await new Promise<void>((resolve) =>
            controller.watcher!.once("ready", () => resolve()),
         );
         // The retired file first: were it watched, its event would be
         // delivered before the real package's.
         fs.writeFileSync(
            path.join(envDir, ".retired", "x", "m.malloy"),
            "source: a is duckdb.table('a')\n",
         );
         // Announced once its recompile is done; a retry's removal (see writeUntil) is not the save.
         let saved = false;
         controller.events.on(
            "retired-wiring-marker/sales",
            ({ kind }: { kind: string }) => {
               if (kind !== "unlink") saved = true;
            },
         );
         const writes = await writeUntil(
            path.join(envDir, "sales", "m.malloy"),
            "source: a is duckdb.table('a')\n",
            () => saved,
         );
         // Let any event for the retired file settle, bounded.
         await new Promise((resolve) => setTimeout(resolve, 300));
         // Only the package's own file recompiles, once per event its writes, and the removals between them, raised.
         expect(reloaded.length).toBeGreaterThanOrEqual(1);
         expect(reloaded.length).toBeLessThanOrEqual(
            writes * EVENTS_PER_SAVE + (writes - 1),
         );
         expect(reloaded.filter((name) => name !== "sales")).toEqual([]);
         // A watched .retired would reach reloadPackage, which refuses the
         // name and logs the failure.
         expect(linesMentioning(error, "retired-wiring-marker")).toEqual([]);
      } finally {
         error.mockRestore();
         await controller.watcher?.close();
      }
   }, 10_000);
});
