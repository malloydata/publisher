// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A memory limit the kernel enforces on the server. The server runs in a
// container that does nothing else: the harness's own version of Bun, the
// host's network, and every folder it reads or writes mounted from the host,
// so no database or spill file is on the container's own filesystem.

import { spawn, spawnSync, type Subprocess } from "bun";
import { cpSync, existsSync, mkdirSync } from "fs";
import os from "os";
import path from "path";
import { parseProc, type ProcSample } from "./proc.ts";

const IMAGE = `oven/bun:${Bun.version}-slim`;
const REPO = path.resolve(import.meta.dir, "../../../../..");
/** On every container, so that what a killed run leaves can be found: load-test.yml removes it. */
const LABEL = `publisher-load=${process.env.GITHUB_RUN_ID ?? process.pid}`;

/** Read inside the container, once a second: its cgroup, then the server, which is process 1. */
const WATCH = `cd /sys/fs/cgroup && while cat memory.stat memory.events; do
echo @; cat /proc/1/status; echo @; cat /proc/1/stat; echo @@; sleep 1; done`;

/** Readings come once a second; none for this long means that they stopped. */
const STALE_MS = 10_000;

const docker = (...args: string[]) =>
   spawnSync(["docker", ...args], { stdout: "pipe", stderr: "pipe" });

const live = new Set<string>();
process.on("exit", () => {
   for (const name of live) docker("rm", "-f", "-v", name);
});

let made = 0;

export class MemoryLimit {
   private readonly name = `publisher-load-${process.pid}-${++made}`;
   private watcher?: Subprocess<"ignore", "pipe", "ignore">;
   private oomKills = 0;
   private readAt = 0;
   private most = 0;
   /** The server's own figures, as last read. */
   last: ProcSample = {};

   private constructor(
      private readonly bytes: number,
      private readonly tmp: string,
      private readonly dataDir: string,
   ) {}

   /** Why no limit can be made here, or undefined. */
   static missing(): string | undefined {
      if (process.platform !== "linux") return "needs Linux";
      if (!Bun.which("docker")) return "needs Docker";
      const info = docker("info", "--format", "{{.CgroupVersion}}");
      const version = info.stdout.toString().trim();
      if (info.exitCode !== 0) return "needs a Docker that answers";
      if (version !== "2") return `needs cgroup v2; Docker has v${version}`;
      if (
         docker("image", "inspect", IMAGE).exitCode !== 0 &&
         docker("pull", "-q", IMAGE).exitCode !== 0
      ) {
         return `needs ${IMAGE}, which Docker could not pull`;
      }
      return undefined;
   }

   /** `tmp` and `dataDir` hold every folder the server uses outside the repository. */
   static create(bytes: number, tmp: string, dataDir: string): MemoryLimit {
      // DuckDB keeps its extensions in the home folder. Bring the host's, so
      // that a start under the limit downloads none.
      const home = path.join(tmp, "home");
      const extensions = path.join(os.homedir(), ".duckdb", "extensions");
      if (!existsSync(home)) {
         mkdirSync(home);
         if (existsSync(extensions)) {
            cpSync(extensions, path.join(home, ".duckdb", "extensions"), {
               recursive: true,
            });
         }
      }
      return new MemoryLimit(bytes, tmp, dataDir);
   }

   /** What to put before a server's command to run it inside the limit, with `env`. */
   wrap(cwd: string, env: Record<string, string>): string[] {
      live.add(this.name);
      const home = path.join(this.tmp, "home");
      const inside = { ...env, HOME: home, TMPDIR: this.tmp };
      const folder = (dir: string, mode: string): string[] => [
         "--volume",
         `${dir}:${dir}:${mode}`,
      ];
      return [
         "docker",
         "run",
         ...["--name", this.name, "--label", LABEL],
         ...["--memory", String(this.bytes), "--memory-swap"],
         String(this.bytes),
         ...["--network", "host", "--workdir", cwd],
         ...["--user", `${process.getuid!()}:${process.getgid!()}`],
         ...["--security-opt", "no-new-privileges", "--cap-drop", "ALL"],
         ...folder(REPO, "ro"),
         ...folder(this.dataDir, "ro"),
         ...folder(this.tmp, "rw"),
         ...Object.entries(inside).flatMap(([k, v]) => ["--env", `${k}=${v}`]),
         ...["--entrypoint", "", IMAGE],
      ];
   }

   /** Start reading the container's memory. Its server must be up. */
   watch(): void {
      this.watcher = spawn(["docker", "exec", this.name, "sh", "-c", WATCH], {
         stdin: "ignore",
         stdout: "pipe",
         stderr: "ignore",
      });
      const { stdout } = this.watcher;
      void (async () => {
         let text = "";
         const decoder = new TextDecoder();
         for await (const chunk of stdout) {
            const parts = (
               text + decoder.decode(chunk, { stream: true })
            ).split("@@\n");
            text = parts.pop()!;
            parts.forEach((p) => this.read(p));
         }
      })();
   }

   private read(sample: string): void {
      const [cgroup, status, stat] = sample.split("@\n") as [
         string,
         string,
         string,
      ];
      const of = (k: string): number =>
         Number(new RegExp(`^${k} (\\d+)`, "m").exec(cgroup)?.[1] ?? 0);
      this.readAt = Date.now();
      this.most = Math.max(
         this.most,
         of("anon") + of("kernel") + of("shmem") - of("slab_reclaimable"),
      );
      this.oomKills = of("oom_kill");
      this.last = parseProc(status, stat);
   }

   /**
    * The most memory that could not be dropped (so not the page cache, which
    * fills any limit) since the server was ready; undefined when the readings
    * stopped, since a later peak would have gone unseen.
    */
   peakBytes(): number | undefined {
      const reading = this.most > 0 && Date.now() - this.readAt < STALE_MS;
      return reading ? this.most : undefined;
   }

   /** Whether the kernel killed anything here for want of memory, as the container says. */
   killed(): boolean {
      const state = docker("inspect", "-f", "{{.State.OOMKilled}}", this.name);
      return this.oomKills > 0 || state.stdout.toString().trim() === "true";
   }

   remove(): void {
      this.watcher?.kill();
      docker("rm", "-f", "-v", this.name);
      live.delete(this.name);
   }
}
