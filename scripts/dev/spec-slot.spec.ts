// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  realpathSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

// spec-slot.sh queues local spec runs from parallel agents on one machine.
// These run it against a scratch SPEC_SLOT_DIR with a 0.1 s poll. Each queued
// command touches started-<id>, records which runs had already finished
// (seen-<id>), sleeps, then touches done-<id>; whether a run started before or
// after another finished is read from those files, not from timing.

const SCRIPT = path.join(import.meta.dir, "spec-slot.sh");
const STEP =
  'touch "$0/started-$1"; ls "$0" | grep "^done-" > "$0/seen-$1" || true; sleep "$2"; touch "$0/done-$1"';

let root = "";
let slots = "";
let out = "";

beforeEach(() => {
  root = realpathSync(mkdtempSync(path.join(tmpdir(), "spec-slot-")));
  slots = path.join(root, "slots");
  out = path.join(root, "out");
  mkdirSync(out);
});
afterEach(() => rmSync(root, { recursive: true, force: true }));

const env = (n: number) => ({
  ...process.env,
  SPEC_SLOT_DIR: slots,
  SPEC_SLOTS: String(n),
  SPEC_SLOT_POLL: "0.1",
});

function queue(n: number, id: string, secs: number, exclusive = false) {
  const args = [SCRIPT, "run", ...(exclusive ? ["--exclusive"] : []), "--"];
  return Bun.spawn(["bash", ...args, "sh", "-c", STEP, out, id, `${secs}`], {
    env: env(n),
    stdout: "pipe",
    stderr: "pipe",
  });
}

async function started(...ids: string[]) {
  for (let i = 0; i < 200; i++) {
    if (ids.every((id) => existsSync(path.join(out, `started-${id}`)))) return;
    await Bun.sleep(25);
  }
  throw new Error(`never started: ${ids.join(", ")}`);
}

const seen = (id: string) =>
  readFileSync(path.join(out, `seen-${id}`), "utf8")
    .split("\n")
    .filter(Boolean);

const status = (n: number) =>
  spawnSync("bash", [SCRIPT, "status"], { env: env(n), encoding: "utf8" })
    .stdout;

// A pid that existed and has exited.
function deadPid(): number {
  const r = spawnSync("sh", ["-c", "echo $$"], { encoding: "utf8" });
  return Number(r.stdout.trim());
}

describe.skipIf(process.platform === "win32")("spec-slot.sh", () => {
  it("makes a fourth plain run on three slots wait for a free one", async () => {
    const first = ["a", "b", "c"].map((id) => queue(3, id, 3));
    await started("a", "b", "c");
    expect(status(3)).not.toMatch(/^slot \d: free/m);
    const fourth = queue(3, "d", 0);
    await Bun.sleep(400);
    expect(existsSync(path.join(out, "started-d"))).toBe(false);
    const codes = await Promise.all([...first, fourth].map((p) => p.exited));
    expect(codes).toEqual([0, 0, 0, 0]);
    expect(["a", "b", "c"].map(seen)).toEqual([[], [], []]);
    expect(seen("d").length).toBeGreaterThanOrEqual(1);
  }, 20_000);

  it("serializes exclusive runs while a plain run goes beside them", async () => {
    const a = queue(3, "a", 3, true);
    await started("a");
    expect(status(3)).toContain(`postgres lock: ${a.pid} `);
    const b = queue(3, "b", 0, true);
    const plain = queue(3, "p", 0);
    expect(await Promise.all([a.exited, b.exited, plain.exited])).toEqual([
      0, 0, 0,
    ]);
    expect(seen("p")).not.toContain("done-a");
    expect(seen("b")).toContain("done-a");
    expect(status(3)).toContain("postgres lock: free");
  }, 20_000);

  it("keeps a failing command's exit code and frees its slot", () => {
    const r = spawnSync("bash", [SCRIPT, "run", "--", "sh", "-c", "exit 7"], {
      env: env(1),
      encoding: "utf8",
    });
    expect(r.status).toBe(7);
    expect(status(1)).toBe("slot 1: free\npostgres lock: free\n");
    expect(readdirSync(slots)).toEqual([]);
  });

  it("reclaims a slot and the Postgres lock whose owner is dead", () => {
    const dead = deadPid();
    for (const name of ["slot2", "pg"]) {
      mkdirSync(path.join(slots, name), { recursive: true });
      writeFileSync(path.join(slots, name, "owner"), `${dead} then gone\n`);
    }
    mkdirSync(path.join(slots, "slot1"), { recursive: true });
    writeFileSync(path.join(slots, "slot1", "owner"), `${process.pid} live\n`);

    const r = spawnSync("bash", [SCRIPT, "run", "--exclusive", "--", "true"], {
      env: env(2),
      encoding: "utf8",
      timeout: 10_000,
    });
    expect(r.status).toBe(0);
    expect(r.stderr).toContain(`${path.join(slots, "slot2")}`);
    expect(status(2)).toBe(
      `slot 1: ${process.pid} live\nslot 2: free\npostgres lock: free\n`,
    );
  });

  it("lets SIGINT stop the command, as it does outside the queue", () => {
    const r = spawnSync(
      "bash",
      [SCRIPT, "run", "--", "sh", "-c", "kill -INT $$; exit 0"],
      { env: env(1), encoding: "utf8" },
    );
    expect(r.status).toBe(130);
    expect(readdirSync(slots)).toEqual([]);
  });

  // The default size reads the machine through uname, sysctl, getconf and
  // docker. Stubs first on PATH stand in for all four, so no real figure is used.
  describe("default slots", () => {
    const GIB = 1024 ** 3;

    function slotCount(
      os: "Darwin" | "Linux",
      totalGiB: number,
      docker: string,
      override?: string,
    ): number {
      const bin = path.join(root, "bin");
      mkdirSync(bin, { recursive: true });
      const stub = (name: string, body: string) =>
        writeFileSync(path.join(bin, name), `#!/bin/sh\n${body}\n`, {
          mode: 0o755,
        });
      const pages = (totalGiB * GIB) / 4096;
      stub("uname", `echo ${os}`);
      stub("sysctl", os === "Darwin" ? `echo ${totalGiB * GIB}` : "exit 1");
      stub(
        "getconf",
        os === "Linux"
          ? `case "$1" in _PHYS_PAGES) echo ${pages} ;; *) echo 4096 ;; esac`
          : "exit 1",
      );
      stub("docker", docker);
      const e: Record<string, string | undefined> = {
        ...env(1),
        PATH: `${bin}:${process.env.PATH}`,
        SPEC_SLOTS: override,
      };
      if (override === undefined) delete e.SPEC_SLOTS;
      const r = spawnSync("bash", [SCRIPT, "status"], {
        env: e,
        encoding: "utf8",
      });
      expect(r.stderr).toBe("");
      expect(r.status).toBe(0);
      return r.stdout.match(/^slot \d+: /gm)?.length ?? 0;
    }
    const vm = (gib: number) => `echo ${gib * GIB}`;
    const NOT_RUNNING = "echo 0; echo 'Cannot connect' >&2; exit 1";

    it("subtracts Docker's VM on macOS", () => {
      expect(slotCount("Darwin", 48, vm(24))).toBe(2);
      expect(slotCount("Darwin", 48, NOT_RUNNING)).toBe(5);
    });

    it("subtracts no VM on Linux, where docker reports the host's memory", () => {
      expect(slotCount("Linux", 32, vm(32))).toBe(3);
    });

    it("stays between 1 and 6", () => {
      expect(slotCount("Darwin", 16, vm(8))).toBe(1);
      expect(slotCount("Linux", 4, NOT_RUNNING)).toBe(1);
      expect(slotCount("Linux", 256, NOT_RUNNING)).toBe(6);
    });

    it("is overridden by SPEC_SLOTS", () => {
      expect(slotCount("Darwin", 48, vm(24), "9")).toBe(9);
    });

    it("assumes half the machine when docker does not answer", () => {
      expect(slotCount("Darwin", 48, "exec sleep 30")).toBe(2);
    }, 20_000);
  });
});
