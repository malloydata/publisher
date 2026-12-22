// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  realpathSync,
  rmSync,
  statSync,
  symlinkSync,
  utimesSync,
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
  mkdirSync(slots, { mode: 0o700 });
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

const STAMP = "2026-01-02T03:04:05Z";

// Put `file` in `dir` and make the folder look two minutes old.
function plant(dir: string, file: string, text: string) {
  mkdirSync(dir, { recursive: true });
  writeFileSync(path.join(dir, file), text);
  const then = new Date(Date.now() - 120_000);
  utimesSync(dir, then, then);
}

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
      writeFileSync(path.join(slots, name, "owner"), `${dead} ${STAMP} gone\n`);
    }
    mkdirSync(path.join(slots, "slot1"), { recursive: true });
    writeFileSync(
      path.join(slots, "slot1", "owner"),
      `${process.pid} ${STAMP} live\n`,
    );

    const r = spawnSync("bash", [SCRIPT, "run", "--exclusive", "--", "true"], {
      env: env(2),
      encoding: "utf8",
      timeout: 10_000,
    });
    expect(r.status).toBe(0);
    expect(r.stderr).toContain(`${path.join(slots, "slot2")}`);
    expect(status(2)).toBe(
      `slot 1: ${process.pid} ${STAMP} live\nslot 2: free\npostgres lock: free\n`,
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

  it("refuses a pg or slot folder it did not make, and leaves it alone", () => {
    for (const [name, args] of [
      ["pg", ["--exclusive"]],
      ["slot1", []],
    ] as const) {
      const dir = path.join(slots, name);
      plant(dir, "data", "keep");
      const r = spawnSync("bash", [SCRIPT, "run", ...args, "--", "true"], {
        env: env(1),
        encoding: "utf8",
        timeout: 10_000,
      });
      expect(r.status).toBe(2);
      expect(r.stderr).toContain(`${dir} is not a slot this script made`);
      expect(readFileSync(path.join(dir, "data"), "utf8")).toBe("keep");
      rmSync(dir, { recursive: true });
    }
  });

  it("refuses a dead owner's folder that holds anything else", () => {
    const dir = path.join(slots, "slot1");
    plant(dir, "owner", `${deadPid()} ${STAMP} gone\n`);
    plant(dir, "data", "keep");
    const r = spawnSync("bash", [SCRIPT, "run", "--", "true"], {
      env: env(1),
      encoding: "utf8",
      timeout: 10_000,
    });
    expect(r.status).toBe(2);
    expect(readFileSync(path.join(dir, "data"), "utf8")).toBe("keep");
  });

  it("does not remove a file the command left in its slot", () => {
    const data = path.join(slots, "slot1", "data");
    const r = spawnSync("bash", [SCRIPT, "run", "--", "touch", data], {
      env: env(1),
      encoding: "utf8",
    });
    expect(r.status).toBe(0);
    expect(r.stderr).toContain("left in place");
    expect(existsSync(data)).toBe(true);
  });

  it("defaults to a folder of the user's own, with mode 700", () => {
    const e: Record<string, string | undefined> = { ...env(1), TMPDIR: root };
    delete e.SPEC_SLOT_DIR;
    const r = spawnSync("bash", ["-c", 'umask 0; bash "$0" status', SCRIPT], {
      env: e,
      encoding: "utf8",
    });
    expect(r.status).toBe(0);
    const dir = path.join(root, `publisher-spec-slots-${process.getuid?.()}`);
    expect(statSync(dir).mode & 0o777).toBe(0o700);
  });

  describe("refuses a slot folder", () => {
    const refusal = (dir: string) => {
      const r = spawnSync("bash", [SCRIPT, "status"], {
        env: { ...env(1), SPEC_SLOT_DIR: dir },
        encoding: "utf8",
      });
      expect(r.status).toBe(2);
      return r.stderr;
    };

    it("that is a symlink, with or without a trailing slash", () => {
      const link = path.join(root, "link");
      symlinkSync(slots, link);
      expect(refusal(link)).toContain("is a symlink");
      expect(refusal(`${link}/`)).toContain("is a symlink");
    });

    it("that others can write to", () => {
      for (const mode of [0o720, 0o702]) {
        chmodSync(slots, mode);
        expect(refusal(slots)).toContain("others can write to");
      }
    });

    // /tmp belongs to root.
    it.skipIf(process.getuid?.() === 0)("that someone else owns", () => {
      expect(refusal(realpathSync("/tmp"))).toContain("is not owned by you");
    });
  });

  // The owner of the only slot is this test, so the run waits, and holds the
  // Postgres lock meanwhile if it is exclusive.
  for (const exclusive of [false, true]) {
    for (const [signal, code] of [
      ["SIGTERM", 143],
      ["SIGINT", 130],
    ] as const) {
      it(`frees what ${exclusive ? "an exclusive" : "a plain"} run holds on ${signal} while it waits for a slot`, async () => {
        const live = `${process.pid} ${STAMP} live\n`;
        plant(path.join(slots, "slot1"), "owner", live);
        const run = queue(1, "a", 0, exclusive);
        let err = "";
        for await (const chunk of run.stderr) {
          err += new TextDecoder().decode(chunk);
          if (err.includes("waits for one of 1 slots")) break;
        }
        expect(status(1).includes(`postgres lock: ${run.pid} `)).toBe(
          exclusive,
        );
        run.kill(signal);
        expect(await run.exited).toBe(code);
        expect(status(1)).toBe(`slot 1: ${live}postgres lock: free\n`);
        expect(existsSync(path.join(out, "started-a"))).toBe(false);
      }, 20_000);
    }
  }

  it("does not take another process that got the command's pid for the run", () => {
    // This ps shows the command's pid in another group, with another parent.
    const bin = path.join(root, "bin");
    mkdirSync(bin);
    writeFileSync(
      path.join(bin, "ps"),
      '#!/bin/sh\necho "1 $(cat "$SPEC_SLOT_DIR/slot1/child") S 1"\n',
      { mode: 0o755 },
    );
    const r = spawnSync("bash", [SCRIPT, "run", "--", "true"], {
      env: {
        ...env(1),
        PATH: `${bin}:${process.env.PATH}`,
        SPEC_SLOT_GRACE: "0",
      },
      encoding: "utf8",
    });
    expect(r.status).toBe(0);
    expect(r.stderr).not.toContain("survived KILL");
    expect(readdirSync(slots)).toEqual([]);
  });

  // A grandchild that records its pid and, on TERM, stays until the test makes
  // `go`. Its parent dies on TERM at once, so it outlives it. Every loop here
  // ends by itself, within about 30 s or when the test's folder goes, so a
  // failed test leaves nothing running.
  const loop = (test: string) =>
    `i=0; while [ $i -lt 600 ] && [ -d "$0" ] && ${test}; do i=$((i + 1)); sleep 0.05; done`;
  const ANNOUNCE = 'echo $$ > "$0/gc.tmp"; mv "$0/gc.tmp" "$0/started-gc"';
  const STAYS = `trap 'touch "$0/term"; ${loop('[ ! -e "$0/go" ]')}; touch "$0/done-gc"; exit 0' TERM; ${ANNOUNCE}; ${loop(":")}`;
  const STUBBORN = `trap "" TERM; ${ANNOUNCE}; ${loop(":")}`;

  // A run of `sh`, whose child is the grandchild `script`, then `then`.
  const tree = (script: string, grace: number, then = "wait") =>
    Bun.spawn(
      [
        "bash",
        ...[SCRIPT, "run", "--", "sh", "-c"],
        `sh -c "$1" "$0" & ${loop('[ ! -e "$0/started-gc" ]')}; ${then}`,
        ...[out, script],
      ],
      {
        env: { ...env(1), SPEC_SLOT_GRACE: String(grace) },
        stdout: "ignore",
        stderr: "ignore",
      },
    );
  const grandchild = () =>
    Number(readFileSync(path.join(out, "started-gc"), "utf8"));
  // `ps` prints nothing for a pid that is gone; a zombie is gone too.
  const running = (pid: number) =>
    /^[^Z]/.test(
      spawnSync("ps", ["-o", "stat=", "-p", String(pid)], {
        encoding: "utf8",
      }).stdout.trim(),
    );
  async function appears(name: string) {
    for (let i = 0; i < 400; i++) {
      if (existsSync(path.join(out, name))) return;
      await Bun.sleep(25);
    }
    throw new Error(`never appeared: ${name}`);
  }

  for (const [signal, code] of [
    ["SIGTERM", 143],
    ["SIGINT", 130],
  ] as const) {
    it(`holds the slot after ${signal} until a grandchild has gone`, async () => {
      const run = tree(STAYS, 60);
      await appears("started-gc");
      run.kill(signal);
      await appears("term");
      // The parent is dead or dying and the grandchild is not: still taken.
      const next = queue(1, "next", 0);
      await Bun.sleep(400);
      expect(status(1)).toContain(`slot 1: ${run.pid} `);
      expect(existsSync(path.join(out, "started-next"))).toBe(false);
      writeFileSync(path.join(out, "go"), "");
      expect(await run.exited).toBe(code);
      expect(await next.exited).toBe(0);
      expect(seen("next")).toContain("done-gc");
      expect(readdirSync(slots)).toEqual([]);
    }, 20_000);
  }

  it("kills a grandchild that ignores TERM, then frees the slot", async () => {
    const run = tree(STUBBORN, 1);
    await appears("started-gc");
    run.kill("SIGTERM");
    expect(await run.exited).toBe(143);
    expect(running(grandchild())).toBe(false);
    expect(readdirSync(slots)).toEqual([]);
  }, 20_000);

  it("stops what a finished command left running, and keeps its exit code", async () => {
    const run = tree(STUBBORN, 1, "exit 3");
    expect(await run.exited).toBe(3);
    expect(running(grandchild())).toBe(false);
    expect(readdirSync(slots)).toEqual([]);
  }, 20_000);

  it("does not reclaim a dead owner's slot while a grandchild is left", async () => {
    const run = tree(STAYS, 60);
    await appears("started-gc");
    const command = Number(
      readFileSync(path.join(slots, "slot1", "child"), "utf8"),
    );
    run.kill("SIGKILL");
    await run.exited;
    process.kill(command, "SIGKILL");
    const next = queue(1, "next", 0);
    await Bun.sleep(400);
    expect(existsSync(path.join(out, "started-next"))).toBe(false);
    writeFileSync(path.join(out, "go"), "");
    process.kill(grandchild(), "SIGTERM");
    expect(await next.exited).toBe(0);
    expect(seen("next")).toContain("done-gc");
  }, 20_000);

  it("rejects a slot count with a leading zero", () => {
    const r = spawnSync("bash", [SCRIPT, "status"], {
      env: { ...env(1), SPEC_SLOTS: "00" },
      encoding: "utf8",
    });
    expect(r.status).toBe(2);
  });

  // The default size reads the machine through uname, sysctl, getconf, docker
  // and ps. Stubs first on PATH stand in for all of them, so no real figure is
  // used.
  describe("default slots", () => {
    const GIB = 1024 ** 3;

    function slotCount(
      os: "Darwin" | "Linux",
      totalGiB: number,
      docker: string,
      processes = "echo /sbin/launchd",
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
      stub("ps", processes);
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
      expect(slotCount("Darwin", 48, vm(24), undefined, "9")).toBe(9);
    });

    // The size is unknown in each of these; only the process list can say that
    // there is no VM.
    const VM_RUNS =
      "echo /System/Library/Frameworks/Virtualization.framework/Versions/A/XPCServices/com.apple.Virtualization.VirtualMachine.xpc/Contents/MacOS/com.apple.Virtualization.VirtualMachine";
    for (const [name, docker] of [
      ["is missing", "exit 127"],
      ["fails", "echo 'permission denied' >&2; exit 1"],
      ["reports no memory", "echo 0"],
      ["does not answer", "exec sleep 30"],
    ] as const) {
      it(`is 1 when docker ${name} and a VM is running`, () => {
        expect(slotCount("Darwin", 48, docker, VM_RUNS)).toBe(1);
      }, 20_000);
    }

    it("is 1 when neither docker nor the process list answers", () => {
      expect(slotCount("Darwin", 48, "exit 1", "exit 1")).toBe(1);
    });

    it("subtracts nothing when docker is missing and no VM is running", () => {
      expect(slotCount("Darwin", 48, "exit 127")).toBe(5);
    });
  });
});
