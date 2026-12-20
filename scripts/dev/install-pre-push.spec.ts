// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import {
  chmodSync,
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

// install-pre-push.sh writes a shim into the clone's hooks directory that runs
// the pushing worktree's own scripts/dev/pre-push.sh. These run both scripts
// in a scratch repository: the install is idempotent, shared by worktrees,
// never clobbers a hook it did not write, and the checks skip when asked to
// and when a push only deletes refs. They never run the real suites.

const INSTALL = path.join(import.meta.dir, "install-pre-push.sh");
const PRE_PUSH = path.join(import.meta.dir, "pre-push.sh");
const MARKER =
  "# publisher-pre-push: installed by scripts/dev/install-pre-push.sh";
const ZERO = "0".repeat(40);

// A hook runs with git's own variables set; a scratch repository must not
// inherit them, or its commands act on the repository being pushed.
const inherited = Object.fromEntries(
  Object.entries(process.env).filter(([k]) => !k.startsWith("GIT_")),
);
const env = {
  ...inherited,
  GIT_AUTHOR_NAME: "t",
  GIT_AUTHOR_EMAIL: "t@example.com",
  GIT_COMMITTER_NAME: "t",
  GIT_COMMITTER_EMAIL: "t@example.com",
  SKIP_PREPUSH: "",
};

function run(
  cmd: string,
  args: string[],
  cwd: string,
  input?: string,
  extra = {},
) {
  const r = spawnSync(cmd, args, {
    cwd,
    input,
    encoding: "utf8",
    env: { ...env, ...extra },
  });
  return { code: r.status, out: `${r.stdout}${r.stderr}` };
}

function repo(): string {
  const dir = realpathSync(mkdtempSync(path.join(tmpdir(), "pre-push-")));
  run("git", ["init", "-q", "-b", "main"], dir);
  writeFileSync(path.join(dir, "a.txt"), "a\n");
  run("git", ["add", "."], dir);
  run("git", ["commit", "-q", "-m", "a"], dir);
  return dir;
}

const hookOf = (dir: string) => path.join(dir, ".git", "hooks", "pre-push");

describe.skipIf(process.platform === "win32")("install-pre-push.sh", () => {
  it("installs an executable shim, and a second run changes nothing", () => {
    const dir = repo();
    expect(run("bash", [INSTALL], dir).code).toBe(0);
    const hook = hookOf(dir);
    const text = readFileSync(hook, "utf8");
    expect(text).toContain(MARKER);
    expect(statSync(hook).mode & 0o111).not.toBe(0);
    const again = run("bash", [INSTALL], dir);
    expect(again.code).toBe(0);
    expect(again.out).toContain("is current");
    expect(readFileSync(hook, "utf8")).toBe(text);
  });

  it("installs into the shared hooks directory from a linked worktree", () => {
    const dir = repo();
    const wt = path.join(dir, "..", `${path.basename(dir)}-wt`);
    run("git", ["worktree", "add", "-q", "-b", "side", wt], dir);
    expect(run("bash", [INSTALL], wt).code).toBe(0);
    expect(readFileSync(hookOf(dir), "utf8")).toContain(MARKER);
  });

  it("leaves a hook it did not write alone, even on --uninstall", () => {
    const dir = repo();
    const hook = hookOf(dir);
    writeFileSync(hook, "#!/bin/sh\necho mine\n");
    const r = run("bash", [INSTALL], dir);
    expect(r.code).toBe(0);
    expect(r.out).toContain("left alone");
    expect(run("bash", [INSTALL, "--uninstall"], dir).code).toBe(0);
    expect(readFileSync(hook, "utf8")).toBe("#!/bin/sh\necho mine\n");
  });

  it("removes its own hook on --uninstall", () => {
    const dir = repo();
    run("bash", [INSTALL], dir);
    expect(run("bash", [INSTALL, "--uninstall"], dir).code).toBe(0);
    expect(existsSync(hookOf(dir))).toBe(false);
  });

  it("the shim runs the worktree's pre-push.sh with git's stdin, and is a no-op without one", () => {
    const dir = repo();
    run("bash", [INSTALL], dir);
    const hook = hookOf(dir);
    expect(run(hook, ["origin", "url"], dir, "").code).toBe(0);
    mkdirSync(path.join(dir, "scripts", "dev"), { recursive: true });
    const stub = path.join(dir, "scripts", "dev", "pre-push.sh");
    writeFileSync(stub, '#!/bin/sh\necho "args $*"; cat; exit 3\n');
    chmodSync(stub, 0o755);
    const r = run(
      hook,
      ["origin", "url"],
      dir,
      "refs/heads/x abc refs/heads/x def\n",
    );
    expect(r.code).toBe(3);
    expect(r.out).toContain("args origin url");
    expect(r.out).toContain("refs/heads/x abc");
  });
});

describe.skipIf(process.platform === "win32")("pre-push.sh", () => {
  const withScript = () => {
    const dir = repo();
    mkdirSync(path.join(dir, "scripts", "dev"), { recursive: true });
    copyFileSync(PRE_PUSH, path.join(dir, "scripts", "dev", "pre-push.sh"));
    return dir;
  };
  const head = (dir: string) =>
    run("git", ["rev-parse", "HEAD"], dir).out.trim();

  it("skips every check under SKIP_PREPUSH=1", () => {
    const dir = withScript();
    const line = `refs/heads/main ${head(dir)} refs/heads/main ${ZERO}\n`;
    const r = run("bash", ["scripts/dev/pre-push.sh"], dir, line, {
      SKIP_PREPUSH: "1",
    });
    expect(r.code).toBe(0);
    expect(r.out).toContain("checks skipped");
  });

  it("runs nothing for a push that only deletes refs", () => {
    const dir = withScript();
    const line = `(delete) ${ZERO} refs/heads/gone ${head(dir)}\n`;
    const r = run("bash", ["scripts/dev/pre-push.sh"], dir, line);
    expect(r.code).toBe(0);
    expect(r.out).toContain("nothing pushed but deletions");
    expect(r.out).not.toContain("test:scripts");
  });

  it("checks HEAD with --head and no stdin", () => {
    const dir = withScript();
    const r = run("bash", ["scripts/dev/pre-push.sh", "--head"], dir, "");
    expect(r.code).toBe(1);
    expect(r.out).toContain("worktree-bootstrap.sh");
  });

  it("refuses the push, naming the bootstrap, when dependencies are missing", () => {
    const dir = withScript();
    const line = `refs/heads/main ${head(dir)} refs/heads/main ${ZERO}\n`;
    const r = run("bash", ["scripts/dev/pre-push.sh"], dir, line);
    expect(r.code).toBe(1);
    expect(r.out).toContain("worktree-bootstrap.sh");
    expect(r.out).toContain("SKIP_PREPUSH=1");
  });
});
