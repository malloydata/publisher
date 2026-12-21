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

// install-pre-push.sh opts one worktree in: a shim under its own git dir,
// named by a worktree-level core.hooksPath, that runs the pushing worktree's
// scripts/dev/pre-push.sh. These run both scripts in a scratch repository: the
// install is idempotent, touches no other worktree and never the shared hooks
// directory, and the checks skip when asked to and when a push only deletes
// refs. They never run the real suites.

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

const git = (dir: string, ...args: string[]) =>
  run("git", args, dir).out.trim();
const hookOf = (dir: string) =>
  path.join(
    git(dir, "rev-parse", "--absolute-git-dir"),
    "publisher-hooks",
    "pre-push",
  );
const sharedHook = (dir: string) => path.join(dir, ".git", "hooks", "pre-push");

describe.skipIf(process.platform === "win32")("install-pre-push.sh", () => {
  it("opts this worktree in through its own core.hooksPath, and a second run changes nothing", () => {
    const dir = repo();
    expect(run("bash", [INSTALL], dir).code).toBe(0);
    const hook = hookOf(dir);
    const text = readFileSync(hook, "utf8");
    expect(text).toContain(MARKER);
    expect(statSync(hook).mode & 0o111).not.toBe(0);
    expect(git(dir, "config", "--worktree", "--get", "core.hooksPath")).toBe(
      path.dirname(hook),
    );
    // Never the shared hooks directory.
    expect(existsSync(sharedHook(dir))).toBe(false);
    const again = run("bash", [INSTALL], dir);
    expect(again.code).toBe(0);
    expect(again.out).toContain("is current");
    expect(readFileSync(hook, "utf8")).toBe(text);
  });

  it("from a linked worktree, opts in that worktree only", () => {
    const dir = repo();
    const wt = path.join(dir, "..", `${path.basename(dir)}-wt`);
    run("git", ["worktree", "add", "-q", "-b", "side", wt], dir);
    expect(run("bash", [INSTALL], wt).code).toBe(0);
    expect(readFileSync(hookOf(wt), "utf8")).toContain(MARKER);
    expect(existsSync(sharedHook(dir))).toBe(false);
    // The main checkout runs no hook.
    expect(
      run("git", ["config", "--get", "core.hooksPath"], dir).out.trim(),
    ).toBe("");
  });

  it("leaves a worktree's own core.hooksPath alone", () => {
    const dir = repo();
    git(dir, "config", "extensions.worktreeConfig", "true");
    git(dir, "config", "--worktree", "core.hooksPath", "/elsewhere");
    const r = run("bash", [INSTALL], dir);
    expect(r.code).toBe(0);
    expect(r.out).toContain("left alone");
    expect(git(dir, "config", "--worktree", "--get", "core.hooksPath")).toBe(
      "/elsewhere",
    );
  });

  it("turns extensions.worktreeConfig on only when off, and off again on the last --uninstall", () => {
    const dir = repo();
    const wt = path.join(dir, "..", `${path.basename(dir)}-wt2`);
    run("git", ["worktree", "add", "-q", "-b", "side2", wt], dir);
    const ext = () =>
      run(
        "git",
        ["config", "--get", "extensions.worktreeConfig"],
        dir,
      ).out.trim();
    run("bash", [INSTALL], dir);
    run("bash", [INSTALL], wt);
    expect(ext()).toBe("true");
    // One worktree still opted in: the extension stays.
    run("bash", [INSTALL, "--uninstall"], dir);
    expect(ext()).toBe("true");
    run("bash", [INSTALL, "--uninstall"], wt);
    expect(ext()).toBe("");

    // Set by someone else: never turned off.
    const other = repo();
    git(other, "config", "extensions.worktreeConfig", "true");
    run("bash", [INSTALL], other);
    run("bash", [INSTALL, "--uninstall"], other);
    expect(
      run(
        "git",
        ["config", "--get", "extensions.worktreeConfig"],
        other,
      ).out.trim(),
    ).toBe("true");
  });

  it("--uninstall opts out, and removes an older shared shim but no other hook", () => {
    const dir = repo();
    run("bash", [INSTALL], dir);
    mkdirSync(path.dirname(sharedHook(dir)), { recursive: true });
    writeFileSync(sharedHook(dir), `#!/bin/sh\n${MARKER}\n`);
    expect(run("bash", [INSTALL, "--uninstall"], dir).code).toBe(0);
    expect(existsSync(hookOf(dir))).toBe(false);
    expect(existsSync(sharedHook(dir))).toBe(false);
    expect(
      run("git", ["config", "--worktree", "--get", "core.hooksPath"], dir).code,
    ).not.toBe(0);
    writeFileSync(sharedHook(dir), "#!/bin/sh\necho mine\n");
    expect(run("bash", [INSTALL, "--uninstall"], dir).code).toBe(0);
    expect(readFileSync(sharedHook(dir), "utf8")).toBe(
      "#!/bin/sh\necho mine\n",
    );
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
