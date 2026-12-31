// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it, setDefaultTimeout } from "bun:test";
import { spawnSync } from "node:child_process";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  fileChecksum,
  MIGRATIONS_PATH,
  run,
  scanMigrations,
} from "./renumber-migrations.mjs";

const REPO_MIGRATIONS = path.join(import.meta.dir, "..", "..", MIGRATIONS_PATH);

const dirs: string[] = [];
afterEach(() => {
  for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true });
});

function camel(name: string) {
  return name.replace(/_([a-z0-9])/g, (_, c) => c.toUpperCase());
}

/**
 * A scratch repository holding a migrations directory in the repository's
 * layout: `index.ts`, `checksums.ts` (in the generator's format) and one file
 * per migration.
 */
function repository() {
  const root = mkdtempSync(path.join(tmpdir(), "renumber-migrations-spec-"));
  dirs.push(root);
  const dir = path.join(root, MIGRATIONS_PATH);
  mkdirSync(dir, { recursive: true });
  const git = (...args: string[]) => {
    const r = spawnSync("git", args, { cwd: root, encoding: "utf8" });
    if (r.status !== 0) throw new Error(`git ${args.join(" ")}: ${r.stderr}`);
    return r.stdout.trim();
  };
  git("init", "-q", "-b", "main");
  git("config", "user.email", "t@example.test");
  git("config", "user.name", "T");
  git("config", "commit.gpgsign", "false");
  // As on a Windows runner: a checkout or merge writes the files CRLF.
  git("config", "core.autocrlf", "true");
  writeFileSync(
    path.join(dir, "migration.ts"),
    "export interface Migration { id: number; name: string }\n",
  );
  writeFileSync(path.join(dir, "guards.ts"), "export const guard = 1;\n");

  /** Write the migrations `labels` (`0001_name`), with index.ts and checksums.ts to match. */
  const write = (labels: string[], ids: Record<string, number> = {}) => {
    for (const { label } of scanMigrations(dir)) {
      if (!labels.includes(label)) rmSync(path.join(dir, `${label}.ts`));
    }
    for (const label of labels) {
      const name = label.slice(5);
      const id = ids[label] ?? Number(label.slice(0, 4));
      writeFileSync(
        path.join(dir, `${label}.ts`),
        `import { guard } from "./guards";\nimport type { Migration } from "./migration";\n\nexport const ${camel(name)}: Migration = {\n   id: ${id},\n   name: "${name}",\n};\n`,
      );
    }
    const imports = labels.map(
      (l) => `import { ${camel(l.slice(5))} } from "./${l}";`,
    );
    writeFileSync(
      path.join(dir, "index.ts"),
      `// Copyright\n\n${imports.join("\n")}\nimport type { Migration } from "./migration";\n\nexport const MIGRATIONS: readonly Migration[] = [\n${labels.map((l) => `   ${camel(l.slice(5))},`).join("\n")}\n];\n`,
    );
    const sums = labels
      .map((l) => `   "${l}":\n      "${fileChecksum(dir, `${l}.ts`)}",`)
      .join("\n");
    writeFileSync(
      path.join(dir, "checksums.ts"),
      `// header\n\nexport const MIGRATION_CHECKSUMS: Readonly<Record<string, string>> = {\n${sums}\n};\n\nexport const MIGRATION_PREVIOUS_CHECKSUMS: Readonly<\n   Record<string, readonly string[]>\n> = {};\n`,
    );
  };
  const commit = (message: string) => {
    git("add", "-A");
    git("commit", "-q", "-m", message);
  };
  return { root, dir, git, write, commit };
}

function labels(dir: string) {
  return scanMigrations(dir).map((e: { label: string }) => e.label);
}

describe("renumber-migrations", () => {
  // Many git starts per test, which a Windows runner is slow at: up to 3.3 s.
  setDefaultTimeout(30_000);

  it("computes the checksum this repository's generator records, for every committed migration", () => {
    const recorded = readFileSync(
      path.join(REPO_MIGRATIONS, "checksums.ts"),
      "utf8",
    );
    for (const { label, file } of scanMigrations(REPO_MIGRATIONS)) {
      const want = new RegExp(`"${label}":\\s*"([0-9a-f]{64})"`).exec(
        recorded,
      )?.[1];
      expect({ label, sum: fileChecksum(REPO_MIGRATIONS, file) }).toEqual({
        label,
        sum: want,
      });
    }
  });

  it("--check passes a tree numbered once each, and changes nothing", () => {
    const r = repository();
    r.write(["0001_a", "0002_b"]);
    r.commit("base");
    const before = readFileSync(path.join(r.dir, "index.ts"), "utf8");
    const result = run(["--check"], r.root);
    expect(result.code).toBe(0);
    expect(readFileSync(path.join(r.dir, "index.ts"), "utf8")).toBe(before);
  });

  it("--check reports a shared number, a skipped number and a wrong id, and exits 1 without writing", () => {
    const r = repository();
    r.write(["0001_a", "0002_b", "0002_c", "0004_d", "0005_e"], {
      "0005_e": 7,
    });
    r.commit("broken");
    const result = run(["--check"], r.root);
    expect(result.code).toBe(1);
    const text = result.err.join("\n");
    expect(text).toContain("0002 is shared by 0002_b, 0002_c");
    expect(text).toContain("0003 is skipped");
    expect(text).toContain("0005_e.ts: its id is 7, its name says 5");
    expect(labels(r.dir)).toEqual([
      "0001_a",
      "0002_b",
      "0002_c",
      "0004_d",
      "0005_e",
    ]);
  });

  it("moves a duplicate the base does not hold to follow the base, updating its id, index.ts and checksums.ts", () => {
    const r = repository();
    r.write(["0001_a"]);
    r.commit("released");
    r.git("tag", "v0.1.0");
    r.write(["0001_a", "0002_b", "0003_on_base"]);
    r.commit("release branch before the merge");
    // The merged PR also wrote 0003, the next number it saw.
    r.write(["0001_a", "0002_b", "0003_merged", "0003_on_base"]);
    r.commit("merge the PR");

    const result = run([], r.root);
    expect(result.err).toEqual([]);
    expect(result.code).toBe(0);
    expect(result.out[0]).toBe("renumbered 0003_merged -> 0004_merged");
    expect(labels(r.dir)).toEqual([
      "0001_a",
      "0002_b",
      "0003_on_base",
      "0004_merged",
    ]);
    const moved = readFileSync(path.join(r.dir, "0004_merged.ts"), "utf8");
    expect(moved).toContain("id: 4,");

    const index = readFileSync(path.join(r.dir, "index.ts"), "utf8");
    expect(index).toContain('import { merged } from "./0004_merged";');
    expect(index).not.toContain("0003_merged");
    // MIGRATIONS lists the moved migration last, in id order.
    expect(index).toMatch(/onBase,\n {3}merged,\n\];/);

    const sums = readFileSync(path.join(r.dir, "checksums.ts"), "utf8");
    expect(sums).not.toContain("0003_merged");
    expect(sums).toContain(
      `"0004_merged":\n      "${fileChecksum(r.dir, "0004_merged.ts")}",`,
    );
    expect(sums).toContain("MIGRATION_PREVIOUS_CHECKSUMS");
    expect(run(["--check"], r.root).code).toBe(0);

    // A second run changes nothing.
    r.commit("renumbered");
    const again = run([], r.root);
    expect(again).toEqual({ code: 0, out: ["nothing to renumber"], err: [] });
    expect(r.git("status", "--porcelain")).toBe("");
  });

  it("refuses to renumber when no v* tag is present", () => {
    const r = repository();
    r.write(["0001_a"]);
    r.commit("base");
    r.write(["0001_a", "0001_b"]);
    r.commit("merge");
    const result = run([], r.root);
    expect(result.code).toBe(2);
    expect(result.err.join("\n")).toContain("no v* tag holds a migration");
    expect(labels(r.dir)).toEqual(["0001_a", "0001_b"]);
  });

  it("closes a skipped number, and reads the base from HEAD while a merge is in progress", () => {
    const r = repository();
    r.write(["0001_a", "0002_b"]);
    r.commit("base");
    r.git("tag", "v0.1.0");
    r.git("checkout", "-q", "-b", "pr");
    r.write(["0001_a", "0002_b", "0004_skipped"]);
    r.commit("a PR that skipped 0003");
    r.git("checkout", "-q", "main");
    r.git("merge", "-q", "--no-ff", "--no-commit", "pr");
    expect(existsSync(path.join(r.root, ".git", "MERGE_HEAD"))).toBe(true);

    const result = run([], r.root);
    expect(result.code).toBe(0);
    expect(result.out[0]).toBe("renumbered 0004_skipped -> 0003_skipped");
    expect(labels(r.dir)).toEqual(["0001_a", "0002_b", "0003_skipped"]);
  });

  it("refuses to move a migration a v* tag holds, and changes nothing", () => {
    const r = repository();
    r.write(["0001_a"]);
    r.commit("base");
    r.git("checkout", "-q", "-b", "release");
    r.write(["0001_a", "0002_on_release_branch"]);
    r.commit("release branch");
    r.git("checkout", "-q", "main");
    r.write(["0001_a", "0002_patched"]);
    r.commit("a patch on main");
    r.git("tag", "v0.1.1");
    r.git("checkout", "-q", "release");
    r.write(["0001_a", "0002_on_release_branch", "0002_patched"]);
    r.commit("main merged into the release branch");

    const result = run([], r.root);
    expect(result.code).toBe(2);
    const text = result.err.join("\n");
    expect(text).toContain("0002_patched (in v0.1.1) -> 0003_patched");
    expect(text).toContain("--base origin/main");
    expect(labels(r.dir)).toContain("0002_patched");

    // With main as the base, the release branch's own migration moves.
    const fixed = run(["--base", "v0.1.1"], r.root);
    expect(fixed.code).toBe(0);
    expect(labels(r.dir)).toEqual([
      "0001_a",
      "0002_patched",
      "0003_on_release_branch",
    ]);
  });
  it("refuses a --base git cannot resolve, and changes nothing", () => {
    const r = repository();
    r.write(["0001_a"]);
    r.commit("base");
    r.git("tag", "v0.1.0");
    r.write(["0001_a", "0002_z", "0002_b"]);
    r.commit("merge");
    const result = run(["--base", "origin/mian"], r.root);
    expect(result.code).toBe(2);
    expect(result.err.join("\n")).toContain(
      "--base origin/mian is not a commit here",
    );
    expect(labels(r.dir)).toEqual(["0001_a", "0002_b", "0002_z"]);
  });

  it("reports a renumber that stopped part way instead of finding nothing to do", () => {
    const r = repository();
    r.write(["0001_a", "0002_b"]);
    r.commit("base");
    // The file moved, but index.ts and checksums.ts still name the old label.
    rmSync(path.join(r.dir, "0002_b.ts"));
    writeFileSync(
      path.join(r.dir, "0003_b.ts"),
      readFileSync(path.join(r.dir, "0001_a.ts"), "utf8").replace(
        "id: 1",
        "id: 3",
      ),
    );
    writeFileSync(path.join(r.dir, ".renumber-0002_c.tmp"), "");
    const check = run(["--check"], r.root);
    expect(check.code).toBe(1);
    const again = run([], r.root);
    expect(again.code).toBe(2);
    const text = again.err.join("\n");
    expect(text).toContain("index.ts names 0002_b, which has no file");
    expect(text).toContain("checksums.ts does not name 0003_b");
    expect(text).toContain(".renumber-0002_c.tmp is left from a renumber");
    expect(text).toContain("git restore --");
    // git restore leaves the untracked files the stopped run created: named.
    expect(text).toContain(
      "delete the files the renumber created (.renumber-0002_c.tmp, 0003_b.ts)",
    );
    // A hand edit in progress is told how to finish it instead.
    expect(check.err.join("\n")).toContain(
      "If you are adding or renaming a migration by hand",
    );
  });
});
