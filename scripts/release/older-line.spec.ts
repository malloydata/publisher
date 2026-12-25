// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The one-time release from an older line: each condition that refuses it, the
// one case that passes, and that nothing differs when main holds no entry. The
// whole plan runs as the workflow runs it, on a real git history, with GitHub
// and npm answered by stand-ins.

import { afterAll, beforeAll, describe, expect, it as bunIt } from "bun:test";
import { execFileSync, spawnSync } from "node:child_process";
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
  distTagOf,
  entryForCommit,
  gateProblems,
  olderLineEntry,
  olderLineFacts,
  releaseProblems,
} from "./older-line.mjs";
import { parseEntry } from "./process-decisions.mjs";
import { nextRelease } from "./next-release.mjs";
import { publishTag } from "./publish-npm.mjs";
import { forward } from "./forward.mjs";
import { formatRecord } from "./record.mjs";
import { GATES } from "./statuses.mjs";

// Real git and node starts, which a Windows runner is slow at.
const it = (name: string, fn: () => unknown) => bunIt(name, fn, 60_000);

const ROOT = path.join(import.meta.dir, "../..");
const BOT = "malloy-publisher-ci-evidence[bot]";
const PROTECTED = ["deletion", "non_fast_forward", "pull_request"];

let dir: string;
let origin: string;
let clone: string;
/** The head of release/0.27, the commit a release would take. */
let head: string;
let mainHead: string;

let tick = 0;
const env = () => {
  tick += 1;
  const date = new Date(Date.UTC(2026, 11, 1, 0, tick)).toISOString();
  return {
    ...process.env,
    GIT_AUTHOR_NAME: "a",
    GIT_AUTHOR_EMAIL: "a@example.com",
    GIT_COMMITTER_NAME: "a",
    GIT_COMMITTER_EMAIL: "a@example.com",
    GIT_AUTHOR_DATE: date,
    GIT_COMMITTER_DATE: date,
  };
};
const gitIn = (cwd: string, ...args: string[]) =>
  execFileSync("git", args, {
    cwd,
    encoding: "utf8",
    env: env(),
    stdio: ["ignore", "pipe", "pipe"],
  }).trim();

function land(cwd: string, subject: string, files: Record<string, string>) {
  for (const [file, text] of Object.entries(files)) {
    mkdirSync(path.dirname(path.join(cwd, file)), { recursive: true });
    writeFileSync(path.join(cwd, file), text);
  }
  gitIn(cwd, "add", "-A");
  gitIn(cwd, "commit", "-q", "-m", subject);
  return gitIn(cwd, "rev-parse", "HEAD");
}

const entryText = (commit: string, over: Record<string, string> = {}) =>
  [
    "---",
    ...Object.entries({
      date: "2026-12-24",
      line: "0.27",
      version: "0.27.5",
      commit,
      why: "A user cannot move yet",
      evidence: "#1",
      ...over,
    }).map(([k, v]) => `${k}: ${v}`),
    "---",
    "",
  ].join("\n");
const entryOf = (commit: string, over: Record<string, string> = {}) =>
  parseEntry(
    "older-lines",
    `${over.version ?? "0.27.5"}.md`,
    entryText(commit, over),
  );
const entryFile = "docs/process-decisions/older-lines/0.27.5.md";

/** main at v0.29.0 after v0.27.4, and release/0.27 one fix past v0.27.4. */
beforeAll(() => {
  dir = mkdtempSync(path.join(tmpdir(), "older-line-"));
  origin = path.join(dir, "origin");
  clone = path.join(dir, "clone");
  mkdirSync(origin);
  gitIn(origin, "init", "-q", "-b", "main");
  land(origin, "chore: start", { "packages/server/src/a.ts": "1" });
  gitIn(origin, "tag", "v0.27.3");
  gitIn(origin, "tag", "@malloy-publisher/skills@0.8.0");
  gitIn(origin, "tag", "@malloy-publisher/create-malloy-package@0.4.0");
  const old = land(origin, "fix(server): one (#10)", {
    "packages/server/src/a.ts": "2",
  });
  gitIn(origin, "tag", "v0.27.4");
  land(origin, "feat(server)!: newer (#11)", {
    "packages/server/src/a.ts": "3",
  });
  // A finished release, with its record, as every one is now.
  const newer = gitIn(origin, "rev-parse", "HEAD");
  gitIn(
    origin,
    "tag",
    "-a",
    "v0.29.0",
    newer,
    "-m",
    formatRecord({
      sha: newer,
      tags: ["v0.29.0"],
      tarballs: [],
    }),
  );
  gitIn(origin, "tag", "@malloy-publisher/skills@0.9.0");
  gitIn(origin, "tag", "@malloy-publisher/create-malloy-package@0.5.0");
  gitIn(origin, "checkout", "-q", "-b", "release/0.27", old);
  head = land(origin, "fix(server): the patch (#12)", {
    "packages/server/src/b.ts": "1",
    ".changeset/a.md":
      '---\n"@malloy-publisher/server": patch\n---\n\nThe patch\n\nWhat it does.\n',
  });
  gitIn(origin, "checkout", "-q", "main");
  mainHead = gitIn(origin, "rev-parse", "HEAD");
});
afterAll(() => rmSync(dir, { recursive: true, force: true }));

/** A fresh clone, with main holding `entry` when one is given. */
function checkout(entry?: string, file = entryFile) {
  gitIn(origin, "reset", "-q", "--hard", mainHead);
  if (entry) land(origin, "docs: an entry (#13)", { [file]: entry });
  rmSync(clone, { recursive: true, force: true });
  gitIn(dir, "clone", "-q", origin, clone);
  return clone;
}

const marks = (from = "0.27.4", over: Record<string, string> = {}) =>
  new Map(
    GATES.map((context: string) => [
      context,
      {
        state: over[context] ?? "success",
        description:
          context === "publisher/upgrade" ? `success from ${from}` : "success",
      },
    ]),
  );
const facts = (over = {}) => ({
  branchHead: head,
  rules: PROTECTED,
  tagged: ["0.29.0", "0.27.4", "0.27.3"],
  previous: "0.27.4",
  previousOnLine: true,
  ...over,
});
const problems = (over: Record<string, unknown> = {}, entry = entryOf(head)) =>
  releaseProblems(entry, {
    commit: head,
    permission: "admin",
    marks: marks(),
    facts: facts(),
    ...over,
  });

describe("the conditions of a release from an older line", () => {
  it("passes when every one holds", () => {
    expect(problems()).toEqual([]);
    expect(gateProblems(entryOf(head), head, facts())).toEqual([]);
  });

  const other = "f".repeat(40);
  const refused: [string, () => string[], RegExp][] = [
    [
      "anyone but a repository admin",
      () => problems({ permission: "write" }),
      /for repository admins, not write/,
    ],
    [
      "a dispatch that names no commit",
      () => problems({ commit: null }),
      /name its commit too/,
    ],
    [
      "a commit the entry does not name",
      () => problems({ commit: other }),
      /names commit .*, not f{40}/,
    ],
    [
      "an abbreviated commit",
      () => problems({ commit: head.slice(0, 12) }),
      /names commit/,
    ],
    [
      "a commit that is not the branch's head",
      () => problems({ facts: facts({ branchHead: other }) }),
      /is not the head of release\/0\.27 \(f{40}\)/,
    ],
    [
      "a line with no release branch",
      () => problems({ facts: facts({ branchHead: null }) }),
      /no such branch/,
    ],
    ...PROTECTED.map(
      (rule) =>
        [
          `a branch without its ${rule} rule`,
          () =>
            problems({
              facts: facts({ rules: PROTECTED.filter((r) => r !== rule) }),
            }),
          new RegExp(`not protected: no ${rule} rule`),
        ] as [string, () => string[], RegExp],
    ),
    [
      "a version that skips a patch",
      () => problems({}, entryOf(head, { version: "0.27.6" })),
      /0\.27\.6 is not the next patch of 0\.27, which is 0\.27\.5/,
    ],
    [
      "a version already passed",
      () =>
        problems({
          facts: facts({ previous: "0.27.6", tagged: ["0.29.0", "0.27.6"] }),
        }),
      /not the next patch of 0\.27, which is 0\.27\.7/,
    ],
    [
      "a line that never released",
      () => problems({ facts: facts({ previous: null }) }),
      /which has no release/,
    ],
    [
      "a commit that does not follow the line's last release",
      () => problems({ facts: facts({ previousOnLine: false }) }),
      /v0\.27\.4 is not on release\/0\.27's first-parent line/,
    ],
    [
      "the current line",
      () => problems({ facts: facts({ tagged: ["0.27.4"] }) }),
      /0\.27 is not older than the current line/,
    ],
    ...GATES.map(
      (gate: string) =>
        [
          `a commit whose ${gate} failed`,
          () => problems({ marks: marks("0.27.4", { [gate]: "failure" }) }),
          /does not carry a passing/,
        ] as [string, () => string[], RegExp],
    ),
    [
      "a commit with no marks",
      () => problems({ marks: new Map() }),
      /does not carry a passing/,
    ],
    [
      "an upgrade gate that started from another release",
      () => problems({ marks: marks("0.29.0") }),
      /mark is from 0\.29\.0, not from 0\.27\.4/,
    ],
    [
      "skip_gates",
      () => problems({ skipGates: true }),
      /skip_gates does not apply/,
    ],
    [
      "a version already tagged",
      () => problems({ facts: facts({ tagged: ["0.29.0", "0.27.5"] }) }),
      /v0\.27\.5 is already a tag/,
    ],
    [
      "a version already a GitHub Release",
      () => problems({ releases: ["v0.27.5"] }),
      /already a GitHub Release/,
    ],
    [
      "a version npm has",
      () => problems({ onNpm: () => true }),
      /server@0\.27\.5 is on npm/,
    ],
  ];
  for (const [what, run, why] of refused) {
    it(`refuses ${what}`, () => {
      expect(run().join("\n")).toMatch(why);
    });
  }

  it("finishes one already tagged: its own tag and release are not in its way", () => {
    const tagged = facts({ tagged: ["0.29.0", "0.27.5", "0.27.4"] });
    expect(
      problems({
        facts: tagged,
        releases: ["v0.27.5"],
        onNpm: () => true,
        resuming: true,
      }),
    ).toEqual([]);
  });
});

describe("the entry on main", () => {
  it("must name its own line and version and a full commit", () => {
    expect(entryOf(head)).toMatchObject({ line: "0.27", commit: head });
    expect(() => entryOf(head, { line: "0.28" })).toThrow(/line "0\.28"/);
    expect(() => entryOf(head.slice(0, 10))).toThrow(/not a full sha/);
    expect(() =>
      parseEntry("older-lines", "0.27.6.md", entryText(head)),
    ).toThrow(/is named 0\.27\.5\.md/);
  });

  it("is read from main's own commit, never the working tree", () => {
    const cwd = checkout();
    mkdirSync(path.dirname(path.join(cwd, entryFile)), { recursive: true });
    writeFileSync(path.join(cwd, entryFile), entryText(head));
    expect(olderLineEntry("0.27.5", { cwd })).toBeNull();
    expect(entryForCommit(head, { cwd })).toBeNull();
  });

  it("is found by its version and by its commit", () => {
    const cwd = checkout(entryText(head));
    expect(olderLineEntry("0.27.5", { cwd })?.commit).toBe(head);
    expect(olderLineEntry("0.29.1", { cwd })).toBeNull();
    expect(entryForCommit(head, { cwd })?.version).toBe("0.27.5");
    expect(entryForCommit(mainHead, { cwd })).toBeNull();
  });

  it("is judged against the branch and tags git and GitHub report", async () => {
    const cwd = checkout(entryText(head));
    const asked: string[] = [];
    const call = async (_: string, url: string) => {
      asked.push(url);
      return PROTECTED.map((type) => ({ type }));
    };
    expect(await olderLineFacts(entryOf(head), { cwd, call })).toEqual(facts());
    expect(asked[0]).toEndWith("/rules/branches/release%2F0.27");
  });
});

describe("what an older line's release holds", () => {
  /** The plan of `version` with one more commit on the branch, or as it is. */
  const planned = (
    version: string,
    subject?: string,
    files: Record<string, string> = {},
  ) => {
    const cwd = checkout();
    gitIn(cwd, "checkout", "-q", "--detach", head);
    if (subject) land(cwd, subject, files);
    return nextRelease({
      ref: "HEAD",
      cwd,
      olderLine: version,
      fallbackVersion: () => "0.0.0",
    });
  };

  it("is the line's next patch, of the Publisher packages", () => {
    expect(planned("0.27.5").lines.filter((l) => l.level)).toMatchObject([
      { version: "0.27.5", level: "patch" },
    ]);
  });

  it("refuses a change to the skills or the scaffolder", () => {
    expect(() =>
      planned("0.27.5", "fix(skills): one (#20)", { "skills/x/SKILL.md": "x" }),
    ).toThrow(/Publisher packages alone, and this one changes .*skills/);
    expect(() =>
      planned("0.27.5", "fix(create-malloy-package): one (#21)", {
        "packages/create-malloy-package/src/a.ts": "1",
      }),
    ).toThrow(/Publisher packages alone, and this one changes scaffolder/);
  });

  it("refuses a breaking change that is not a patch", () => {
    expect(() =>
      planned("0.27.5", "feat(server)!: one (#22)", {
        "packages/server/src/a.ts": "9",
      }),
    ).toThrow(/releases a patch, and this one is a minor/);
  });

  it("refuses a version that is not this commit's next patch", () => {
    expect(() => planned("0.27.6")).toThrow(
      /next patch is 0\.27\.5, not 0\.27\.6/,
    );
  });
});

describe("where it publishes", () => {
  it("takes a dist-tag of its own, not latest and not build", () => {
    expect(distTagOf("0.27")).toBe("release-0.27");
    expect(publishTag("release-0.27", "0.27.5", null)).toBe("release-0.27");
  });

  it("moves its own line's Docker tag and never latest", () => {
    expect(forward("0.27.5", ["0.27.4", "0.27.5", "0.29.0"])).toEqual({
      latest: false,
      line: true,
    });
  });

  const jobs = (
    Bun.YAML.parse(
      readFileSync(path.join(ROOT, ".github/workflows/release.yml"), "utf8"),
    ) as {
      jobs: Record<
        string,
        {
          with?: Record<string, string>;
          steps?: {
            name?: string;
            run?: string;
            env?: Record<string, string>;
          }[];
        }
      >;
    }
  ).jobs;

  it("leaves the Docker Hub page alone", () => {
    expect(jobs["stage-docker"].with?.update_description).toBe(
      "${{ needs.plan.outputs.older_line != 'true' }}",
    );
  });

  // Both steps run as their job runs them, with `node` and `git` replaced by
  // scripts that print what they were given.
  const ran = (run: string, env: Record<string, string>) => {
    const cwd = mkdtempSync(path.join(dir, "step-"));
    writeFileSync(path.join(cwd, "node"), '#!/bin/bash\necho "node $*"\n', {
      mode: 0o755,
    });
    writeFileSync(path.join(cwd, "git"), '#!/bin/bash\necho "$SHA"\n', {
      mode: 0o755,
    });
    const { status, stdout } = spawnSync("bash", ["-c", run], {
      cwd,
      encoding: "utf8",
      env: { PATH: `${cwd}:${process.env.PATH}`, SHA: "s", ...env },
    });
    expect(status).toBe(0);
    return stdout;
  };

  bunIt.if(process.platform !== "win32")(
    "says that only the same dispatch finishes one left unfinished",
    () => {
      const step = jobs["mark-release"].steps?.find(
        (s) => s.name === "Mark the commit",
      );
      expect(step?.env?.OLDER_LINE).toBe(
        "${{ needs.plan.outputs.older_line }}",
      );
      const said = (older: string) =>
        ran(step!.run!, {
          TAG: "v0.27.5",
          VERSION: "0.27.5",
          NPM: "failure",
          DOCKER: "skipped",
          GITHUB_RELEASE: "skipped",
          RELEASE_URL: "r",
          RUN_URL: "u",
          OLDER_LINE: older,
        });
      expect(said("true")).toContain(
        "the same dispatch (version and commit) finishes it",
      );
      expect(said("false")).toContain("the next release run finishes it");
    },
  );

  bunIt.if(process.platform !== "win32")(
    "checks a resumed release's record against the branch it is from",
    () => {
      const step = jobs.tag.steps?.find(
        (s) => s.name === "The resumed release's record",
      );
      expect(step?.env?.HEAD_REF).toBe("${{ needs.plan.outputs.head }}");
      expect(
        ran(step!.run!, { TAG: "v0.27.5", HEAD_REF: "origin/release/0.27" }),
      ).toContain("verify --tag v0.27.5 --head origin/release/0.27");
    },
  );

  // Run as the job runs it, its scripts replaced: no `latest` even if
  // forward.mjs allowed it.
  bunIt.if(process.platform !== "win32")(
    "points no `latest` image tag at an older line's image",
    () => {
      const step = jobs["publish-docker"].steps?.find((s) =>
        s.run?.includes("forward.mjs"),
      );
      expect(step?.env?.OLDER_LINE).toBe(
        "${{ needs.plan.outputs.older_line }}",
      );
      const cwd = mkdtempSync(path.join(dir, "docker-"));
      mkdirSync(path.join(cwd, "scripts/release"), { recursive: true });
      for (const [name, body] of [
        ["verify-image.sh", ":"],
        ["tag-image.sh", 'shift 2; echo "tags: $*"'],
      ])
        writeFileSync(
          path.join(cwd, "scripts/release", name),
          `#!/bin/bash\n${body}\n`,
          { mode: 0o755 },
        );
      writeFileSync(
        path.join(cwd, "scripts/release/forward.mjs"),
        'console.log("latest=true\\nline=true")',
      );
      const tags = (older: string) =>
        spawnSync("bash", ["-c", step!.run!], {
          cwd,
          encoding: "utf8",
          env: {
            PATH: process.env.PATH ?? "",
            VERSION: "0.27.5",
            DIGEST: "sha256:x",
            DOCKER_IMAGE: "image",
            OLDER_LINE: older,
          },
        }).stdout.trim();
      expect(tags("true")).toBe("tags: 0.27.5 0.27");
      expect(tags("false")).toBe("tags: 0.27.5 0.27 latest");
    },
  );
});

// release-candidate.mjs and the gates' commit step, run whole. `npm` is a
// script on PATH, which a Windows runner's execFile does not find.
describe.if(process.platform !== "win32")("the scripts, run whole", () => {
  /** Answers for GitHub's API, from a file, for node's `fetch`. */
  function stub(answers: Record<string, unknown>) {
    const file = path.join(dir, `fetch-${(tick += 1)}.mjs`);
    writeFileSync(
      file,
      `const answers = ${JSON.stringify(answers)};
globalThis.fetch = async (url, options = {}) => {
  const { pathname } = new URL(url);
  const key = Object.keys(answers).find((k) => pathname.endsWith(k));
  if ((options.method ?? "GET") !== "GET") throw new Error("a write: " + options.method + " " + url);
  if (!key) return new Response("{}", { status: 404 });
  return new Response(JSON.stringify(answers[key]), { status: 200, headers: { "content-type": "application/json" } });
};\n`,
    );
    return file;
  }
  const statuses = (from = "0.27.4", missing = "") =>
    [...marks(from)]
      .filter(([context]) => context !== missing)
      .map(([context, s]) => ({ context, ...s, creator: { login: BOT } }));
  const answers = (over: Record<string, unknown> = {}) => ({
    "/permission": { permission: "admin" },
    "/rules/branches/release%2F0.27": PROTECTED.map((type) => ({ type })),
    [`/commits/${head}/statuses`]: statuses(),
    [`/commits/${mainHead}/statuses`]: [
      {
        context: "publisher/release",
        state: "success",
        description: "v0.29.0",
        creator: { login: BOT },
      },
    ],
    "/releases": [
      "v0.27.4",
      "v0.29.0",
      "@malloy-publisher/skills@0.8.0",
      "@malloy-publisher/skills@0.9.0",
      "@malloy-publisher/create-malloy-package@0.4.0",
      "@malloy-publisher/create-malloy-package@0.5.0",
    ].map((tag_name, id) => ({
      id,
      tag_name,
      draft: false,
      author: { login: "someone" },
      assets: [],
    })),
    ...over,
  });

  function run(script: string, args: string[], cwd: string, api: object) {
    const bin = path.join(dir, "bin");
    mkdirSync(bin, { recursive: true });
    writeFileSync(
      path.join(bin, "npm"),
      `#!/bin/bash
case "$*" in
  *dist-tags.latest*) echo 0.29.0 ;;
  *) echo "npm error code E404" >&2; exit 1 ;;
esac\n`,
      { mode: 0o755 },
    );
    const output = path.join(dir, `out-${(tick += 1)}`);
    writeFileSync(output, "");
    const result = spawnSync(
      "node",
      ["--import", stub(api as Record<string, unknown>), script, ...args],
      {
        cwd,
        encoding: "utf8",
        env: {
          PATH: `${bin}:${process.env.PATH}`,
          HOME: process.env.HOME ?? "",
          GH_TOKEN: "t",
          RELEASE_TOKEN: "t",
          GITHUB_REPOSITORY: "malloydata/publisher",
          GITHUB_OUTPUT: output,
          RELEASE_LANDINGS: "strict",
        },
      },
    );
    return {
      status: result.status,
      said: result.stdout + result.stderr,
      output: Object.fromEntries(
        readFileSync(output, "utf8")
          .split("\n")
          .filter(Boolean)
          .map((l) => [
            l.slice(0, l.indexOf("=")),
            l.slice(l.indexOf("=") + 1),
          ]),
      ),
    };
  }
  const release = (
    cwd: string,
    args: string[],
    api: object = answers(),
    out = path.join(dir, "plan"),
  ) => {
    rmSync(out, { recursive: true, force: true });
    return run(
      path.join(import.meta.dir, "release-candidate.mjs"),
      [
        "--creator",
        BOT,
        "--out",
        out,
        "--staged",
        path.join(dir, "staged"),
        "--actor",
        "x",
        ...args,
      ],
      cwd,
      api,
    );
  };
  const dispatch = () => ["--version", "0.27.5", "--commit", head];

  it("plans the named commit as 0.27.5, the Publisher packages alone", () => {
    const r = release(checkout(entryText(head)), dispatch());
    expect(r.said).not.toContain("::error");
    expect(r.status).toBe(0);
    expect(r.output).toMatchObject({
      action: "release",
      sha: head,
      primary: "v0.27.5",
      tags: "v0.27.5",
      publisher_version: "0.27.5",
      dist_tag: "release-0.27",
      latest: "false",
      older_line: "true",
      head: "origin/release/0.27",
      skipped_gates: "false",
    });
    const plan = JSON.parse(
      readFileSync(path.join(dir, "plan/plan.json"), "utf8"),
    );
    expect(plan.releases).toHaveLength(1);
    expect(plan.releases[0]).toMatchObject({
      previous: "v0.27.4",
      level: "patch",
    });
    // The other packages keep the versions this history released.
    expect(plan.versions["@malloy-publisher/skills"]).toBe("0.8.0");
    expect(plan.versions["@malloy-publisher/create-malloy-package"]).toBe(
      "0.4.0",
    );
    expect(plan.notes).toContain("The patch");
    expect(plan.notes).not.toContain("newer");
  });

  // As on main: the gate run names a Mac that never got a machine in the mark
  // it passes, and marks a Mac test that failed a failure (unavailable-macs.mjs).
  it("takes the platform mark as main's release does, a Mac that never ran named", () => {
    const platform = (state: string, description: string) =>
      release(
        checkout(entryText(head)),
        dispatch(),
        answers({
          [`/commits/${head}/statuses`]: [
            ...statuses("0.27.4", "publisher/cross-platform"),
            {
              context: "publisher/cross-platform",
              state,
              description,
              creator: { login: BOT },
            },
          ],
        }),
      );
    const said = "success; Macs unavailable: server (1/3)";
    const without = platform("success", said);
    expect(without.said).not.toContain("::error");
    expect(without.said).toContain(`publisher/cross-platform is ${said}`);
    expect(without.output).toMatchObject({ action: "release", sha: head });
    const failed = platform("failure", "failure");
    expect([failed.status, failed.output]).toEqual([1, {}]);
    expect(failed.said).toContain("does not carry a passing");
  });

  it("refuses the same dispatch when main holds no entry, as before", () => {
    const r = release(checkout(), dispatch());
    expect(r.status).toBe(1);
    expect(r.said).toContain("0.27.5 is not above");
    expect(existsSync(path.join(dir, "plan"))).toBe(false);
    const byCommit = release(checkout(), ["--commit", head]);
    expect(byCommit.status).toBe(1);
    expect(byCommit.said).toContain("not on main's first-parent line");
  });

  it("refuses the commit alone, and another version, with the entry there", () => {
    const cwd = checkout(entryText(head));
    const alone = release(cwd, ["--commit", head]);
    expect([alone.status, alone.output]).toEqual([1, {}]);
    expect(alone.said).toContain("not on main's first-parent line");
    const other = release(cwd, ["--version", "0.27.6", "--commit", head]);
    expect([other.status, other.output]).toEqual([1, {}]);
    expect(other.said).toContain("0.27.6 is not above");
  });

  it("refuses it without a mark, or with an unreadable entry", () => {
    const unmarked = release(
      checkout(entryText(head)),
      dispatch(),
      answers({
        [`/commits/${head}/statuses`]: statuses("0.27.4", "publisher/upgrade"),
      }),
    );
    expect([unmarked.status, unmarked.output]).toEqual([1, {}]);
    expect(unmarked.said).toContain("does not carry a passing");
    const unread = release(checkout("not an entry"), dispatch());
    expect([unread.status, unread.output]).toEqual([1, {}]);
  });

  it("leaves main's own release as it was, with the entry there", () => {
    const cwd = checkout(entryText(head));
    const sha = land(origin, "fix(server): on main (#14)", {
      "packages/server/src/a.ts": "4",
    });
    gitIn(cwd, "fetch", "-q");
    const r = release(
      cwd,
      ["--commit", sha],
      answers({ [`/commits/${sha}/statuses`]: statuses("0.29.0") }),
    );
    expect(r.said).not.toContain("::error");
    expect(r.output).toMatchObject({
      action: "release",
      sha,
      primary: "v0.29.1",
      dist_tag: "latest",
      latest: "true",
      older_line: "false",
      head: "origin/main",
    });
    expect(r.output.tags).toContain("create-malloy-package@0.5.1");
  });

  it("refuses to finish one tagged on another commit, or already finished", () => {
    const cwd = checkout(entryText(head));
    const tagAt = (sha: string) =>
      gitIn(
        cwd,
        "tag",
        "-f",
        "-a",
        "v0.27.5",
        sha,
        "-m",
        formatRecord({
          sha,
          tags: ["v0.27.5"],
          tarballs: [],
        }),
      );
    const draft = {
      id: 9,
      tag_name: "v0.27.5",
      draft: true,
      author: { login: "malloy-publisher-release[bot]" },
      assets: [],
    };
    tagAt(mainHead);
    const elsewhere = release(
      cwd,
      dispatch(),
      answers({ "/releases": [draft] }),
    );
    expect(elsewhere.status).toBe(1);
    expect(elsewhere.said).toContain(`v0.27.5 is tagged on ${mainHead}`);
    expect(elsewhere.output).toEqual({});
    tagAt(head);
    const finished = release(
      cwd,
      dispatch(),
      answers({
        "/releases": [draft],
        [`/commits/${head}/statuses`]: [
          ...statuses(),
          {
            context: "publisher/release",
            state: "success",
            description: "v0.27.5",
            creator: { login: BOT },
          },
        ],
      }),
    );
    expect(finished.status).toBe(1);
    expect(finished.said).toContain("v0.27.5 is already a tag");
    // Tagged and not finished: resumed, from its record, on its branch.
    const resumed = release(
      cwd,
      dispatch(),
      answers({ "/releases": [draft], "/releases/9/assets": [] }),
    );
    expect(resumed.said).not.toContain("::error");
    expect(resumed.output).toMatchObject({
      action: "resume",
      sha: head,
      dist_tag: "release-0.27",
      latest: "false",
      older_line: "true",
      head: "origin/release/0.27",
    });
  });

  it("lets the gates test the commit, from 0.27.4, only with an entry", () => {
    const gate = (cwd: string, commit = head, api: object = answers()) =>
      run(
        path.join(import.meta.dir, "older-line.mjs"),
        ["gate", "--commit", commit],
        cwd,
        api,
      );
    const cwd = checkout(entryText(head));
    expect(gate(cwd)).toMatchObject({
      status: 0,
      output: { upgrade_from: "0.27.4" },
    });
    expect(gate(cwd, "f".repeat(40)).status).toBe(1);
    const open = gate(
      cwd,
      head,
      answers({ "/rules/branches/release%2F0.27": [] }),
    );
    expect(open.status).toBe(1);
    expect(open.said).toContain("is not protected");
    expect(gate(checkout()).status).toBe(1);
  });
});
