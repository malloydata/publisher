// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
  bumpVersion,
  compareVersions,
  planRelease,
  prereleaseVersion,
  prsInNotes,
  renderNotes,
} from "./plan.mjs";

const REPO = "https://github.com/malloydata/publisher";

function commit(subject: string, files: string[], sha = "a".repeat(40)) {
  return { sha, subject, files };
}

describe("planRelease", () => {
  it("lists every shipped PR without a changeset by its title, as a patch", () => {
    const plan = planRelease({
      commits: [
        commit("fix(server): one (#1)", ["packages/server/src/a.ts"]),
        commit("refactor(server): two (#2)", ["packages/server/src/b.ts"]),
      ],
      changesets: [],
    });
    expect(plan.entries.map((e) => [e.pr, e.level])).toEqual([
      [1, "patch"],
      [2, "patch"],
    ]);
    expect(plan.levels.get("@malloy-publisher/server")).toBe("patch");
  });

  it("leaves out a PR that ships nothing", () => {
    const plan = planRelease({
      commits: [
        commit("ci: faster (#1)", [".github/workflows/build.yml"]),
        commit("test(server): more (#2)", ["packages/server/src/a.spec.ts"]),
        commit("docs: clearer (#3)", ["docs/a.md"]),
      ],
      changesets: [],
    });
    expect(plan.entries).toEqual([]);
    expect(plan.levels.size).toBe(0);
  });

  it("describes a PR by its own changeset instead of its title", () => {
    const plan = planRelease({
      commits: [
        commit("feat(server): SQL Server (#5)", [
          "packages/server/src/a.ts",
          ".changeset/x.md",
        ]),
      ],
      changesets: [
        {
          id: "x",
          pr: 5,
          releases: [{ name: "@malloy-publisher/server", level: "patch" }],
          title: "SQL Server connections",
          note: "Narrative.",
          covers: null,
        },
      ],
    });
    expect(plan.entries).toHaveLength(1);
    expect(plan.entries[0].changesets[0].title).toBe("SQL Server connections");
    expect(plan.entries[0].group).toBe("features");
  });

  it("lets a Covers changeset from a later PR replace an earlier PR's entry", () => {
    const plan = planRelease({
      commits: [
        commit("fix(server): terse (#5)", ["packages/server/src/a.ts"]),
        commit("docs(release): the note #5 lacked (#6)", [".changeset/y.md"]),
      ],
      changesets: [
        {
          id: "y",
          pr: 6,
          releases: [{ name: "@malloy-publisher/server", level: "patch" }],
          title: "A better title",
          note: "",
          covers: 5,
        },
      ],
    });
    expect(plan.entries).toHaveLength(1);
    expect(plan.entries[0].pr).toBe(5);
    expect(plan.entries[0].changesets[0].title).toBe("A better title");
  });

  it("makes a breaking title, or a minor changeset, a minor and puts it first", () => {
    const plan = planRelease({
      commits: [
        commit("fix: patch (#1)", ["packages/server/src/a.ts"]),
        commit("feat(server)!: break (#2)", ["packages/server/src/b.ts"]),
      ],
      changesets: [],
    });
    expect(plan.levels.get("@malloy-publisher/server")).toBe("minor");
    expect(plan.entries.find((e) => e.pr === 2)?.group).toBe("breaking");
  });

  it("keeps a skills-only change off the Publisher version", () => {
    const plan = planRelease({
      commits: [
        commit("docs(skills): clearer (#3)", ["skills/malloy-model/SKILL.md"]),
      ],
      changesets: [],
    });
    expect([...plan.levels.keys()]).toEqual(["@malloy-publisher/skills"]);
  });

  it("treats a title that is not conventional as an ordinary patch", () => {
    const plan = planRelease({
      commits: [
        commit("Persist v2 phase 1 (#4)", ["packages/server/src/a.ts"]),
      ],
      changesets: [],
    });
    expect(plan.entries[0].level).toBe("patch");
    expect(plan.entries[0].group).toBe("other");
  });
});

describe("versions", () => {
  it("bumps pre-1.0 versions by level", () => {
    expect(bumpVersion("0.18.8", "patch")).toBe("0.18.9");
    expect(bumpVersion("0.18.8", "minor")).toBe("0.19.0");
    expect(() => bumpVersion("0.18.8-canary.1", "patch")).toThrow();
  });

  it("orders prereleases by merge time and below the release", () => {
    const early = prereleaseVersion(
      "0.18.9",
      "canary",
      "2026-11-30T09:00:00Z",
      "aaaaaaa",
    );
    const late = prereleaseVersion(
      "0.18.9",
      "canary",
      "2026-11-30T10:00:00Z",
      "0000000",
    );
    expect(early).toBe("0.18.9-canary.20261130090000.gaaaaaaa");
    // A hash of digits alone starting with 0 is still a valid version: semver
    // forbids a numeric identifier with a leading zero.
    expect(late).toBe("0.18.9-canary.20261130100000.g0000000");
    expect(
      late
        .split("-")[1]
        .split(".")
        .some((id) => /^0\d+$/.test(id)),
    ).toBe(false);
    const sorted = [late, "0.18.9", early].sort((a, b) =>
      Bun.semver.order(a, b),
    );
    expect(sorted).toEqual([early, late, "0.18.9"]);
  });
});

describe("the release notes", () => {
  const plan = planRelease({
    commits: [
      commit("fix(server): answer 400 (#1)", ["packages/server/src/a.ts"]),
      commit("feat(server): SQL Server (#2)", ["packages/server/src/b.ts"]),
    ],
    changesets: [
      {
        id: "x",
        pr: 2,
        releases: [{ name: "@malloy-publisher/server", level: "patch" }],
        title: "SQL Server connections",
        note: "A connection reaches SQL Server.",
        covers: null,
      },
    ],
  });
  plan.entries[0].author = "someone";
  const notes = renderNotes({
    entries: plan.entries,
    also: [{ name: "@malloy-publisher/skills", version: "0.2.4" }],
    repoUrl: REPO,
  });

  it("heads a changeset with its title and lists the rest by title", () => {
    expect(notes).toContain(
      "#### SQL Server connections\n\nA connection reaches SQL Server.",
    );
    expect(notes).toContain(
      `- **server:** answer 400 ([#1](${REPO}/pull/1) by @someone)`,
    );
    expect(notes).toContain("Also released: `@malloy-publisher/skills` 0.2.4.");
    expect(notes.indexOf("### Features")).toBeLessThan(
      notes.indexOf("### Fixes"),
    );
  });

  it("credits every PR, which is what the released comments read", () => {
    expect(prsInNotes(notes)).toEqual(new Set([1, 2]));
  });
});

describe("compareVersions", () => {
  it("orders by semver precedence, prerelease below release", () => {
    const versions = [
      "0.19.0",
      "0.18.9",
      "0.18.9-canary.20261130100000.0000000",
      "0.18.9-canary.20261130090000.fffffff",
      "0.18.10",
    ];
    expect([...versions].sort(compareVersions)).toEqual([
      "0.18.9-canary.20261130090000.fffffff",
      "0.18.9-canary.20261130100000.0000000",
      "0.18.9",
      "0.18.10",
      "0.19.0",
    ]);
  });
});
