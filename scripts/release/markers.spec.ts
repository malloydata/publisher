// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Specs for scripts/release/markers.mjs, and the drift check that keeps it
// the one definition: no other file under scripts/ may define its own
// security-path list, gate-comment regex or sync-branch prefix.

import { describe, expect, it } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import {
  approvesQuarantine,
  exceptionLogged,
  formatBatchRecord,
  formatGroupMarker,
  formatGroupMarkers,
  formatMarker,
  formatMarkers,
  maintainerLine,
  maintainerMarker,
  maintainerSaid,
  maintainerStatement,
  markerAtHead,
  MARKER_LIMIT,
  newestBatchRecord,
  newestGroupMarker,
  newestMarker,
  newestMarkerAnywhere,
  quarantineReviewerTrusted,
  releaseMinor,
  SHORT_SHA,
  syncBranch,
  syncBranchName,
  PLATFORM_CHECK,
  PLATFORM_LABEL,
  hasLabel,
  platformAtHead,
} from "./markers.mjs";
import { ALL_SECURITY_PATHS } from "./security-paths.mjs";

const HEAD = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678";
const SHORT = HEAD.slice(0, 10);
const OFF = {};
const APPS = { PUBLISHER_AGENT_IDENTITY: "apps" };

describe("branches", () => {
  it("reads release branches of a minor and of a patch line", () => {
    expect(releaseMinor("release/0.29")).toBe("0.29");
    expect(releaseMinor("release/0.28.6")).toBe("0.28.6");
    for (const b of ["release/foo", "release/0.29/x", "main", "sync/0.29-a1b2c3d4e5"]) expect(releaseMinor(b)).toBeNull();
  });
  it("reads a sync branch's minor and main sha, and writes one", () => {
    expect(syncBranch(`sync/0.29-${SHORT}`)).toEqual({ minor: "0.29", sha: SHORT });
    expect(syncBranch(`sync/0.28.6-${SHORT}`)).toEqual({ minor: "0.28.6", sha: SHORT });
    for (const b of ["sync/0.29-main", `forward/0.29-${SHORT}`, `sync/0.29-${HEAD}`, "sync/0.29"]) expect(syncBranch(b)).toBeNull();
    expect(syncBranchName("0.29", HEAD)).toBe(`sync/0.29-${SHORT}`);
  });
});

describe("gate markers", () => {
  const member = (body: string, extra: Record<string, unknown> = {}) => ({
    author: { login: "ada" }, authorAssociation: "MEMBER", body, ...extra,
  });
  it("writes what it reads", () => {
    const text = formatMarker({ kind: "review", sha: HEAD, tier: "low", checks: ["drift", "lint=fail"] });
    expect(text).toBe(`<!-- review: pass @${HEAD} tier: low checks: drift=pass,lint=fail -->`);
    expect(newestMarker({ kind: "review", head: HEAD, comments: [member(text)], env: OFF })).toEqual({
      verdict: "pass", tier: "low", checks: ["drift", "lint"], results: { drift: "pass", lint: "fail" },
    });
    const named = formatMarker({ kind: "review", sha: HEAD, plan: "records-only", design: ["9", "10"] });
    expect(named).toBe(`<!-- review: pass @${HEAD} plan: records-only design: 9,10 -->`);
    expect(newestMarker({ kind: "review", head: HEAD, comments: [member(named)], env: OFF })).toMatchObject({
      verdict: "pass", plan: "records-only", design: ["9", "10"],
    });
  });
  it("with the Apps off, takes a member with write access; on, only the reviewer App or a maintainer by id", () => {
    const text = formatMarker({ kind: "security-review", sha: HEAD });
    expect(markerAtHead({ kind: "security-review", head: HEAD, comments: [member(text)], env: OFF })).toBe(true);
    expect(markerAtHead({ kind: "security-review", head: HEAD, comments: [member(text)], env: OFF, canWrite: () => false })).toBe(false);
    expect(markerAtHead({ kind: "security-review", head: HEAD, comments: [member(text)], env: APPS })).toBe(false);
    const bot = member(text, { author: { __typename: "Bot", login: "publisher-agent-reviewer" }, authorAssociation: "NONE" });
    expect(markerAtHead({ kind: "security-review", head: HEAD, comments: [bot], env: APPS })).toBe(true);
    const owner = member(text, { author: { login: "kylenesbit", databaseId: 148360916 } });
    expect(markerAtHead({ kind: "security-review", head: HEAD, comments: [owner], env: APPS })).toBe(true);
  });
  it("refuses an unknown kind", () => {
    expect(() => newestMarker({ kind: "approve", head: HEAD, comments: [] })).toThrow("unknown marker kind");
  });
  it("passes a marker naming the full head sha", () => {
    const text = formatMarker({ kind: "review", sha: HEAD, tier: "low" });
    expect(text).toBe(`<!-- review: pass @${HEAD} tier: low -->`);
    expect(markerAtHead({ kind: "review", head: HEAD, comments: [member(text)], env: OFF })).toBe(true);
  });
  it("fails a marker naming a 10-character prefix of the head, and says to post the full sha", () => {
    for (const kind of ["review", "security-review"]) {
      const got = newestMarker({ kind, head: HEAD, comments: [member(`<!-- ${kind}: pass @${SHORT} -->`)], env: OFF });
      expect(got).toEqual({ verdict: "fail", checks: [], results: {}, why: SHORT_SHA });
      expect(SHORT_SHA).toBe("marker names a short sha; post the full sha");
    }
  });
  it("fails a marker for another commit that shares the head's first 10 characters", () => {
    const twin = `${SHORT}${"0".repeat(30)}`;
    expect(twin).not.toBe(HEAD);
    const text = formatMarker({ kind: "review", sha: twin, tier: "low" });
    expect(newestMarker({ kind: "review", head: HEAD, comments: [member(text)], env: OFF })).toBeNull();
    expect(markerAtHead({ kind: "review", head: twin, comments: [member(text)], env: OFF })).toBe(true);
  });
  it("reads a near miss naming the head as a fail that supersedes an earlier pass", () => {
    const pass = member(formatMarker({ kind: "review", sha: HEAD, tier: "low" }));
    for (const near of [
      `<!-- review : fail @${HEAD} -->`,
      `<!-- review: fail ${HEAD} -->`,
      `<!-- review: pass ${HEAD} tier: low -->`,
      `<!-- review: fail @${HEAD.slice(0, 9)} -->`,
      `<!-- review: pass @${HEAD.slice(0, 9)} tier: low -->`,
      `<!-- review: pass @${SHORT} tier: low -->`,
      `<!-- review: pass @${HEAD.slice(0, 39)} tier: low -->`,
      `<!-- review: fail @${HEAD}`,
      `<!-- review: pass @${HEAD} tier: low`,
      `<!-- review: fail-ish @${HEAD} -->`,
      `<!-- review: pass-ish @${HEAD} -->`,
      `<!-- review: PASS @${HEAD} -->`,
    ]) {
      const got = newestMarker({ kind: "review", head: HEAD, comments: [pass, member(near)], env: OFF });
      expect([near, got?.verdict]).toEqual([near, "fail"]);
    }
    // A near miss naming another commit leaves the pass standing.
    const other = member(`<!-- review : fail @0000000000 -->`);
    expect(markerAtHead({ kind: "review", head: HEAD, comments: [pass, other], env: OFF })).toBe(true);
    // A security-review near miss is not a review marker.
    const sec = member(`<!-- security-review : fail @${HEAD} -->`);
    expect(markerAtHead({ kind: "review", head: HEAD, comments: [pass, sec], env: OFF })).toBe(true);
  });
  it("with the Apps on, counts no edited comment, whoever edited it", () => {
    const text = formatMarker({ kind: "review", sha: HEAD, tier: "low" });
    const bot = { __typename: "Bot", login: "publisher-agent-reviewer" };
    const fresh = member(text, { author: bot, authorAssociation: "NONE" });
    expect(markerAtHead({ kind: "review", head: HEAD, comments: [fresh], env: APPS })).toBe(true);
    for (const edited of [{ lastEditedAt: "2026-12-20T10:00:00Z" }, { editor: { login: "mallory" } }]) {
      const c = member(text, { author: bot, authorAssociation: "NONE", ...edited });
      expect(markerAtHead({ kind: "review", head: HEAD, comments: [c], env: APPS })).toBe(false);
    }
  });
});

describe("a marker in parts", () => {
  type Comment = Record<string, unknown> & { body: string };
  const me = { login: "kylenesbit" };
  const by = (body: string, extra: Record<string, unknown> = {}): Comment => ({ author: me, authorAssociation: "MEMBER", body, ...extra });
  const names = Array.from({ length: 1100 }, (_, i) => `spec:packages/server/src/service/materialization/a_module_${i}.spec.ts`);
  const other = "f".repeat(40);
  const review = { kind: "review", sha: HEAD, tier: "high", checks: names };
  const group = {
    verdict: "pass", branch: "release/0.31", base: other, prs: [{ pr: 7, head: HEAD }], tree: other,
    results: Object.fromEntries(names.map((c) => [c, "pass"])),
  };
  // The same rules for both markers: the parts as printed, one that differs in a field, and the reader.
  const kinds = [
    {
      name: "review",
      parts: formatMarkers(review),
      whole: formatMarker({ ...review, checks: ["drift"] }),
      fail: `<!-- review: fail @${HEAD} -->`,
      differ: [["tier: high", "tier: medium"], [" -->", " plan: records-only -->"], [" -->", " design: 9 -->"], ["pass @", "fail @"]],
      read: (comments: Comment[], env: object = OFF) => newestMarker({ kind: "review", head: HEAD, comments, env }),
    },
    {
      name: "group-checks",
      parts: formatGroupMarkers(group),
      whole: formatGroupMarker({ ...group, results: { drift: "pass" } }),
      fail: formatGroupMarker({ ...group, verdict: "fail", results: { drift: "fail" } }),
      differ: [["checks: pass", "checks: fail"], ["release/0.31", "release/0.32"], [`@${other} prs`, `@${HEAD} prs`], [`#7@${HEAD}`, `#8@${HEAD}`], [`tree: ${other}`, `tree: ${HEAD}`]],
      read: (comments: Comment[], env: object = OFF) => newestGroupMarker({ comments, env }),
    },
  ];
  for (const { name, parts, whole, fail, differ, read } of kinds) {
    const [one, two] = parts;
    const c = (...texts: string[]) => texts.map((t) => by(t));
    const why = (comments: Comment[]) => {
      const got = read(comments);
      expect(got?.verdict).not.toBe("pass");
      return got?.why;
    };
    describe(name, () => {
      it("is written in parts only when one comment cannot hold it, and counts as one marker", () => {
        expect(parts.length).toBe(2);
        parts.forEach((p, i) => {
          expect(p.length).toBeLessThanOrEqual(MARKER_LIMIT);
          expect(p).toContain(` part: ${i + 1}/2 checks: `);
          expect(p).toContain(HEAD);
        });
        const got = read([by(`Reviewed.\n${one}\nMore below.`), by(two)]);
        expect(got?.verdict).toBe("pass");
        expect(Object.keys(got!.results)).toEqual(names);
      });
      it("is a fail while a part is missing, and leaves no older pass standing", () => {
        expect(why(c(whole, one))).toContain("only 1 of its 2 parts");
        expect(why(c(whole, two))).toContain("does not follow");
        expect(why(c(one, two, one))).toContain("only 1 of its 2 parts");
        expect(why(c(one.replace("part: 1/2", "part: 1/3"), two.replace("part: 2/2", "part: 3/3")))).toContain("does not follow");
      });
      it("is a fail when a part is repeated or out of order, until all are posted again", () => {
        expect(why(c(one, two, two))).toContain("does not follow");
        expect(why(c(two, one))).toContain("only 1 of its 2 parts");
        expect(read(c(two, one, one, two))?.verdict).toBe("pass");
      });
      it("is a fail when its parts differ in any field, the number of parts or the author", () => {
        for (const [from, to] of [...differ, ["part: 2/2", "part: 2/3"]]) {
          const mixed = two.replace(from, to);
          expect(mixed).not.toBe(two);
          expect([to, read(c(whole, one, mixed))?.verdict]).not.toEqual([to, "pass"]);
          // Nor is it one the other way round: a failing or different first part is no part 1 of this one.
          expect([to, read(c(whole, one.replace(from, to), from === "part: 2/2" ? mixed : two))?.verdict]).not.toEqual([to, "pass"]);
        }
        expect(why(c(whole, one.replace("part: 1/2", "part: 1/3"), two))).toContain("does not follow");
        const bot = { author: { __typename: "Bot", login: "publisher-agent-reviewer" } };
        expect(why([by(whole), by(one), by(two, bot)])).toContain("does not follow");
      });
      it("is voided whole by a later fail, and by any marker between its parts", () => {
        expect(read(c(one, two, fail))?.verdict).toBe("fail");
        expect(why(c(one, whole, two))).toContain("does not follow");
        expect(why(c(one, fail, two))).toContain("does not follow");
        expect(read(c(one, two, whole))?.verdict).toBe("pass");
      });
      it("is a fail when two parts name one check", () => {
        const again = two.replace("checks: ", `checks: ${names[0]}=pass,`);
        expect(why(c(one, again))).toContain("names a check twice");
      });
      it("with the Apps on, takes no part that is edited or by someone else", () => {
        const id = { author: { __typename: "Bot", login: "publisher-agent-reviewer" }, authorAssociation: "NONE" };
        const app = [by(one, id), by(two, id)];
        expect(read(app, APPS)?.verdict).toBe("pass");
        for (const extra of [{ ...id, lastEditedAt: "2026-12-26T10:00:00Z" }, { author: { login: "mallory" } }]) {
          for (const at of [0, 1]) {
            const list = app.map((x, i) => (i === at ? { ...x, ...extra } : x));
            expect(read([by(whole, id), ...list], APPS)?.verdict).not.toBe("pass");
          }
        }
      });
    });
  }
  it("for the maintainer's own marker, takes no part that is edited or by someone else", () => {
    const [one, two] = formatMarkers(review);
    const read = (comments: Comment[]) => maintainerMarker({ kind: "review", head: HEAD, comments, env: OFF })?.verdict;
    expect(read([by(one), by(two)])).toBe("pass");
    const whole = by(formatMarker(review));
    expect(read([whole, by(one, { includesCreatedEdit: true }), by(two)])).toBe("fail");
    expect(read([whole, by(one), by(two, { includesCreatedEdit: true })])).toBe("fail");
    const colleague = { author: { login: "ada" } };
    expect(newestMarker({ kind: "review", head: HEAD, comments: [by(one, colleague), by(two, colleague)], env: OFF })?.verdict).toBe("pass");
    expect(read([by(one, colleague), by(two, colleague)])).toBeUndefined();
  });
  it("for a group, takes no part that is edited or by someone else", () => {
    const [one, two] = formatGroupMarkers(group);
    const read = (comments: Comment[]) => newestGroupMarker({ comments, env: OFF });
    for (const extra of [{ includesCreatedEdit: true }, { author: { login: "ada" } }]) {
      expect(read([by(one, extra), by(two)])?.why).toContain("does not follow");
      expect(read([by(one), by(two, extra)])?.why).toContain("the newest one is");
    }
  });
  it("is one marker at one head", () => {
    const [one, two] = formatMarkers(review);
    const read = (...texts: string[]) => newestMarkerAnywhere({ kind: "review", comments: texts.map((t) => by(t)), env: OFF });
    expect(read(one, two)).toMatchObject({ verdict: "pass", head: HEAD });
    expect(read(one, two.replace(HEAD, other))).toMatchObject({ verdict: "fail", head: other });
    const short = one.replace(HEAD, SHORT);
    expect(newestMarker({ kind: "review", head: HEAD, comments: [one, short, two].map((t) => by(t)), env: OFF })?.verdict).toBe("fail");
  });
  it("reads no part number that is not i/n", () => {
    for (const part of ["1", "0/2", "3/2", "1/0", "a/b", "1/2/3"]) {
      const text = formatMarker({ ...review, checks: ["drift"], part });
      expect([part, newestMarker({ kind: "review", head: HEAD, comments: [by(text)], env: OFF })?.verdict]).toEqual([part, "fail"]);
    }
  });
});

describe("maintainer statements", () => {
  it("is one approval, on the first line, exactly", () => {
    expect(maintainerLine("2026-12-21", HEAD)).toBe(`Maintainer review (2026-12-21): approved at head ${HEAD}`);
    expect(maintainerStatement(`${maintainerLine("2026-12-21", HEAD)}\nnotes`)).toEqual({ date: "2026-12-21", sha: HEAD });
    for (const bad of [
      `Maintainer review (2026-12-21): read at head ${HEAD}`,
      `Maintainer read (2026-12-21): read at head ${HEAD}`,
      `Maintainer review: approved at head ${HEAD}`,
      `Maintainer review (2026-12-21): approved at head ${HEAD}.`,
      `Maintainer review (2026-12-21): approved at head ${SHORT}`,
    ]) {
      expect(maintainerStatement(bad)).toBeNull();
    }
  });
  it("needs a named person, and with the Apps on a maintainer by id", () => {
    const body = maintainerLine("2026-12-21", HEAD);
    const people = new Set(["kylenesbit"]);
    const c = { author: { login: "kylenesbit" }, body };
    expect(maintainerSaid({ comment: c, head: HEAD, people, env: OFF })).toBe(true);
    expect(maintainerSaid({ comment: c, head: HEAD.replace("a", "b"), people, env: OFF })).toBe(false);
    expect(maintainerSaid({ comment: c, head: HEAD, people, env: APPS })).toBe(false);
    const byId = { ...c, author: { login: "kylenesbit", databaseId: 148360916 } };
    expect(maintainerSaid({ comment: byId, head: HEAD, people, env: APPS })).toBe(true);
    // Anyone with write access can edit it, and GitHub still shows its first author.
    for (const change of [
      { isMinimized: true },
      { includesCreatedEdit: true },
      { lastEditedAt: "2026-12-21T10:00:00Z" },
      { editor: { login: "mallory" } },
    ]) {
      for (const env of [OFF, APPS]) {
        expect(maintainerSaid({ comment: { ...byId, ...change }, head: HEAD, people, env })).toBe(false);
      }
    }
  });
});

describe("named exceptions and the quarantine line", () => {
  it("finds a PR's exception in its own entry only", () => {
    const entry = "---\ndate: 2026-12-21\npr: 12\nexception: e\nwhy: w\nevidence: v\n---\n";
    expect(exceptionLogged(entry, 12)).toBe(true);
    expect(exceptionLogged(entry, 1)).toBe(false);
    expect(exceptionLogged("## Exceptions log\n| 2026-12-21 | #12 | reason |\n", 12)).toBe(false);
  });
  it("reads the quarantine approval line exactly, from a trusted reviewer", () => {
    expect(approvesQuarantine("Read it.\nSecurity-review: approved\n")).toBe(true);
    expect(approvesQuarantine("Security-review: approved-ish")).toBe(false);
    expect(quarantineReviewerTrusted({ login: "kylenesbit" }, ["kylenesbit"], OFF)).toBe(true);
    expect(quarantineReviewerTrusted({ login: "kylenesbit" }, ["kylenesbit"], APPS)).toBe(false);
    expect(quarantineReviewerTrusted({ login: "publisher-agent-reviewer[bot]", type: "Bot" }, [], APPS)).toBe(true);
  });
});

describe("the macOS and Windows suite at one head", () => {
  const run = (status: string, conclusion: string, startedAt = "2026-12-21T10:00:00Z") => ({ status, conclusion, startedAt });
  it("passes, fails and waits through the shared status logic", () => {
    expect(platformAtHead([run("completed", "success")])).toBe("pass");
    expect(platformAtHead([run("completed", "failure")])).toBe("fail");
    expect(platformAtHead([run("in_progress", "")])).toBe("pending");
  });
  it("the newest run decides: a rerun's pass replaces a failure, a cancelled rerun fails", () => {
    expect(platformAtHead([run("completed", "failure", "2026-12-21T09:00:00Z"), run("completed", "success")])).toBe("pass");
    expect(platformAtHead([run("completed", "success", "2026-12-21T09:00:00Z"), run("completed", "cancelled")])).toBe("fail");
  });
  it("has no verdict from nothing, or from a skipped or neutral run", () => {
    expect(platformAtHead([])).toBe("none");
    expect(platformAtHead([run("completed", "skipped"), run("completed", "neutral")])).toBe("none");
  });
  it("names the label and the check once", () => {
    expect(PLATFORM_LABEL).toBe("cross-platform");
    expect(PLATFORM_CHECK).toBe("Cross Platform Tests / Platform: (macOS, Windows)");
    expect(hasLabel([{ name: "bug" }, { name: PLATFORM_LABEL }], PLATFORM_LABEL)).toBe(true);
    expect(hasLabel(undefined, PLATFORM_LABEL)).toBe(false);
  });
});

// ---- Drift ------------------------------------------------------------------

const SCRIPTS = path.resolve(import.meta.dir, "..");
/** The files allowed to define these: markers.mjs, the list itself and the decision logs' reader. */
const OWNERS = new Set(["release/markers.mjs", "release/security-paths.mjs", "release/process-decisions.mjs"]);

describe("batch records", () => {
  const sha = (c: string) => c.repeat(40);
  const record = {
    branch: "release/0.29",
    commit: sha("c"),
    tree: sha("d"),
    prs: [
      { number: 11, reviewed: sha("1"), merged: sha("2"), security: "none" },
      { number: 12, reviewed: sha("3"), merged: sha("4"), security: "pass" },
    ],
    results: { drift: "pass", "spec:a/b.spec.ts": "pass" },
  };
  const text = formatBatchRecord(record);
  const by = (body: string, extra: Record<string, unknown> = {}) => ({
    author: { login: "ada" }, authorAssociation: "MEMBER", body, ...extra,
  });
  const newest = (comments: unknown[], opts = {}) =>
    newestBatchRecord({ comments, env: OFF, ...opts });

  it("writes what it reads", () => {
    expect(text).toBe(
      [
        "Batch record (release/0.29): checks ran once, on the combined commit, not at each PR's head",
        `commit ${sha("c")}`,
        `tree ${sha("d")}`,
        `#11 reviewed ${sha("1")} merged ${sha("2")} security none`,
        `#12 reviewed ${sha("3")} merged ${sha("4")} security pass`,
        "checks drift=pass,spec:a/b.spec.ts=pass",
      ].join("\n"),
    );
    expect(newest([by(text)])).toEqual(record);
    expect(newest([by(`${text.replaceAll("\n", "\r\n")}\r\n`)])).toEqual(record);
  });

  it("takes a spec that ran no test as skipped, and no other check", () => {
    const at = (s: string) => newest([by(s)]);
    expect(at(text.replace("b.spec.ts=pass", "b.spec.ts=skipped")).results).toEqual({
      drift: "pass", "spec:a/b.spec.ts": "skipped",
    });
    expect(at(text.replace("drift=pass", "drift=skipped"))).toEqual({ malformed: true });
  });

  it("counts only from a member with write access, on a comment not hidden", () => {
    expect(newest([by(text, { authorAssociation: "CONTRIBUTOR" })])).toBeNull();
    expect(newest([by(text)], { canWrite: () => false })).toBeNull();
    expect(newest([by(text, { isMinimized: true })])).toBeNull();
    expect(newest([by(text)], { env: APPS })).toBeNull();
    expect(newest([by("Ready to merge as a set.")])).toBeNull();
  });

  it("the newest decides, and a near miss reads as malformed, never as the older one", () => {
    const later = formatBatchRecord({ ...record, tree: sha("e") });
    expect(newest([by(text), by(later)])).toEqual({ ...record, tree: sha("e") });
    const lines = text.split("\n");
    const bad: Record<string, string> = {
      "short sha": text.replace(sha("c"), "c".repeat(10)),
      "a failed check": text.replace("drift=pass", "drift=fail"),
      "a check twice": text.replace("drift=pass", "drift=pass,drift=pass"),
      "no checks": lines.slice(0, -1).join("\n"),
      "empty checks": text.replace(/checks drift.*$/, "checks "),
      "no tree": lines.filter((l) => !l.startsWith("tree")).join("\n"),
      "one PR": lines.filter((l) => !l.startsWith("#12")).join("\n"),
      "a PR twice": text.replace("#12", "#11"),
      "a security verdict of fail": text.replace("security pass", "security fail"),
      "no security verdict": text.replace(" security pass", ""),
      "text after it": `${text}\nmore`,
      "text before the header": text.replace("Batch record", "- **Batch record**"),
      "another claim": text.replace("checks ran once, on the combined commit, not at each PR's head", "checks ran at each head"),
      "another branch form": text.replace("release/0.29", "main"),
      "a withdrawal": "Batch record withdrawn: a check failed after all.",
    };
    for (const [what, body] of Object.entries(bad)) {
      expect([what, newest([by(text), by(body)])]).toEqual([what, { malformed: true }]);
    }
  });
});

function sources(dir: string, out: string[] = []): string[] {
  for (const e of readdirSync(dir, { withFileTypes: true })) {
    const p = path.join(dir, e.name);
    if (e.isDirectory()) {
      if (e.name !== "node_modules") sources(p, out);
    } else if (/\.(mjs|js|ts)$/.test(e.name) && !/\.spec\.ts$/.test(e.name)) {
      out.push(p);
    }
  }
  return out;
}

/** What a file defines that only markers.mjs or security-paths.mjs may. */
export function ownDefinitions(text: string): string[] {
  const found: string[] = [];
  // Every path-like token, quoted or not (a list may sit in a template, one per line).
  const tokens = new Set([...text.matchAll(/[\w./-]+/g)].map((m) => m[0].replace(/^\//, "")));
  const paths = ALL_SECURITY_PATHS.map((p) => p.replace(/^\//, "")).filter((p) => tokens.has(p));
  // A few modules named for another reason (flake-security.mjs's hub modules)
  // are fine; a list of them is not.
  if (paths.length >= 8) found.push(`a security-path list (${paths.slice(0, 3).join(", ")}, ...)`);
  if (/<!--\\s\*/.test(text) || /<!--\\\\s\*/.test(text)) found.push("a gate-marker regex");
  if (/Maintainer (review|read) \\\\?\(/.test(text)) found.push("a maintainer-statement regex");
  if (/["']Security-review: approved["']/.test(text)) found.push("the quarantine approval line");
  // A string holding the exceptions' directory; a path in a comment is prose.
  if (/Exceptions log\\b|["'`][^"'`\n]*process-decisions\/exceptions\//.test(text)) found.push("an exceptions-log reader");
  // Quoted only: a backticked name in a comment is prose.
  if (/["']Cross Platform Tests \/ Platform: \(macOS, Windows\)["']/.test(text)) found.push("the platform check name");
  if (/["']cross-platform["']/.test(text)) found.push("the platform label");
  // A string or regex holding the prefix; a backticked name in a comment is prose.
  if (/["']sync\/|`sync\/\$\{|sync\\\/|["']forward\/|`forward\/\$\{|forward\\\//.test(text)) found.push("a sync-branch prefix");
  return found;
}

describe("one definition (drift)", () => {
  it("catches each kind of copy", () => {
    const list = ALL_SECURITY_PATHS.slice(0, 8).map((p) => `"${p}"`).join(", ");
    expect(ownDefinitions(`const L = [${list}];`)[0]).toContain("a security-path list");
    const text = ALL_SECURITY_PATHS.slice(0, 8).map((p) => `${p.slice(1)}  # why`).join("\n");
    expect(ownDefinitions(`const T = \`\n${text}\n\`;`)[0]).toContain("a security-path list");
    expect(ownDefinitions("const re = /<!--\\s*review:/;")).toEqual(["a gate-marker regex"]);
    expect(ownDefinitions("new RegExp(`^Maintainer review \\\\(`)")).toEqual(["a maintainer-statement regex"]);
    expect(ownDefinitions('const L = "Security-review: approved";')).toEqual(["the quarantine approval line"]);
    expect(ownDefinitions('const b = "sync/0.29";')).toEqual(["a sync-branch prefix"]);
    expect(ownDefinitions('const C = "Cross Platform Tests / Platform: (macOS, Windows)";')).toEqual(["the platform check name"]);
    expect(ownDefinitions('const L = "cross-platform";')).toEqual(["the platform label"]);
    expect(ownDefinitions("const re = /^forward\\//;")).toEqual(["a sync-branch prefix"]);
    expect(ownDefinitions("const b = `sync/${minor}-${sha}`;")).toEqual(["a sync-branch prefix"]);
    expect(ownDefinitions('log(`needs "Maintainer review (YYYY-MM-DD): approved at head x"`)')).toEqual([]);
    expect(ownDefinitions("// a `sync/<minor>` branch, a `Security-review: approved` line")).toEqual([]);
    expect(ownDefinitions('const p = `docs/process-decisions/exceptions/${pr}.md`;')).toEqual(["an exceptions-log reader"]);
    expect(ownDefinitions("// logged in docs/process-decisions/exceptions/<pr>.md on main")).toEqual([]);
  });
  it("finds none outside markers.mjs, security-paths.mjs and process-decisions.mjs", () => {
    const offenders: string[] = [];
    for (const file of sources(SCRIPTS)) {
      const rel = path.relative(SCRIPTS, file).split(path.sep).join("/");
      if (OWNERS.has(rel)) continue;
      for (const what of ownDefinitions(readFileSync(file, "utf8"))) offenders.push(`${rel}: ${what}`);
    }
    expect(offenders).toEqual([]);
  });
});
