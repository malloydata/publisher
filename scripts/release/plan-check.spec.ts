// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { validate } from "./ledger.mjs";
import {
  applyRun,
  BriefMarkersRefused,
  briefBody,
  briefMarkers,
  checkPlan,
  dependsOf,
  domainsOf,
  filled,
  generate,
  main,
  parsePlan,
  PlanError,
  rowMarker,
  sizeOf,
  splitRow,
  stepId,
} from "./plan-check.mjs";

type Call = string[];
/** A fake `gh`: issue list answers `listed`, issue create numbers from 5001. */
function fakeGh(opts: { failCreateAfter?: number; failList?: boolean } = {}) {
  const fake = {
    calls: [] as Call[],
    listed: [] as {
      number: number;
      body: string;
      author?: { login: string };
      state?: string;
    }[],
    failEdit: false,
    /** What `gh issue view` says of an issue, by number; default: mine, open. */
    issues: {} as Record<
      number,
      { author?: string; state?: string; pr?: boolean; gone?: boolean }
    >,
    /** Issue bodies by number: `gh issue view --json body` reads, edit writes. */
    bodies: {} as Record<number, string>,
    failCreateAfter: opts.failCreateAfter ?? Infinity,
    next: 5000,
    creates: () => fake.calls.filter((c) => c[1] === "create"),
    run: (args: Call) => {
      fake.calls.push(args);
      if (args[0] === "api") return { status: 0, stdout: "me\n", stderr: "" };
      if (args[1] === "view" && args[args.length - 1] === "body") {
        const n = Number(args[2]);
        return {
          status: 0,
          stdout: JSON.stringify({ body: fake.bodies[n] ?? "" }),
          stderr: "",
        };
      }
      if (args[1] === "view") {
        const n = Number(args[2]);
        if (fake.issues[n]?.gone) {
          return {
            status: 1,
            stdout: "",
            stderr: `GraphQL: Could not resolve to an issue or pull request with the number of ${n}.`,
          };
        }
        return {
          status: 0,
          stdout: JSON.stringify({
            number: Number(args[2]),
            state: fake.issues[Number(args[2])]?.state ?? "OPEN",
            author: { login: fake.issues[Number(args[2])]?.author ?? "me" },
            url: `https://github.com/o/r/${fake.issues[n]?.pr ? "pull" : "issues"}/${n}`,
          }),
          stderr: "",
        };
      }
      if (args[1] === "edit" && fake.failEdit) {
        return { status: 1, stdout: "", stderr: "HTTP 502" };
      }
      if (args[1] === "edit") fake.bodies[Number(args[2])] = args.at(-1)!;
      if (args[1] === "list") {
        const listed = fake.listed.map((i) => ({
          author: { login: "me" },
          state: "OPEN",
          url: `https://github.com/o/r/issues/${i.number}`,
          ...i,
        }));
        return opts.failList
          ? { status: 1, stdout: "", stderr: "HTTP 502" }
          : { status: 0, stdout: JSON.stringify(listed), stderr: "" };
      }
      if (args[1] === "create") {
        if (fake.creates().length > fake.failCreateAfter) {
          return { status: 1, stdout: "", stderr: "rate limited" };
        }
        return {
          status: 0,
          stdout: `https://github.com/o/r/issues/${++fake.next}\n`,
          stderr: "",
        };
      }
      return { status: 0, stdout: "", stderr: "" };
    },
  };
  return fake;
}

const readLedger = (dir: string) =>
  JSON.parse(readFileSync(path.join(dir, "ledger.json"), "utf8"));

/** The plan with one Part 4 row's line rewritten. */
function withRow(plan: string, order: string, f: (line: string) => string) {
  const re = new RegExp(`^\\| ${order} +\\|`);
  let hit = 0;
  const out = plan
    .split("\n")
    .map((l) => (re.test(l) && ++hit ? f(l) : l))
    .join("\n");
  if (hit !== 1) throw new Error(`row ${order} found ${hit} times`);
  return out;
}

const FIXTURES = path.join(import.meta.dir, "fixtures", "plans");
const PLAN = "docs/plans/0.99.0-plan.md";
const text = readFileSync(path.join(FIXTURES, "0.99.0-plan.md"), "utf8");
const old = readFileSync(path.join(FIXTURES, "old-shape-plan.md"), "utf8");
// A Windows checkout's core.autocrlf gives the template CRLF; the specs below
// match it with \n.
const TEMPLATE = readFileSync(
  path.join(import.meta.dir, "..", "..", "docs", "plans", "TEMPLATE-plan.md"),
  "utf8",
).replace(/\r\n/g, "\n");

function run(...args: string[]) {
  return spawnSync(
    "node",
    [path.join(import.meta.dir, "plan-check.mjs"), ...args],
    { encoding: "utf8" },
  );
}

describe("cells", () => {
  it("counts none as filled and a placeholder as not", () => {
    expect(filled("none")).toBe(true);
    expect(filled("2.4 row 1")).toBe(true);
    for (const c of [
      "",
      "—",
      "-",
      "TBD",
      "unknown",
      "unset (D10)",
      "**to confirm**",
      "maybe?",
      "pending",
    ]) {
      expect(filled(c)).toBe(false);
    }
  });

  it("splits a row, keeping an escaped bar", () => {
    expect(splitRow("| a | `x\\|y` | c |")).toEqual(["a", "`x|y`", "c"]);
  });

  it("reads domains, sizes and step ids", () => {
    expect(domainsOf("`storage/`, `service/versions/`")).toEqual([
      "storage/",
      "service/versions/",
    ]);
    expect(domainsOf("none")).toEqual([]);
    expect(sizeOf("~40")).toBe(40);
    expect(sizeOf("large")).toBe(Infinity);
    expect(sizeOf(">100")).toBe(101);
    expect(sizeOf("")).toBe(null);
    expect(stepId("2a–2e")).toBe("pr-2a-2e");
  });

  it("takes dependencies only from rows, and keeps the rest as text", () => {
    const orders = ["M0", "C1", "3", "30"];
    expect(dependsOf("none", orders)).toEqual({ rows: [], external: null });
    expect(dependsOf("M0", orders)).toEqual({ rows: ["M0"], external: null });
    expect(dependsOf("PR 3 and M0", orders)).toEqual({
      rows: ["M0", "3"],
      external: null,
    });
    // A bare number is never read as a row: "0.28.3" is a release.
    expect(dependsOf("#2771 (0.28.3)", orders)).toEqual({
      rows: [],
      external: "#2771 (0.28.3)",
    });
    expect(dependsOf("C1; malloydata/malloy#3316", orders).external).toBe(
      "C1; malloydata/malloy#3316",
    );
  });
});

describe("the report", () => {
  const report = checkPlan(text, PLAN);
  const row = (o: string) => report.rows.find((r) => r.order === o)!;

  it("reads the release and the rows", () => {
    expect(report.release).toBe("0.99.0");
    expect(report.rows.map((r) => r.order)).toEqual([
      "M0",
      "C1",
      "C2",
      "3",
      "4",
    ]);
    expect(report.total).toBe(4);
  });

  it("gates each row on its own cells", () => {
    expect(row("M0").start.ready && row("M0").land.ready).toBe(true);
    expect(row("C1").start.ready).toBe(true);
    expect(row("C1").land.missing).toEqual(["Consumers", "Monitoring"]);
    expect(row("3").start).toEqual({ ready: false, missing: ["Design"] });
    expect(row("3").land.ready).toBe(false);
    expect(row("4").skipped).toBe("deferred");
    expect(report.readyToStart).toBe(3);
    expect(report.readyToLand).toBe(2);
  });

  it("warns on a row that crosses domains or is over CodeRabbit's limit", () => {
    expect(row("C1").warnings.join(" ")).toContain("crosses 2 domains");
    expect(row("C1").warnings.join(" ")).toContain("over 100 files");
    expect(row("M0").warnings).toEqual([]);
  });
});

describe("failing closed", () => {
  it("refuses a plan without the template's columns", () => {
    expect(() => parsePlan(old, "old-shape-plan.md")).toThrow(
      /no "Domains", "Size", "Design"/,
    );
  });

  it("refuses a plan with no Part 4, a short row, a repeated order or no version", () => {
    expect(() => parsePlan("# Release plan: 0.1.0\n", "")).toThrow(PlanError);
    const short = text.replace("| M0    | new", "| M0    ");
    expect(() => parsePlan(short, PLAN)).toThrow(/cells where the header/);
    const twice = text.replace("| C2 ", "| M0 ");
    expect(() => parsePlan(twice, PLAN)).toThrow(/listed twice/);
    expect(() => parsePlan(text.replace("0.99.0", "<minor>"), "x.md")).toThrow(
      /no release version/,
    );
  });

  it('requires a "People do" table from 0.31.0, and grandfathers earlier plans', () => {
    const none = text.replace(/## People do[\s\S]*?(?=## 1\. Scope)/, "");
    expect(() => parsePlan(none, PLAN)).toThrow(/no "## People do" section/);
    const early = none.replace(
      "# Release plan: 0.99.0",
      "# Release plan: 0.30.0",
    );
    expect(parsePlan(early, "x.md").minor).toBe("0.30.0");
    const noWhen = text.replace("| When ", "| Time ");
    expect(() => parsePlan(noWhen, PLAN)).toThrow(/no "When" column/);
    const empty = text.replace(
      /\| Give the landing approval[^\n]*/,
      "|  |  |  |",
    );
    expect(() => parsePlan(empty, PLAN)).toThrow(/lists no step/);
  });

  it("refuses the empty template, which has no rows", () => {
    expect(() =>
      parsePlan(TEMPLATE.replace("<minor>", "0.1.0"), "TEMPLATE-plan.md"),
    ).toThrow(/no PR rows/);
  });

  it("the template's Part 4 header is one plan-check reads", () => {
    const filledRow =
      "| 1 | new | a | none | 3 | none | none | none | none | none | none |";
    const plan = TEMPLATE.replace("<minor>", "0.1.0").replace(
      /\|( +\|){11}\n\nCritical path/,
      `${filledRow}\n\nCritical path`,
    );
    expect(checkPlan(plan, "x").rows[0].land.ready).toBe(true);
    expect(checkPlan(plan, "x").warnings).toEqual([]);
    const current = plan.replace(
      "# Release plan: 0.1.0",
      "# Release plan: 0.31.0",
    );
    expect(checkPlan(current, "x").rows[0].land.ready).toBe(true);
  });

  it("warns from 0.31.0 when no target date is set", () => {
    const row = (value: string) =>
      text.replace(
        "| Release trigger | every row landed |",
        `| Target date | ${value} |`,
      );
    const warnings = (plan: string) => checkPlan(plan, PLAN).warnings.join(" ");
    expect(warnings(text)).toContain("Target date");
    expect(warnings(row("Set at the start"))).toContain("Target date");
    expect(warnings(row("2027-02-31"))).toContain("Target date");
    expect(warnings(row("2027-01-01"))).toBe("");
    const early = text.replace(
      "# Release plan: 0.99.0",
      "# Release plan: 0.30.0",
    );
    expect(checkPlan(early, "x.md").warnings).toEqual([]);
  });
});

describe("the CLI", () => {
  const fixture = path.join(FIXTURES, "0.99.0-plan.md");

  it("exits 1 when some row is not ready to land, 2 when unparsable", () => {
    const r = run(fixture);
    expect(r.status).toBe(1);
    expect(r.stdout).toContain("3 of 4 rows ready to start, 2 ready to land.");
    expect(run(path.join(FIXTURES, "old-shape-plan.md")).status).toBe(2);
    expect(run(path.join(FIXTURES, "missing.md")).status).toBe(2);
    expect(run(fixture, "--stage", "soon").status).toBe(2);
  });

  it("gates one row with --row", () => {
    expect(run(fixture, "--row", "M0").status).toBe(0);
    expect(run(fixture, "--row", "c1").status).toBe(0);
    expect(run(fixture, "--row", "C1", "--stage", "land").status).toBe(1);
    expect(run(fixture, "--row", "3").status).toBe(1);
    expect(run(fixture, "--row", "4").status).toBe(1);
    expect(run(fixture, "--row", "Z9").status).toBe(2);
  });

  it("refuses --apply without a ledger directory", () => {
    expect(run(fixture, "--generate", "--apply").status).toBe(2);
  });
});

describe("--generate", () => {
  it("makes one step per live row, with Part 16's steps, that validates", () => {
    const gen = generate(text, PLAN);
    expect(gen.ledger.steps.map((s: { id: string }) => s.id)).toEqual([
      "pr-m0",
      "pr-c1",
      "pr-c2",
      "pr-3",
      "checkpoint-storage",
      "landing",
    ]);
    const by = (id: string) =>
      gen.ledger.steps.find((s: { id: string }) => s.id === id);
    expect(by("pr-c2").dependsOn).toEqual(["pr-c1"]);
    expect(by("pr-c2").inputs.waitsOn).toBe("C1; malloydata/malloy#3316");
    expect(by("pr-c2").inputs.pr).toBe(4001);
    expect(by("pr-c1").inputs.issue).toBe(2893);
    expect(by("pr-3").status).toBe("blocked");
    expect(by("pr-3").inputs.blockedBy).toEqual(["Design"]);
    expect(by("checkpoint-storage").dependsOn).toEqual(["pr-c1", "pr-c2"]);
    expect(validate(gen.ledger).problems).toEqual([]);
  });

  it("writes one brief per row, shaped like the nightly brief", () => {
    const gen = generate(text, PLAN);
    expect(gen.items).toHaveLength(4);
    const c1 = gen.items.find((i: { order: string }) => i.order === "C1")!;
    expect(c1.title).toBe("0.99.0 C1: the content store");
    for (const part of [
      "<!-- plan-row: 0.99.0 C1 -->",
      "**Base:** `release/0.99`",
      "`pr-c1` on `release-state/0990`",
      "**Impact:**",
      "`file:line`",
      "**The failing test first,**",
      "**Conflicts**",
      "gh workflow run build.yml --ref",
      "gh workflow run connection-integration-tests.yml --ref",
      "**Ask categories**",
      "**Warning:** this row crosses 2 domains",
      "plan-check.mjs docs/plans/0.99.0-plan.md --row C1",
    ]) {
      expect(c1.body).toContain(part);
    }
  });

  it("refuses a Part 16 step that names nothing", () => {
    const bad = text.replace("PR C1, PR C2", "PR C9, PR C2");
    expect(() => generate(bad, PLAN)).toThrow(/depends on "PR C9"/);
  });

  it("keeps an existing ledger's steps and unblocks a row the plan made ready", () => {
    const first = generate(text, PLAN).ledger;
    first.steps[0].status = "claimed";
    first.steps[0].claimedBy = "agent";
    first.steps[0].leaseUntil = null;
    const fixed = text.replace(/\| to confirm( *)\|/, "| D7         $1|");
    const gen = generate(fixed, PLAN, first);
    expect(gen.added).toEqual([]);
    expect(gen.unblocked).toEqual(["pr-3"]);
    expect(gen.ledger.steps[0].status).toBe("claimed");
    expect(
      gen.ledger.steps.find((s: { id: string }) => s.id === "pr-3").status,
    ).toBe("pending");
    expect(() => generate(text, PLAN, { ...first, release: "0.98.0" })).toThrow(
      /ledger is for 0.98.0/,
    );
  });

  it("--apply creates only the missing issues, then writes the ledger", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "plan-check-"));
    const fake = fakeGh();
    const gen = generate(text, PLAN);
    const res = applyRun(gen, dir, { repo: "o/r", runGh: fake.run });
    expect(res.failure).toBe(null);
    // C1 already has #2893; M0, C2 and 3 get one each.
    expect(res.created.map((c: { step: string }) => c.step)).toEqual([
      "pr-m0",
      "pr-c2",
      "pr-3",
    ]);
    expect(fake.creates()).toHaveLength(3);
    expect(fake.creates()[0].slice(0, 4)).toEqual([
      "issue",
      "create",
      "--repo",
      "o/r",
    ]);
    const written = readLedger(dir);
    expect(written.steps[0].inputs.issue).toBe(5001);
    expect(readFileSync(path.join(dir, "SUMMARY.md"), "utf8")).toContain(
      "# 0.99.0 release ledger",
    );
    // A re-run creates nothing: the ledger holds every issue.
    const again = generate(text, PLAN, written);
    const res2 = applyRun(again, dir, { repo: "o/r", runGh: fake.run });
    expect(res2.created).toEqual([]);
    expect(fake.creates()).toHaveLength(3);
  });

  it("refuses a dependency cycle, dry and applied, before touching anything", () => {
    const cyclic = withRow(text, "M0", (l) =>
      l.replace(/(\|\s*8\s*\|\s*)none/, "$1C2  "),
    );
    expect(() => generate(cyclic, PLAN)).toThrow(/cycle/);
    const dir = mkdtempSync(path.join(tmpdir(), "plan-check-"));
    writeFileSync(path.join(dir, "plan.md"), cyclic);
    const fake = fakeGh();
    const quiet = { log: () => {}, err: () => {}, runGh: fake.run };
    expect(main([path.join(dir, "plan.md"), "--generate"], quiet)).toBe(2);
    const apply = [
      path.join(dir, "plan.md"),
      "--generate",
      "--apply",
      "--ledger-dir",
      dir,
    ];
    expect(main(apply, quiet)).toBe(2);
    expect(main(apply, quiet)).toBe(2);
    expect(fake.calls).toEqual([]);
    expect(existsSync(path.join(dir, "ledger.json"))).toBe(false);
  });

  it("a re-run after a partial failure creates no duplicate issue", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "plan-check-"));
    writeFileSync(path.join(dir, "plan.md"), text);
    const args = [
      path.join(dir, "plan.md"),
      "--generate",
      "--apply",
      "--ledger-dir",
      dir,
    ];
    const logs: string[] = [];
    const out = {
      log: (s: string) => logs.push(s),
      err: (s: string) => logs.push(s),
    };
    // First run: one issue is created, then gh fails.
    const fake = fakeGh({ failCreateAfter: 1 });
    expect(main(args, { ...out, runGh: fake.run })).toBe(1);
    expect(logs.join("\n")).toContain("rate limited");
    expect(readLedger(dir).steps[0].inputs.issue).toBe(5001);
    // Second run, with search lagging (the new issue not yet listed): the
    // ledger already names it, so only the other two are created.
    fake.failCreateAfter = Infinity;
    fake.listed = [];
    expect(main(args, { ...out, runGh: fake.run })).toBe(0);
    // Three issues in all (the failed call made none).
    expect(fake.next - 5000).toBe(3);
    const issues = readLedger(dir).steps.map(
      (s: { inputs: { issue?: number } }) => s.inputs.issue,
    );
    expect(issues.slice(0, 4)).toEqual([5001, 2893, 5002, 5003]);
  });

  it("reuses an issue that carries the row's marker when the ledger lost it", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "plan-check-"));
    const fake = fakeGh();
    fake.listed = [
      { number: 77, body: `${rowMarker("0.99.0", "C2")}\nbrief` },
      { number: 78, body: `${rowMarker("0.98.0", "M0")}\nanother release` },
    ];
    const res = applyRun(generate(text, PLAN), dir, {
      repo: "o/r",
      runGh: fake.run,
    });
    expect(res.reused).toEqual([{ step: "pr-c2", issue: 77 }]);
    expect(res.created.map((c: { step: string }) => c.step)).toEqual([
      "pr-m0",
      "pr-3",
    ]);
  });

  it("never reuses another author's issue, or a closed one, that carries the marker", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "plan-check-"));
    const fake = fakeGh();
    fake.listed = [
      {
        number: 90,
        body: `${rowMarker("0.99.0", "M0")}\nplanted`,
        author: { login: "someone-else" },
      },
      {
        number: 91,
        body: `${rowMarker("0.99.0", "C2")}\nold`,
        state: "CLOSED",
      },
    ];
    const res = applyRun(generate(text, PLAN), dir, {
      repo: "o/r",
      runGh: fake.run,
    });
    expect(res.reused).toEqual([]);
    expect(res.created.map((c: { step: string }) => c.step)).toEqual([
      "pr-m0",
      "pr-c2",
      "pr-3",
    ]);
    const list = fake.calls.find((c) => c[1] === "list")!;
    expect(list).toContain("--author");
    expect(list[list.indexOf("--author") + 1]).toBe("me");
    expect(list[list.indexOf("--state") + 1]).toBe("open");
  });

  it("reads back an issue the ledger records instead of searching for it", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "plan-check-"));
    const fake = fakeGh();
    applyRun(generate(text, PLAN), dir, { repo: "o/r", runGh: fake.run });
    fake.calls.length = 0;
    const res = applyRun(generate(text, PLAN, readLedger(dir)), dir, {
      repo: "o/r",
      runGh: fake.run,
    });
    expect(res.created).toEqual([]);
    expect(fake.calls.filter((c) => c[1] === "view").map((c) => c[2])).toEqual([
      "5001",
      "2893",
      "5002",
      "5003",
    ]);
    expect(fake.calls.some((c) => c[1] === "list")).toBe(false);
  });

  it("keeps an unblocked step blocked until its issue edit succeeds", () => {
    const first = generate(text, PLAN).ledger;
    first.steps.find((s: { id: string }) => s.id === "pr-3").inputs.issue = 42;
    const fixed = text.replace(/\| to confirm( *)\|/, "| D7         $1|");
    const dir = mkdtempSync(path.join(tmpdir(), "plan-check-"));
    const fake = fakeGh();
    fake.failEdit = true;
    const res = applyRun(generate(fixed, PLAN, first), dir, {
      repo: "o/r",
      runGh: fake.run,
    });
    expect(res.failure).toContain("issue edit #42");
    const pr3 = (l: { steps: { id: string; status: string }[] }) =>
      l.steps.find((s) => s.id === "pr-3")!.status;
    expect(pr3(readLedger(dir))).toBe("blocked");
    fake.failEdit = false;
    const again = applyRun(generate(fixed, PLAN, readLedger(dir)), dir, {
      repo: "o/r",
      runGh: fake.run,
    });
    expect(again.failure).toBe(null);
    expect(again.updated).toEqual([{ step: "pr-3", issue: 42 }]);
    expect(pr3(readLedger(dir))).toBe("pending");
  });

  it("stops, editing and creating nothing, when a named issue is not this account's open issue", () => {
    const fixed = text.replace(/\| to confirm( *)\|/, "| D7         $1|");
    const cases: [
      string,
      number,
      { author?: string; state?: string; pr?: boolean; gone?: boolean },
    ][] = [
      ["a recorded issue by another author", 42, { author: "someone-else" }],
      ["a recorded closed issue", 42, { state: "CLOSED" }],
      ["a recorded number that is the run's own PR", 42, { pr: true }],
      ["a recorded issue that no longer exists", 42, { gone: true }],
      ["a plan-cell issue by another author", 2893, { author: "someone-else" }],
    ];
    for (const [what, n, view] of cases) {
      const first = generate(text, PLAN).ledger;
      if (n === 42) {
        first.steps.find((s: { id: string }) => s.id === "pr-3").inputs.issue =
          42;
      }
      const dir = mkdtempSync(path.join(tmpdir(), "plan-check-"));
      writeFileSync(path.join(dir, "plan.md"), n === 42 ? fixed : text);
      writeFileSync(
        path.join(dir, "ledger.json"),
        `${JSON.stringify(first, null, 2)}\n`,
      );
      const fake = fakeGh();
      fake.issues[n] = view;
      const logs: string[] = [];
      const code = main(
        [
          path.join(dir, "plan.md"),
          "--generate",
          "--apply",
          "--ledger-dir",
          dir,
        ],
        { runGh: fake.run, log: () => {}, err: (s: string) => logs.push(s) },
      );
      expect(code, what).toBe(2);
      expect(logs.join(" "), what).toContain(`#${n}`);
      expect(logs.join(" "), what).toContain(n === 42 ? "row 3" : "row C1");
      expect(
        fake.calls.filter((c) => ["edit", "create", "list"].includes(c[1])),
        what,
      ).toEqual([]);
      const step = readLedger(dir).steps.find(
        (s: { id: string }) => s.id === (n === 42 ? "pr-3" : "pr-c1"),
      );
      expect(step.inputs.issue, what).toBe(n);
    }
  });

  it("edits a found issue for an unblocked row before it turns pending", () => {
    const first = generate(text, PLAN).ledger;
    const fixed = text.replace(/\| to confirm( *)\|/, "| D7         $1|");
    const gen = generate(fixed, PLAN, first);
    expect(gen.unblocked).toEqual(["pr-3"]);
    const dir = mkdtempSync(path.join(tmpdir(), "plan-check-"));
    const fake = fakeGh();
    fake.listed = [{ number: 55, body: `${rowMarker("0.99.0", "3")}\nold` }];
    fake.failEdit = true;
    const res = applyRun(gen, dir, { repo: "o/r", runGh: fake.run });
    expect(res.reused).toContainEqual({ step: "pr-3", issue: 55 });
    expect(res.failure).toContain("issue edit #55");
    const pr3 = () =>
      readLedger(dir).steps.find((s: { id: string }) => s.id === "pr-3");
    expect(pr3().status).toBe("blocked");
    expect(pr3().inputs.issue).toBe(55);
    fake.failEdit = false;
    const again = applyRun(generate(fixed, PLAN, readLedger(dir)), dir, {
      repo: "o/r",
      runGh: fake.run,
    });
    expect(again.updated).toEqual([{ step: "pr-3", issue: 55 }]);
    expect(pr3().status).toBe("pending");
  });

  it("returns a deferred step to blocked or pending when the row comes back", () => {
    const first = generate(text, PLAN).ledger;
    const later = withRow(text, "3", (l) => l.replace("| new  ", "| deferred"));
    const deferredLedger = generate(later, PLAN, first).ledger;
    const back = generate(text, PLAN, deferredLedger);
    const step = (l: { steps: { id: string }[] }) =>
      l.steps.find((s) => s.id === "pr-3") as {
        status: string;
        inputs: { deferred?: string };
      };
    expect(back.restored).toEqual(["pr-3"]);
    expect(step(back.ledger).status).toBe("blocked");
    expect(step(back.ledger).inputs.deferred).toBeUndefined();
    const ready = text.replace(/\| to confirm( *)\|/, "| D7         $1|");
    expect(step(generate(ready, PLAN, deferredLedger).ledger).status).toBe(
      "pending",
    );
  });

  it("refuses when the issue search fails, creating nothing", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "plan-check-"));
    const fake = fakeGh({ failList: true });
    const res = applyRun(generate(text, PLAN), dir, {
      repo: "o/r",
      runGh: fake.run,
    });
    expect(res.failure).toContain("issue list failed");
    expect(fake.creates()).toEqual([]);
  });

  it("updates the issue of a row the plan unblocked", () => {
    const first = generate(text, PLAN).ledger;
    first.steps.find((s: { id: string }) => s.id === "pr-3").inputs.issue = 42;
    const fixed = text.replace(/\| to confirm( *)\|/, "| D7         $1|");
    const gen = generate(fixed, PLAN, first);
    const dir = mkdtempSync(path.join(tmpdir(), "plan-check-"));
    const fake = fakeGh();
    const res = applyRun(gen, dir, { repo: "o/r", runGh: fake.run });
    expect(res.updated).toEqual([{ step: "pr-3", issue: 42 }]);
    const edit = fake.calls.find((c) => c[1] === "edit")!;
    expect(edit.slice(0, 3)).toEqual(["issue", "edit", "42"]);
    expect(edit[edit.length - 1]).toContain("**Ready to start:** yes");
  });

  it("keeps a body people wrote byte for byte, and a second apply updates its brief in place", () => {
    const first = generate(text, PLAN).ledger;
    first.steps.find((s: { id: string }) => s.id === "pr-3").inputs.issue = 42;
    const fixed = text.replace(/\| to confirm( *)\|/, "| D7         $1|");
    const fake = fakeGh();
    // Trailing whitespace and no final newline: kept exactly as written.
    const human = "## What we saw\n\nNotes people wrote.  \n\n\t";
    fake.bodies[42] = human;
    const tmp = () => mkdtempSync(path.join(tmpdir(), "plan-check-"));
    const res = applyRun(generate(fixed, PLAN, first), tmp(), {
      repo: "o/r",
      runGh: fake.run,
    });
    expect(res.failure).toBe(null);
    const [begin, end] = briefMarkers("0.99.0", "3");
    const once = fake.bodies[42];
    expect(once.startsWith(human)).toBe(true);
    expect(once.slice(human.length).startsWith(`\n\n${begin}\n`)).toBe(true);
    expect(once).toContain("**Ready to start:** yes");
    expect(once.endsWith(`\n${end}`)).toBe(true);

    // People add text after the brief; the next apply rewrites only the brief.
    const after = "\n\nA later note in the body.\n";
    fake.bodies[42] = `${once}${after}`;
    const brief = generate(fixed, PLAN, first).items.find(
      (i: { step: string }) => i.step === "pr-3",
    )!.body;
    const changed = brief.replace(
      "**Ready to start:** yes",
      "**Ready to start:** again",
    );
    const twice = briefBody(fake.bodies[42], "0.99.0", "3", changed);
    const outside = (body: string) => [
      body.slice(0, body.indexOf(begin)),
      body.slice(body.indexOf(end) + end.length),
    ];
    expect(outside(twice)).toEqual(outside(fake.bodies[42]));
    expect(outside(twice)[1]).toBe(after);
    expect(twice.split(begin)).toHaveLength(2);
    expect(twice).toContain("**Ready to start:** again");
    expect(twice).not.toContain("**Ready to start:** yes");

    // A second apply with the same brief leaves the body as it is.
    fake.bodies[42] = once;
    const edits = fake.calls.filter((c) => c[1] === "edit").length;
    const again = applyRun(generate(fixed, PLAN, first), tmp(), {
      repo: "o/r",
      runGh: fake.run,
    });
    expect(again.updated).toEqual([{ step: "pr-3", issue: 42 }]);
    expect(fake.calls.filter((c) => c[1] === "edit").length).toBe(edits);
    expect(fake.bodies[42]).toBe(once);
  });

  it("refuses, editing nothing, any brief markers that are not one begin before one end", () => {
    const [begin, end] = briefMarkers("0.99.0", "3");
    const cases: [string, string][] = [
      ["a begin with no end", `notes\n${begin}\nhalf`],
      ["an end with no begin", `notes\n${end}\n`],
      ["a doubled begin", `a\n${begin}\nx\n${begin}\ny\n${end}\nz`],
      ["a second pair", `${begin}\nx\n${end}\nmid\n${begin}\ny\n${end}`],
      ["an end before its begin", `${end}\nx\n${begin}`],
    ];
    for (const [what, body] of cases) {
      expect(() => briefBody(body, "0.99.0", "3", "brief"), what).toThrow(
        BriefMarkersRefused,
      );
      const first = generate(text, PLAN).ledger;
      first.steps.find((s: { id: string }) => s.id === "pr-3").inputs.issue =
        42;
      const fixed = text.replace(/\| to confirm( *)\|/, "| D7         $1|");
      const dir = mkdtempSync(path.join(tmpdir(), "plan-check-"));
      const fake = fakeGh();
      fake.bodies[42] = body;
      const res = applyRun(generate(fixed, PLAN, first), dir, {
        repo: "o/r",
        runGh: fake.run,
      });
      expect(res.failure, what).toContain("row 3's issue");
      expect(
        fake.calls.filter((c) => c[1] === "edit"),
        what,
      ).toEqual([]);
      expect(fake.bodies[42], what).toBe(body);
      const pr3 = readLedger(dir).steps.find(
        (s: { id: string }) => s.id === "pr-3",
      );
      expect(pr3.status, what).toBe("blocked");
    }
  });

  it("starts an issue it creates as the marked section alone, and edits only that section later", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "plan-check-"));
    const fake = fakeGh();
    const gen = generate(text, PLAN);
    applyRun(gen, dir, { repo: "o/r", runGh: fake.run });
    const create = fake.creates()[0];
    const item = gen.items.find((i: { issue: number }) => i.issue === 5001)!;
    const [begin, end] = briefMarkers("0.99.0", item.order);
    const body = create[create.length - 1];
    expect(body).toBe(`${begin}\n${item.body}\n${end}`);
    // Text people add to it later is kept on the next edit.
    const added = `${body}\n\nNotes.`;
    expect(briefBody(added, "0.99.0", item.order, "new brief")).toBe(
      `${begin}\nnew brief\n${end}\n\nNotes.`,
    );
  });

  it("appends rather than replaces on an old apply-created issue whose body is the bare brief", () => {
    const old = `${rowMarker("0.99.0", "3")}\nthe old brief`;
    const [begin, end] = briefMarkers("0.99.0", "3");
    expect(briefBody(old, "0.99.0", "3", "brief")).toBe(
      `${old}\n\n${begin}\nbrief\n${end}`,
    );
  });

  it("defers an unstarted step whose row the plan has since deferred", () => {
    const first = generate(text, PLAN).ledger;
    const later = withRow(text, "3", (l) => l.replace("| new  ", "| deferred"));
    const gen = generate(later, PLAN, first);
    const step = gen.ledger.steps.find((s: { id: string }) => s.id === "pr-3");
    expect(step.status).toBe("deferred");
    expect(step.inputs.deferred).toBe("deferred");
    expect(gen.deferred).toEqual(["pr-3"]);
    expect(validate(gen.ledger).problems).toEqual([]);
  });

  it("refuses a plan whose every row is skipped", () => {
    const none = text
      .split("\n")
      .map((l) =>
        /^\| (M0|C1|C2|3) /.test(l)
          ? l.replace(/^(\|[^|]*\|)[^|]*\|/, "$1 deferred |")
          : l,
      )
      .join("\n");
    expect(() => checkPlan(none, PLAN)).toThrow(/every PR row is skipped/);
    expect(() => generate(none, PLAN)).toThrow(/every PR row is skipped/);
  });

  it("refuses, and never overwrites, a ledger.json that is not a ledger", () => {
    for (const bad of ["null", "{}", "[]", "not json"]) {
      const dir = mkdtempSync(path.join(tmpdir(), "plan-check-"));
      writeFileSync(path.join(dir, "plan.md"), text);
      writeFileSync(path.join(dir, "ledger.json"), bad);
      const logs: string[] = [];
      const fake = fakeGh();
      const code = main(
        [
          path.join(dir, "plan.md"),
          "--generate",
          "--apply",
          "--ledger-dir",
          dir,
        ],
        { runGh: fake.run, log: () => {}, err: (s: string) => logs.push(s) },
      );
      expect(code).toBe(2);
      expect(logs.join("\n")).toMatch(/not a ledger|not JSON/);
      expect(readFileSync(path.join(dir, "ledger.json"), "utf8")).toBe(bad);
      expect(fake.calls).toEqual([]);
    }
  });

  it("prints the run without writing anything by default", () => {
    const r = run(path.join(FIXTURES, "0.99.0-plan.md"), "--generate");
    expect(r.status).toBe(0);
    expect(r.stdout).toContain("dry run: nothing written");
    expect(r.stdout).toContain("gh issue create --repo malloydata/publisher");
    expect(r.stdout).toContain("Tracking issue: #2893 (exists)");
    // The previewed brief carries the plan-brief markers apply writes.
    expect(r.stdout).toMatch(/<!-- plan-brief:/);
  });
});
