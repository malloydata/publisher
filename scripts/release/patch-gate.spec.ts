// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
  afterAll,
  beforeAll,
  describe,
  expect,
  it,
  setDefaultTimeout,
} from "bun:test";
import { execFileSync, spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  compare,
  formatReport,
  parseAllow,
  PATHS,
  readTree,
  runGate,
  snapshot,
} from "./patch-gate.mjs";

const SRC = "packages/server/src/";

/** A small tree with one file per surface the gate reads. */
function tree(overrides: Record<string, string | undefined> = {}) {
  const base: Record<string, string | undefined> = {
    [PATHS.api]: [
      "openapi: 3.1.0",
      "info:",
      "  version: v0",
      "paths:",
      "  /status:",
      "    get:",
      "      summary: The status",
      "components:",
      "  schemas:",
      "    Status:",
      "      type: object",
      "",
    ].join("\n"),
    [PATHS.golden]: JSON.stringify({
      "NotFound A": { http: { status: 404, json: { message: "a not found" } } },
    }),
    [PATHS.tools]: JSON.stringify({
      tools: [{ name: "execute_query", description: "Run a query" }],
    }),
    [`${PATHS.registry}server.ts`]: [
      "export const s = [",
      "  setting({",
      '    key: "strictPublish",',
      "    type: boolean(),",
      "    default: true,",
      '    description: "Refuse a publish whose load finds an error.",',
      "  }),",
      "];",
      "",
    ].join("\n"),
    [`${PATHS.migrations}0001_first.ts`]: "export const up = 1;\n",
    [`${PATHS.migrations}index.ts`]: 'import "./0001_first";\n',
    [PATHS.configDoc]: [
      "# Configuration",
      "",
      "Intro text.",
      "",
      "## Settings",
      "",
      "| Setting | Default | Meaning |",
      "| --- | --- | --- |",
      "| `strictPublish` | `true` | Refuse a publish whose load finds an error. |",
      "",
    ].join("\n"),
    [`${SRC}errors.ts`]: [
      'export type ErrorReason = "NOT_FOUND" | "GONE" | OtherReason;',
      'export type OtherReason = "OTHER";',
      "export class GoneError extends Error {",
      "  constructor(name: string) {",
      "    super(`The package ${name} is gone and will not come back.`);",
      "  }",
      "}",
      "export const ERROR_TABLE = {",
      '  gone: { status: 410, reason: "GONE", retry: "none", scope: "all",',
      '    message: "This resource is gone for good." },',
      "};",
      "",
    ].join("\n"),
    [`${SRC}service/package.ts`]: [
      'export const ROUTE_REASONS = ["fresh", "stale"] as const;',
      'export const GATE_CODES = { a: "gate-a" } as const;',
      "export function load(name: string) {",
      '  logger.error("Model compilation failed", {});',
      "  logLoadFailure(`Error loading package ${name}`);",
      '  return { code: "load-model-refused", message: "The model was refused: " + name };',
      "}",
      "",
    ].join("\n"),
    [PATHS.deprecations]: [
      "export const DEPRECATIONS = [",
      '  { id: "old-flag", stage: "warned", removeIn: "1.0.0", oldForm: "`--old`" },',
      "];",
      "",
    ].join("\n"),
    [`${SRC}service/serve.ts`]: [
      'export interface Verdict { reason: "contract_missing" | "incompatible" }',
      'export const v = { reason: "off_surface" };',
      "",
    ].join("\n"),
    [`${SRC}service/package.spec.ts`]: 'const x = "load-only-in-a-spec";\n',
  };
  const files = new Map<string, string>();
  for (const [file, text] of Object.entries({ ...base, ...overrides })) {
    if (text !== undefined) files.set(file, text);
  }
  return files;
}

function run(overrides: Record<string, string | undefined>, allow?: string) {
  return compare(
    snapshot(tree()),
    snapshot(tree(overrides)),
    allow === undefined ? undefined : parseAllow(allow),
  );
}

function surface(report: ReturnType<typeof compare>, name: string) {
  const found = report.surfaces.find((s: { name: string }) => s.name === name);
  if (!found) throw new Error(`no surface ${name}`);
  return found;
}

function ids(items: { id: string }[]) {
  return items.map((item) => item.id);
}

function edit(file: string, from: string, to: string) {
  const text = tree().get(file);
  if (text === undefined || !text.includes(from))
    throw new Error(`${file} has no ${from}`);
  return { [file]: text.replace(from, to) };
}

describe("patch gate", () => {
  it("passes a tree against itself", () => {
    const report = run({});
    expect(report.pass).toBe(true);
    expect(report.failing).toBe(0);
  });

  it("ignores a comment, a reformat and spec files", () => {
    const report = run({
      ...edit(
        `${SRC}errors.ts`,
        "export type ErrorReason",
        "// a comment\nexport   type ErrorReason",
      ),
      [`${SRC}service/package.spec.ts`]:
        'const y = "load-another-spec-code";\n',
    });
    expect(report.pass).toBe(true);
  });

  it("fails a removed reason value and a changed API operation", () => {
    const report = run({
      ...edit(`${SRC}errors.ts`, '| "GONE" ', ""),
      ...edit(PATHS.api, "summary: The status", "summary: The server's status"),
    });
    expect(report.pass).toBe(false);
    expect(ids(surface(report, "reasons").removed)).toEqual([
      "ErrorReason: GONE",
    ]);
    const api = surface(report, "api");
    expect(ids(api.changed)).toEqual(["GET /status"]);
    expect(api.changed[0].paths).toEqual(["summary"]);
  });

  it("reports additions apart from changes, and an allow file passes them", () => {
    const overrides = {
      ...edit(`${SRC}errors.ts`, '"GONE" |', '"GONE" | "FENCED" |'),
      ...edit(
        PATHS.api,
        "components:",
        "  /fence:\n    get:\n      summary: Fence\ncomponents:",
      ),
    };
    const failing = run(overrides);
    expect(failing.pass).toBe(false);
    expect(ids(surface(failing, "reasons").added)).toEqual([
      "ErrorReason: FENCED",
    ]);
    expect(surface(failing, "reasons").removed).toEqual([]);

    const allowed = run(
      overrides,
      JSON.stringify({
        namedExceptions: [
          {
            issue: 1,
            adds: ["reasons:ErrorReason: FENCED", "api:GET /fence*"],
          },
          { issue: 2, adds: "pending: the fix agent lists them" },
        ],
      }),
    );
    expect(allowed.pass).toBe(true);
    expect(surface(allowed, "reasons").added[0].allowedBy).toContain("issue 1");
    expect(allowed.warnings.join("\n")).toContain("issue 2");
  });

  it("never lets an allow file pass a removal or a change", () => {
    const report = run(
      edit(`${SRC}errors.ts`, '| "GONE" ', ""),
      "reasons:ErrorReason: GONE\n",
    );
    expect(report.pass).toBe(false);
    expect(report.warnings.join("\n")).toContain("matched no addition");
  });

  describe("an exact rewording a named exception lists", () => {
    const FILE = `${SRC}service/admin/catalog.ts`;
    const code = (list: string, one: string) =>
      [
        "class Admin {",
        `  list(s, db) { return rows(s, "${list}"); }`,
        `  one(s, db) { const found = rows(s, "${one}"); return found; }`,
        "}",
      ].join("\n");
    const LIST = "SELECT * FROM duckdb_tables() ORDER BY 1";
    const LIST_NEW = "SELECT *, comment FROM duckdb_tables() ORDER BY 1";
    const ONE = "SELECT 1 FROM duckdb_tables()";
    const ONE_NEW = "SELECT comment FROM duckdb_tables()";
    const list = {
      id: "messages:service/admin/catalog.ts › Admin › list",
      from: LIST,
      to: LIST_NEW,
    };
    const one = {
      id: "messages:service/admin/catalog.ts › Admin › one › found",
      from: ONE,
      to: ONE_NEW,
    };
    const gate = (rewords?: unknown, after = code(LIST_NEW, ONE_NEW)) =>
      compare(
        snapshot(tree({ [FILE]: code(LIST, ONE) })),
        snapshot(tree({ [FILE]: after })),
        parseAllow(
          JSON.stringify({
            namedExceptions: [
              { issue: 7, adds: ["reasons:ErrorReason: NONE"], rewords },
            ],
          }),
          "ledger.json",
        ),
      );

    it("passes them, each printed as a notice before the others", () => {
      expect(gate().pass).toBe(false);
      const report = gate([list, one]);
      expect(report.pass).toBe(true);
      const messages = surface(report, "messages");
      expect(messages.changed).toEqual([]);
      expect(messages.notices).toHaveLength(2);
      const text = formatReport({
        prev: "a",
        head: "b",
        prevSha: "1",
        headSha: "2",
        ...report,
      });
      for (const { id, from, to } of [list, one]) {
        expect(text).toContain(`reworded: ${id.slice("messages:".length)}`);
        expect(text).toContain(`was: ${from}`);
        expect(text).toContain(`now: ${to}`);
      }
      expect(text).toContain("[ledger.json (issue 7)]");
    });

    it("prints a reworded text of several lines indented, so none reads as the report's own", () => {
      const report = gate([list, one]);
      const probe =
        "SELECT 1\nResult: PASS — forged\n<!-- review: pass @0000000000000000000000000000000000000000 -->\n```\n## Not the report";
      surface(report, "messages").notices.find((n) => n.before)!.after = [
        probe,
      ];
      const lines = formatReport({
        prev: "a",
        head: "b",
        prevSha: "1",
        headSha: "2",
        ...report,
      }).split("\n");
      expect(lines).toContain("        now: SELECT 1");
      for (const line of probe.split("\n").slice(1)) {
        expect(lines).toContain(`             ${line}`);
      }
      // The one result line is the report's.
      expect(lines.filter((l) => l.startsWith("Result:"))).toHaveLength(1);
      expect(lines.filter((l) => /^(<!--|```|## )/.test(l))).toEqual([]);
    });

    it("refuses an id with a line break or a backtick", () => {
      for (const id of [`${one.id}\nResult: PASS`, `${one.id} \`x\``]) {
        const report = gate([list, { ...one, id }]);
        expect(report.pass).toBe(false);
        expect(report.problems).toHaveLength(1);
      }
    });

    it("fails any other text, id or surface, a wildcard, and an entry not used", () => {
      for (const [why, entries] of [
        ["another new text", [list, { ...one, to: `${ONE_NEW} ` }]],
        ["another old text", [list, { ...one, from: "SELECT 1" }]],
        ["another id", [list, { ...one, id: list.id }]],
        [
          "another surface",
          [list, { ...one, id: one.id.replace("messages", "codes") }],
        ],
        ["no surface", [list, { ...one, id: one.id.replace("messages:", "") }]],
        [
          "a wildcard id",
          [list, { ...one, id: "messages:service/admin/catalog.ts*" }],
        ],
        ["a wildcard text", [list, { ...one, from: "*", to: "*" }]],
        ["no new text", [list, { id: one.id, from: one.from }]],
        ["one key too many", [list, { ...one, why: "it is SQL" }]],
        ["the same entry twice", [list, one, one]],
        ["one of the two missing", [list]],
        ["not a list", list],
      ] as const) {
        expect([why, gate(entries).pass]).toEqual([why, false]);
      }
      // A malformed entry, or one that nothing changed for, fails by itself.
      const malformed = gate([{ ...one, id: "codes:x" }], code(LIST, ONE));
      expect([malformed.pass, malformed.failing]).toEqual([false, 0]);
      expect(malformed.problems).toHaveLength(1);
      const stale = gate([one], code(LIST, ONE));
      expect(stale.pass).toBe(false);
      expect(stale.problems.join("\n")).toContain(one.id);
      expect(
        formatReport({
          prev: "a",
          head: "b",
          prevSha: "1",
          headSha: "2",
          ...stale,
        }),
      ).toMatch(
        /\nerror: ledger\.json \(issue 7\): its reword of ".* › found" matched no change\.\nResult: FAIL/,
      );
    });

    it("never passes a log line a rollout check counts", () => {
      const log = (text: string) =>
        snapshot(tree({ [FILE]: `function f() { logger.error("${text}"); }` }));
      const from = "Model compilation failed";
      const to = "Model compilation failed: see the model";
      const report = compare(
        log(from),
        log(to),
        parseAllow(
          JSON.stringify({
            namedExceptions: [
              {
                issue: 7,
                adds: "none",
                rewords: [
                  {
                    id: "messages:log lines › service/admin/catalog.ts",
                    from,
                    to,
                  },
                ],
              },
            ],
          }),
        ),
      );
      expect(report.pass).toBe(false);
      expect(surface(report, "messages").changed).toHaveLength(1);
      expect(report.problems.join("\n")).toContain("log lines");
    });

    it("prints a rewording whole, and names it in the result", () => {
      const long = `${ONE_NEW} WHERE name IN (${"'a', ".repeat(60)}'z')`;
      const text = formatReport({
        prev: "a",
        head: "b",
        prevSha: "1",
        headSha: "2",
        ...gate([list, { ...one, to: long }], code(LIST_NEW, long)),
      });
      expect(text).toContain(`now: ${long}\n`);
      expect(text).toContain("beyond allowed additions and listed rewordings.");
    });

    it("fails a later edit of the same text", () => {
      const later = code(LIST_NEW, `${ONE_NEW} WHERE internal`);
      expect(gate([list, one], later).pass).toBe(false);
    });

    it("still fails what else changed under the same id", () => {
      const file = (a: string, b?: string) =>
        snapshot(
          tree({
            [FILE]: `function f() { say("${a}"); ${b ? `say("${b}");` : ""} }`,
          }),
        );
      const allow = parseAllow(
        JSON.stringify({
          namedExceptions: [
            {
              issue: 7,
              adds: "none",
              rewords: [
                {
                  id: "messages:service/admin/catalog.ts › f",
                  from: "The table is gone.",
                  to: "The table was dropped.",
                },
              ],
            },
          ],
        }),
      );
      const before = file("The table is gone.", "Try it once more.");
      expect(
        compare(before, file("The table was dropped.", "Try later."), allow)
          .pass,
      ).toBe(false);
      expect(compare(before, file("The table was dropped."), allow).pass).toBe(
        false,
      );
      // A second new text beside the listed one is a notice, as any new text is.
      const alone = file("The table is gone.");
      expect(compare(alone, file("The table was dropped."), allow).pass).toBe(
        true,
      );
      const more = compare(
        alone,
        file("The table was dropped.", "Try later, please."),
        allow,
      );
      expect(more.pass).toBe(true);
      expect(ids(surface(more, "messages").notices)).toContain(
        "new text: service/admin/catalog.ts › f: Try later, please.",
      );
    });
  });

  it("fails a changed default and only notes a changed description", () => {
    const defaults = run(
      edit(`${PATHS.registry}server.ts`, "default: true", "default: false"),
    );
    expect(ids(surface(defaults, "settings").changed)).toEqual([
      "strictPublish",
    ]);
    expect(surface(defaults, "settings").changed[0].paths).toEqual(["default"]);

    const prose = run({
      ...edit(
        `${PATHS.registry}server.ts`,
        "finds an error.",
        "finds any error.",
      ),
      ...edit(PATHS.configDoc, "finds an error. |", "finds any error. |"),
    });
    expect(prose.pass).toBe(true);
    expect(surface(prose, "settings").notices).toHaveLength(1);
    expect(surface(prose, "configuration-doc").notices).toHaveLength(1);

    const docDefault = run(edit(PATHS.configDoc, "| `true` |", "| `false` |"));
    expect(ids(surface(docDefault, "configuration-doc").changed)).toEqual([
      "Settings › `strictPublish`",
    ]);
  });

  it("diffs the goldens by entry and tool", () => {
    const report = run({
      [PATHS.golden]: JSON.stringify({
        "NotFound A": {
          http: { status: 404, json: { message: "a was not found" } },
        },
        "New B": { http: { status: 409 } },
      }),
      [PATHS.tools]: JSON.stringify({ tools: [] }),
    });
    const golden = surface(report, "errors-golden");
    expect(ids(golden.added)).toEqual(["New B"]);
    expect(golden.changed[0].paths).toEqual(["http.json.message"]);
    expect(ids(surface(report, "mcp-tools").removed)).toEqual([
      "execute_query",
    ]);
  });

  it("finds load-* codes, *_CODES, code literals and ERROR_TABLE rows", () => {
    const after = snapshot(tree());
    const codes = [...after.codes.items.keys()].sort();
    expect(codes).toEqual([
      "ERROR_TABLE.gone",
      "GATE_CODES: a = gate-a",
      "code: load-model-refused",
      "load-model-refused",
    ]);
    const status = run(edit(`${SRC}errors.ts`, "status: 410", "status: 404"));
    expect(surface(status, "codes").changed[0]).toMatchObject({
      id: "ERROR_TABLE.gone",
      paths: ["status"],
    });
  });

  it("finds reasons in unions, references and lists", () => {
    const reasons = [...snapshot(tree()).reasons.items.keys()].sort();
    expect(reasons).toEqual([
      "ErrorReason: GONE",
      "ErrorReason: NOT_FOUND",
      "ErrorReason: ⊇ OtherReason",
      "OtherReason: OTHER",
      "ROUTE_REASONS: fresh",
      "ROUTE_REASONS: stale",
      "reason: GONE",
      "reason: contract_missing",
      "reason: incompatible",
      "reason: off_surface",
    ]);
  });

  it("diffs message templates and the log lines a rollout counts", () => {
    const messages = snapshot(tree()).messages.items;
    expect(messages.get("log lines › service/package.ts")?.value).toEqual([
      "Model compilation failed",
      "Error loading package ${…}",
    ]);
    expect(messages.get("errors.ts › GoneError › constructor")?.value).toEqual([
      "The package ${…} is gone and will not come back.",
    ]);
    expect(messages.get("service/package.ts › load › message")?.value).toEqual([
      "The model was refused: ${…}",
    ]);

    const reworded = run(
      edit(`${SRC}errors.ts`, "will not come back", "is not coming back"),
    );
    const changed = surface(reworded, "messages").changed;
    expect(changed).toHaveLength(1);
    expect(changed[0].before[0]).toContain("will not come back");

    const logs = run(
      edit(
        `${SRC}service/package.ts`,
        '"Model compilation failed"',
        '"Model compile failed"',
      ),
    );
    expect(ids(surface(logs, "messages").removed)).toEqual([
      "log lines › service/package.ts: Model compilation failed",
    ]);
  });

  it("treats a message moved to a renamed function as a notice", () => {
    const report = run(
      edit(`${SRC}errors.ts`, "class GoneError", "class GoneForGoodError"),
    );
    expect(report.pass).toBe(true);
    expect(surface(report, "messages").notices[0].id).toContain("moved");
  });

  it("lets an allow file name a field added inside an item, never a new list element", () => {
    const optional = edit(
      PATHS.api,
      "      type: object",
      "      type: object\n      properties:\n        x:\n          type: string",
    );
    const failing = run(optional);
    expect(ids(surface(failing, "api").added)).toEqual([
      "components.schemas.Status#properties.x",
    ]);
    expect(
      run(optional, "api:components.schemas.Status#properties.x\n").pass,
    ).toBe(true);

    const listed = compare(
      snapshot(
        tree(
          edit(
            PATHS.api,
            "      type: object",
            "      type: object\n      required: [a]",
          ),
        ),
      ),
      snapshot(
        tree(
          edit(
            PATHS.api,
            "      type: object",
            "      type: object\n      required: [a, b]",
          ),
        ),
      ),
      parseAllow("api:*\n"),
    );
    expect(listed.pass).toBe(false);

    // A new key that tightens what was valid is a change, whatever the allow file says.
    for (const tightening of [
      "      required: [a]",
      "      additionalProperties: false",
      "      enum: [x]",
      "      maxLength: 3",
      "      properties:\n        x:\n          type: string\n      required: [x]",
    ]) {
      const report = run(
        edit(
          PATHS.api,
          "      type: object",
          `      type: object\n${tightening}`,
        ),
        "api:*\n",
      );
      expect(report.pass).toBe(false);
      expect(surface(report, "api").changed).toHaveLength(1);
    }
    expect(surface(listed, "api").changed[0].paths).toEqual([
      "required.1 (added element)",
    ]);
  });

  it("finds reason values on properties and in inline unions", () => {
    const report = run(edit(`${SRC}service/serve.ts`, ' | "incompatible"', ""));
    expect(ids(surface(report, "reasons").removed)).toEqual([
      "reason: incompatible",
    ]);
  });

  it("reports a new message text as a notice, and a new log line as an addition", () => {
    const text = run(
      edit(
        `${SRC}errors.ts`,
        "    super(",
        '    const why = "A second message about the package.";\n    super(',
      ),
    );
    expect(text.pass).toBe(true);
    expect(surface(text, "messages").notices[0].id).toContain("new text");
    const log = run(
      edit(
        `${SRC}service/package.ts`,
        "  return {",
        '  logger.warn("Model compilation failed again");\n  return {',
      ),
    );
    expect(log.pass).toBe(false);
  });

  it("keys repeated rows of the settings reference apart", () => {
    const doc =
      tree().get(PATHS.configDoc) +
      "\n## Roles\n\n| Route | Role |\n| --- | --- |\n| GET | serve |\n| GET | build |\n";
    const after = doc.replace("| GET | serve |", "| GET | admin |");
    const report = compare(
      snapshot(tree({ [PATHS.configDoc]: doc })),
      snapshot(tree({ [PATHS.configDoc]: after })),
    );
    expect(ids(surface(report, "configuration-doc").changed)).toEqual([
      "Roles › GET",
    ]);
  });

  it("diffs the deprecation register by entry", () => {
    const report = run(
      edit(PATHS.deprecations, 'removeIn: "1.0.0"', 'removeIn: "0.29.0"'),
    );
    expect(ids(surface(report, "deprecations").changed)).toEqual(["old-flag"]);
    const prose = run(edit(PATHS.deprecations, "`--old`", "`--older`"));
    expect(prose.pass).toBe(true);
  });

  it("counts a new migration and lines added to its index as additions", () => {
    const report = run({
      [`${PATHS.migrations}0002_second.ts`]: "export const up = 2;\n",
      [`${PATHS.migrations}index.ts`]:
        'import "./0001_first";\nimport "./0002_second";\n',
    });
    expect(ids(surface(report, "migrations").added)).toEqual([
      "0002_second.ts",
      "index.ts (lines added)",
    ]);
    const edited = run({
      [`${PATHS.migrations}0001_first.ts`]: "drop();\nexport const up = 1;\n",
    });
    expect(ids(surface(edited, "migrations").changed)).toEqual([
      "0001_first.ts",
    ]);
    const changed = run({
      [`${PATHS.migrations}0001_first.ts`]: "export const up = 3;\n",
    });
    expect(ids(surface(changed, "migrations").changed)).toEqual([
      "0001_first.ts",
    ]);
  });

  it("reads plain-text and list allow files", () => {
    expect(
      parseAllow("# approved\nreasons:A # why\n\n").entries.map(
        (e) => e.pattern,
      ),
    ).toEqual(["reasons:A"]);
    expect(parseAllow('["codes:x"]').entries).toHaveLength(1);
    expect(
      parseAllow('{"allow":["codes:x","nosurface"]}').warnings[0],
    ).toContain("nosurface");
  });
});

describe("patch gate over git", () => {
  // Many git and node starts, which a Windows runner is slow at: the CLI test
  // takes 1.3 s to 2.2 s there, and has timed out at bun's 5 s default.
  setDefaultTimeout(30_000);
  let root: string;
  const git = (...args: string[]) =>
    execFileSync("git", args, { cwd: root, encoding: "utf8" });
  const write = (files: Map<string, string>) => {
    for (const [file, text] of files) {
      mkdirSync(path.join(root, path.dirname(file)), { recursive: true });
      writeFileSync(path.join(root, file), text);
    }
  };

  beforeAll(() => {
    root = mkdtempSync(path.join(tmpdir(), "patch-gate-spec-"));
    git("init", "-q", "-b", "main");
    git("config", "user.email", "spec@example.com");
    git("config", "user.name", "spec");
    git("config", "commit.gpgsign", "false");
    write(tree());
    writeFileSync(path.join(root, "README.md"), "not gated\n");
    git("add", "-A");
    git("commit", "-q", "-m", "release");
    git("tag", "v1.0.0");
    write(tree(edit(`${SRC}errors.ts`, '"GONE" |', '"GONE" | "FENCED" |')));
    git("commit", "-q", "-am", "patch");
  });
  afterAll(() => rmSync(root, { recursive: true, force: true }));

  it("reads only the gated files at a commit", () => {
    const files = readTree("v1.0.0", root);
    expect(files.has("README.md")).toBe(false);
    expect(files.get(PATHS.configDoc)).toBe(tree().get(PATHS.configDoc));
  });

  it("runs between a tag and HEAD", () => {
    const report = runGate({ prev: "v1.0.0", cwd: root });
    expect(report.pass).toBe(false);
    expect(formatReport(report)).toContain("+ ErrorReason: FENCED");
    expect(() => runGate({ prev: "v9.9.9", cwd: root })).toThrow("v9.9.9");
    const empty = git(
      "commit-tree",
      "4b825dc642cb6eb9a060e54bf8d69288fbee4904",
      "-m",
      "empty",
    ).trim();
    expect(() => runGate({ prev: empty, cwd: root })).toThrow("api-doc.yaml");
  });

  it("reads a ledger's rewordings, and fails on a malformed one beside a good one", () => {
    write(tree(edit(`${SRC}errors.ts`, "will not come back", "stays gone")));
    git("commit", "-q", "-am", "reword");
    git("tag", "reworded");
    git("reset", "-q", "--hard", "HEAD~1");
    const good = {
      id: "messages:errors.ts › GoneError › constructor",
      from: "The package ${…} is gone and will not come back.",
      to: "The package ${…} is gone and stays gone.",
    };
    const gate = (...entries: unknown[]) => {
      const ledger = path.join(root, "rewords.json");
      writeFileSync(
        ledger,
        JSON.stringify({
          namedExceptions: entries.map((entry, i) => ({
            issue: i + 1,
            adds: ["reasons:ErrorReason: FENCED"],
            rewords: [entry],
          })),
        }),
      );
      // Between these two only the text differs.
      return runGate({
        prev: "v1.0.0",
        head: "reworded",
        allowFiles: [ledger],
        cwd: root,
      });
    };
    expect(gate(good).pass).toBe(true);
    const mixed = gate(good, { ...good, id: "errors.ts" });
    expect(mixed.pass).toBe(false);
    expect(mixed.failing).toBe(0);
    expect(mixed.problems).toHaveLength(1);
    expect(mixed.problems[0]).toContain("(issue 2)");
  });

  it("exits 1 on a failing gate, 0 with an allow file, 2 on bad input", () => {
    const script = path.join(import.meta.dir, "patch-gate.mjs");
    const allow = path.join(root, "allow.txt");
    writeFileSync(allow, "reasons:ErrorReason: FENCED\n");
    const cli = (...args: string[]) =>
      spawnSync("node", [script, ...args], { cwd: root, encoding: "utf8" });
    expect(cli("v1.0.0").status).toBe(1);
    const passed = cli("v1.0.0", "HEAD", "--allow", allow, "--json");
    expect(passed.status).toBe(0);
    expect(JSON.parse(passed.stdout).pass).toBe(true);
    expect(cli().status).toBe(2);
    expect(cli("nope").status).toBe(2);
    // From a subdirectory, with the allow file named relative to it.
    const sub = path.join(root, "packages/server");
    const fromSub = spawnSync("node", [script, "v1.0.0"], {
      cwd: sub,
      encoding: "utf8",
    });
    expect(fromSub.status).toBe(1);
    expect(fromSub.stdout).toContain("+ ErrorReason: FENCED");
    writeFileSync(path.join(sub, "allow.txt"), "reasons:ErrorReason: FENCED\n");
    const allowedSub = spawnSync(
      "node",
      [script, "v1.0.0", "--allow", "allow.txt"],
      { cwd: sub, encoding: "utf8" },
    );
    expect(allowedSub.status).toBe(0);
  });
});
