// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { afterEach, describe, expect, it } from "bun:test";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import {
  coveringPath,
  SECURITY_PATHS,
  SECURITY_TEST_PATHS,
  backstopReason,
  HUB_MODULES,
  SECURITY_KEYWORDS,
  securityReason,
} from "./flake-security.mjs";
import { SECURITY_PATHS as CONFIRMED } from "../release/security-paths.mjs";
import { approves, needingReview } from "./quarantine-review.mjs";
import {
  ignoreArgs,
  inForce,
  isExpired,
  pathProblem,
  readQuarantine,
  suiteFiles,
} from "./quarantine.mjs";

const REPO_ROOT = join(import.meta.dir, "..", "..");

const made: string[] = [];
afterEach(() => {
  for (const dir of made.splice(0))
    rmSync(dir, { recursive: true, force: true });
});

const FILES: Record<string, string> = {
  "src/service/a.spec.ts": "",
  "tests/component/b.spec.ts": "",
  "tests/integration/c.spec.ts": "",
  "src/service/governance/g.spec.ts": "",
  "src/redaction.spec.ts": "",
  "src/redaction.ts": "",
  "src/logger_format.spec.ts": "",
  "src/logger.ts": "",
  "src/service/query/query_execution.ts": "",
  "tests/component/imports_query.spec.ts":
    'import { run } from "../../src/service/query/query_execution";\n',
  "tests/component/imports_dynamic.spec.ts":
    'const m = await import("../../src/redaction.ts");\n',
  "src/service/package/authorize_gate_walk.spec.ts": "",
  "src/service/query/plain_given_gate.spec.ts": "",
  "src/errors.ts": "",
  "tests/component/imports_logger.spec.ts":
    'import { logger } from "../../src/logger";\nimport { X } from "../../src/errors.js";\n',
  "tests/component/imports_plain.spec.ts":
    'import { x } from "../../src/service/a.spec";\nimport "bun:test";\n',
  "tests/integration/authorize/x.integration.spec.ts": "",
  "tests/integration/query_givens/query_givens_authorize.integration.spec.ts":
    "",
};

/** A repository root with packages/server holding FILES, and a list there. */
function fixture(files: unknown[]): { list: string; server: string } {
  const root = mkdtempSync(join(tmpdir(), "quarantine-"));
  made.push(root);
  const server = join(root, "packages", "server");
  for (const [path, text] of Object.entries(FILES)) {
    mkdirSync(dirname(join(server, path)), { recursive: true });
    writeFileSync(join(server, path), text);
  }
  const list = join(server, "quarantine.json");
  writeFileSync(list, JSON.stringify({ files }));
  return { list, server };
}

const held = {
  owner: "patch-agent",
  quarantinedAt: "2026-12-20",
  expiresAt: "2026-12-27",
};
const entry = (path: string, issue = 1) => ({
  path,
  issues: [{ issue, test: "a > b" }],
  ...held,
});

describe("the checked-in quarantine list", () => {
  it("is valid", () => {
    expect(() => readQuarantine()).not.toThrow();
  });
});

describe("quarantine.mjs", () => {
  const entries = [
    entry("src/service/a.spec.ts", 1),
    entry("tests/component/b.spec.ts", 2),
    entry("tests/integration/c.spec.ts", 3),
  ];

  it("skips every listed file in the required runs, and runs each in its own suite", () => {
    const { list, server } = fixture(entries);
    const files = readQuarantine(list, server);
    expect(ignoreArgs(files)).toBe(
      "--path-ignore-patterns=src/service/a.spec.ts --path-ignore-patterns=tests/component/b.spec.ts --path-ignore-patterns=tests/integration/c.spec.ts",
    );
    expect(suiteFiles(files, "unit")).toBe("./src/service/a.spec.ts");
    expect(suiteFiles(files, "component")).toBe("./tests/component/b.spec.ts");
    expect(suiteFiles(files, "integration")).toBe(
      "./tests/integration/c.spec.ts",
    );
  });

  it("holds one entry per file, carrying every issue on it", () => {
    const two = {
      ...entry("tests/component/b.spec.ts", 2),
      issues: [
        { issue: 2, test: "b > one" },
        { issue: 5, test: "b > two" },
      ],
    };
    const { list, server } = fixture([two]);
    expect(readQuarantine(list, server)[0].issues).toHaveLength(2);
  });

  it("prints nothing for an empty list", () => {
    const { list, server } = fixture([]);
    const files = readQuarantine(list, server);
    expect(ignoreArgs(files)).toBe("");
    expect(suiteFiles(files, "unit")).toBe("");
  });

  it("refuses a malformed list rather than skipping the wrong tests", () => {
    const e = entries[0];
    for (const bad of [
      [entry("src/service/missing.spec.ts")],
      [{ ...e, issues: undefined }],
      [{ ...e, issues: [] }],
      [{ ...e, issues: [{ issue: 1 }] }],
      [
        {
          ...e,
          issues: [
            { issue: 1, test: "t" },
            { issue: 1, test: "u" },
          ],
        },
      ],
      [entry("src/service/a.spec.ts; rm -rf /")],
      [entry("src/service/a.ts")],
      [entry("tests/harness/a.spec.ts")],
      [e, e],
      // No owner, no dates, a bad date, or an expiry outside 1 to 7 days.
      [{ ...e, owner: "" }],
      [{ ...e, quarantinedAt: undefined }],
      [{ ...e, expiresAt: "2026-13-40" }],
      [{ ...e, expiresAt: "2026-12-28" }],
      [{ ...e, expiresAt: "2026-12-20" }],
    ]) {
      const { list, server } = fixture(bad);
      expect(() => readQuarantine(list, server), JSON.stringify(bad)).toThrow();
    }
    expect(() => suiteFiles([], "nightly")).toThrow();
  });
});

describe("quarantine paths are normalised and match the tree exactly", () => {
  // The probes from the review of #2929: each names a real file some other way.
  const probes = [
    "./src/service/a.spec.ts",
    "src/./service/a.spec.ts",
    "src/service/../service/a.spec.ts",
    "src//service/a.spec.ts",
    "/src/service/a.spec.ts",
    "src/service/a.spec.ts/",
    "src/service/A.spec.ts",
    "SRC/service/a.spec.ts",
    "tests/integration/Authorize/x.integration.spec.ts",
    "tests/integration/authorize/../c.spec.ts",
    "src\\service\\a.spec.ts",
  ];

  it.each(probes)("refuses %s", (path) => {
    const { list, server } = fixture([entry(path)]);
    expect(() => readQuarantine(list, server)).toThrow();
  });

  it("names the problem", () => {
    expect(pathProblem("src/./service/a.spec.ts")).toMatch(/normalised/);
    expect(pathProblem("src/service/a.spec.ts")).toBeNull();
  });
});

describe("quarantine expiry", () => {
  const e = entry("tests/component/b.spec.ts", 2);

  it("holds an entry until its expiry date, then the required runs stop skipping it", () => {
    const before = new Date("2026-12-26T23:59:00Z");
    const on = new Date("2026-12-27T00:00:00Z");
    expect(isExpired(e, before)).toBe(false);
    expect(isExpired(e, on)).toBe(true);
    expect(ignoreArgs(inForce([e], before))).toBe(
      "--path-ignore-patterns=tests/component/b.spec.ts",
    );
    expect(ignoreArgs(inForce([e], on))).toBe("");
    expect(suiteFiles(inForce([e], on), "component")).toBe("");
  });
});

describe("security tests are never quarantined", () => {
  it.each([
    ["tests/integration/authorize/x.integration.spec.ts", /security test path/],
    [
      "tests/integration/query_givens/query_givens_authorize.integration.spec.ts",
      /security test path/,
    ],
    ["src/service/governance/g.spec.ts", /on the security path/],
    ["src/redaction.spec.ts", /spec for the security path/],
    ["src/logger_format.spec.ts", /spec for the security path/],
    ["src/service/package/authorize_gate_walk.spec.ts", /keyword "authoriz"/],
    ["src/service/query/plain_given_gate.spec.ts", /keyword "given"/],
  ])("refuses %s", (path, why) => {
    const { list, server } = fixture([entry(path)]);
    expect(() => readQuarantine(list, server)).toThrow(why);
  });

  it("lists a spec that only imports ordinary modules or hub modules, with no review", () => {
    for (const path of [
      "tests/component/imports_plain.spec.ts",
      "tests/component/imports_logger.spec.ts",
    ]) {
      const { list, server } = fixture([entry(path)]);
      expect(() => readQuarantine(list, server)).not.toThrow();
      expect(
        backstopReason(`packages/server/${path}`, join(server, "..", "..")),
      ).toBeNull();
    }
  });

  it("lists a spec that directly imports a security path only with a security review", () => {
    const { list, server } = fixture([
      entry("tests/component/imports_query.spec.ts"),
      entry("tests/component/imports_dynamic.spec.ts", 2),
      entry("tests/component/imports_logger.spec.ts", 3),
    ]);
    const root = join(server, "..", "..");
    const files = readQuarantine(list, server);
    const pending = needingReview(files, new Set<string>(), root);
    expect(pending.map((p) => p.path)).toEqual([
      "tests/component/imports_query.spec.ts",
      "tests/component/imports_dynamic.spec.ts",
    ]);
    expect(pending[0].reason).toMatch(/imports .*query_execution\.ts/);
    expect(pending[1].reason).toMatch(/imports .*redaction\.ts/);
    // An entry already on the base branch was reviewed when it was added.
    expect(
      needingReview(
        files,
        new Set([
          "tests/component/imports_query.spec.ts",
          "tests/component/imports_dynamic.spec.ts",
        ]),
        root,
      ),
    ).toEqual([]);

    const by = (login: string, body: string) => ({ user: { login }, body });
    expect(approves([])).toBe(false);
    expect(approves([by("kylenesbit", "Looks fine")])).toBe(false);
    expect(approves([by("mallory", "Security-review: approved")])).toBe(false);
    expect(
      approves([by("kylenesbit", "Read it.\nSecurity-review: approved-ish")]),
    ).toBe(false);
    expect(
      approves([by("kylenesbit", "Read it.\nSecurity-review: approved\n")]),
    ).toBe(true);
    // A bot author never approves its own PR.
    const bot = { login: "kylenesbit", type: "Bot" };
    expect(approves([by("kylenesbit", "Security-review: approved")], bot)).toBe(
      false,
    );
    expect(
      approves([by("kylenesbit", "Security-review: approved")], {
        login: "kylenesbit",
        type: "User",
      }),
    ).toBe(true);
  });

  it("keeps the keywords and hubs in one place", () => {
    expect(SECURITY_KEYWORDS).toContain("authoriz");
    expect(SECURITY_KEYWORDS).toContain("given");
    for (const hub of HUB_MODULES) {
      expect(
        existsSync(join(REPO_ROOT, hub)) ||
          existsSync(join(REPO_ROOT, `${hub}.ts`)),
        hub,
      ).toBe(true);
    }
  });

  it("reads the one security-path list, and every path names something in the tree", () => {
    expect(SECURITY_PATHS).toEqual(CONFIRMED.map((p) => p.replace(/^\//, "")));
    expect(SECURITY_PATHS).toContain("packages/server/src/config.ts");
    for (const p of [...SECURITY_PATHS, ...SECURITY_TEST_PATHS]) {
      expect(existsSync(join(REPO_ROOT, p)), p).toBe(true);
    }
  });

  it("matches a directory by prefix and a file exactly", () => {
    expect(
      coveringPath("packages/server/src/service/governance/x/y.spec.ts"),
    ).toBe("packages/server/src/service/governance/");
    expect(coveringPath("packages/server/src/redaction.ts")).toBe(
      "packages/server/src/redaction.ts",
    );
    expect(coveringPath("packages/server/src/redaction_x.ts")).toBeNull();
    expect(
      securityReason("packages/server/src/service/model/model.spec.ts"),
    ).toBeNull();
  });
});
