// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { execFileSync } from "node:child_process";
import path from "node:path";
import { goldenSpecs, RULES_FILE } from "./golden-specs.mjs";
import { ALWAYS, deriveChecks, gitRepo } from "./review-tier.mjs";

const S = "packages/server/src/";
const T = "packages/server/tests/";
const G = `${T}component/materialization_goldens/`;
const GOLDENS = `${T}goldens/materialization/`;
const EXTRACT = `${T}component/r4/extract_conformance.component.spec.ts`;

const TREE: Record<string, string> = {
  [RULES_FILE]: "",
  [`${S}service/plan.ts`]: 'import { deep } from "./deep";',
  [`${S}service/deep.ts`]: "",
  [`${S}service/index.ts`]: "",
  // golden spec -> package_case -> runner -> plan; the helpers import each other.
  [`${G}packages.goldens.component.spec.ts`]:
    'import { runCase } from "./package_case";',
  [`${G}storage_placement.component.spec.ts`]: "",
  [`${G}package_case.ts`]:
    'import { run } from "../../../src/test_helpers/runner.js";',
  [`${S}test_helpers/runner.ts`]:
    'import { plan } from "../service/plan";\nimport "../../tests/component/materialization_goldens/package_case";\nimport x from "../service";',
  // Not a golden spec, over the same helper.
  [`${T}component/other.component.spec.ts`]:
    'import { runCase } from "./materialization_goldens/package_case";',
  [EXTRACT]: "",
};
const repo = (files = TREE) => ({
  exists: (f: string) => f in files,
  read: (f: string) => files[f],
  grep: (w: string) => Object.keys(files).filter((f) => files[f].includes(w)),
  files: () => Object.keys(files),
});
const mod = (file: string, status = "modified", previous?: string) => ({
  file,
  status,
  previous,
});
const PACKAGES = `${G}packages.goldens.component.spec.ts`;
const FOLDER = [PACKAGES, `${G}storage_placement.component.spec.ts`];

describe("a golden spec that reaches a changed module through test helpers", () => {
  it("is picked at any depth, and other specs are not", () => {
    for (const f of [
      `${S}service/plan.ts`, // two helpers down
      `${S}service/index.ts`, // imported as its directory
      `${S}test_helpers/runner.ts`, // a helper itself, two hops out
    ])
      expect([f, deriveChecks([mod(f)], repo())]).toEqual([
        f,
        [...ALWAYS, `spec:${PACKAGES}`],
      ]);
  });
  it("is not followed through the server's own modules", () => {
    expect(deriveChecks([mod(`${S}service/deep.ts`)], repo())).toEqual(ALWAYS);
  });
});

describe("a changed materialization golden", () => {
  it("picks the materialization_goldens folder's specs", () => {
    for (const f of [
      mod(`${GOLDENS}corpus/a.plan.json`),
      mod(`${GOLDENS}served_copy/a.served.txt`),
      mod(`${GOLDENS}features/a.build.sql`, "removed"),
      mod("elsewhere/a.json", "renamed", `${GOLDENS}corpus/a.json`),
    ])
      expect(goldenSpecs([f], repo()).sort()).toEqual(FOLDER);
  });
  it("picks the extract spec alone for an extract golden", () => {
    const extract = mod(`${GOLDENS}extract_conformance/a.duckdb.json`);
    expect(goldenSpecs([extract], repo())).toEqual([EXTRACT]);
    expect(
      goldenSpecs([extract, mod(`${GOLDENS}corpus/a.json`)], repo()).sort(),
    ).toEqual([...FOLDER, EXTRACT]);
  });
  it("leaves other goldens alone", () => {
    expect(
      goldenSpecs([mod(`${T}goldens/address/stored_identity.json`)], repo()),
    ).toEqual([]);
  });
});

it("changes nothing for a head without the rules, so its marker still matches", () => {
  const { [RULES_FILE]: _, ...older } = TREE;
  expect(
    deriveChecks(
      [mod(`${S}service/plan.ts`), mod(`${GOLDENS}corpus/a.json`)],
      repo(older),
    ),
  ).toEqual(ALWAYS);
});

it("names folders and helpers this tree has", () => {
  const root = path.resolve(import.meta.dir, "../..");
  const git = (args: string[]) =>
    execFileSync("git", args, {
      cwd: root,
      encoding: "utf8",
      maxBuffer: 1 << 28,
      stdio: ["ignore", "pipe", "ignore"],
    });
  // The working tree's rules over the committed tree.
  const tree = { ...gitRepo("HEAD", git), exists: () => true };
  expect(
    goldenSpecs([mod(`${GOLDENS}extract_conformance/x.json`)], tree),
  ).toEqual([EXTRACT]);
  expect(goldenSpecs([mod(`${GOLDENS}corpus/x.json`)], tree)).toContain(
    PACKAGES,
  );
  // packages.goldens -> package_case -> build_plan_compile.
  expect(
    goldenSpecs(
      [mod(`${S}service/materialization/plan/build_plan_compile.ts`)],
      tree,
    ),
  ).toContain(PACKAGES);
});
