// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The nightly workflows tell an unattended agent what to do, and the skill sets
// they load tell it the rules. When the two disagree the agent picks one, so
// these checks hold the workflows to the skills: the annotations the
// malloy-materialization skill writes, an improve run that ends in one pull
// request it never merges, and production questions that
// reach a commit only through sample-logs with personal data dropped
// (eval-loop's reference/log-scrape.md, "Handling what logs contain").
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFile, readdir } from "node:fs/promises";

const root = new URL("../", import.meta.url);
const read = async (path) => (await readFile(new URL(path, root), "utf8")).replace(/\s+/g, " ");
const workflows = (await readdir(new URL("workflows/", root))).map((w) => `workflows/${w}/instructions.md`);
const optimizers = [
  "skill_sets/quality-optimizer/quality-optimizer/SKILL.md",
  "skill_sets/latency-cost-optimizer/latency-cost-optimizer/SKILL.md",
];

test("no workflow or optimizer writes a retired annotation", async () => {
  for (const f of [...workflows, ...optimizers]) {
    const text = await read(f);
    assert.doesNotMatch(text, /#@ ?(persist|preaggregate)/, f);
  }
});

test("an improve run opens one pull request and never merges or publishes", async () => {
  const improve = workflows.filter((w) => w.includes("-improve/"));
  assert.equal(improve.length, 2);
  for (const f of [...improve, ...optimizers]) {
    const text = await read(f);
    assert.match(text, /one pull request/, f);
    assert.match(text, /push that branch/, f);
    assert.match(text, /[Nn]ever merge/, f);
    assert.match(text, /never publish/, f);
    assert.doesNotMatch(text, /Do not push|Never publish, push or merge|a person pushes it/, f);
  }
  // The run measures; it never changes the package in a run-only workflow.
  for (const f of workflows.filter((w) => w.includes("-run/"))) assert.doesNotMatch(await read(f), /pull request/, f);
});

test("the quality pull request's body is the run's own, which keeps production questions out", async () => {
  for (const f of ["workflows/quality-nightly-improve/instructions.md",
                   "skill_sets/quality-optimizer/quality-optimizer/SKILL.md"]) {
    assert.match(await read(f), /<out>\/pull-request\.md/, f);
  }
});

test("each improve workflow follows the eval-loop workflow of its kind", async () => {
  assert.match(await read("workflows/quality-nightly-improve/instructions.md"), /workflows\/improve-quality\.md/);
  assert.match(await read("workflows/latency-cost-nightly-improve/instructions.md"), /workflows\/improve-latency\.md/);
});

test("questions from the logs come in through sample-logs, with personal data dropped", async () => {
  const text = await read("workflows/quality-nightly-improve/instructions.md");
  assert.match(text, /workflows\/sample-logs\.md/);
  assert.match(text, /reference\/log-scrape\.md/);
  assert.match(text, /Do not open or edit `cases\.jsonl` yourself/);
  assert.match(text, /outside the model's repository/);
  assert.match(text, /drop any question that names a person/);
  assert.doesNotMatch(text, /eval-import/);
});
