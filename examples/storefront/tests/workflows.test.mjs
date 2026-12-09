// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The nightly workflows tell an unattended agent what to do, and the skill sets
// they load tell it the rules. When the two disagree the agent picks one, so
// these checks hold the workflows to the skills: the annotations the
// malloy-materialization skill writes, no push, and production questions that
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

test("no workflow or optimizer tells the agent to push or open a pull request", async () => {
  for (const f of [...workflows, ...optimizers]) {
    for (const sentence of (await read(f)).split(/(?<=[.:])\s/)) {
      if (/pull request/i.test(sentence)) assert.match(sentence, /\bnot\b|a person/i, `${f}: ${sentence}`);
    }
  }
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
