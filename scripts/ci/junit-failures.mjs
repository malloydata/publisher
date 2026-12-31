#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Names the failed specs of a test job in a form that survives a truncated
// log: a markdown list for $GITHUB_STEP_SUMMARY, and one `::error` annotation
// per failure, which GitHub keeps on the check run (watch-ci.mjs prints them).
//
//   node scripts/ci/junit-failures.mjs <dir> [--expect a,b] [--summary <file>]
//
// <dir> holds the JUnit files `bun test --reporter=junit --reporter-outfile=…`
// wrote, one per bun-test process, named `<layer>.xml`. `--expect` names the
// layers the job was meant to run: a bun that dies before it finishes (a spec
// that fails to load, a crash, a hang past the job's timeout), or that has no
// test to run, writes no file, and that absence is reported rather than read as
// a pass. Its log, when the job
// kept one at `<dir>/../server-<layer>-tests.log`, says how far it came: bun
// prints how many files it runs and each file's name as it starts, but never
// the names of the files it has not reached. Always exits 0: it reports, the
// test step's own status decides the job.

import { appendFileSync, existsSync, readdirSync, readFileSync } from "node:fs";
import { basename, join } from "node:path";
import { fileURLToPath } from "node:url";

const MAX_LISTED = 50;
// GitHub shows at most 10 error annotations per step.
const MAX_ANNOTATED = 10;

const unescape = (s) =>
  s
    .replace(/&#(\d+);/g, (_, n) => String.fromCodePoint(Number(n)))
    .replace(/&#x([0-9a-f]+);/gi, (_, n) =>
      String.fromCodePoint(parseInt(n, 16)),
    )
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&quot;/g, '"')
    .replace(/&apos;/g, "'")
    .replace(/&amp;/g, "&");

const attrs = (tag) =>
  Object.fromEntries(
    [...tag.matchAll(/([\w:-]+)="([^"]*)"/g)].map((m) => [
      m[1],
      unescape(m[2]),
    ]),
  );

/** The failed test cases in one JUnit document, and its test count. */
export function parseJunit(xml) {
  const failures = [];
  let tests = 0;
  for (const m of xml.matchAll(
    /<testcase\b([^>]*?)(\/>|>([\s\S]*?)<\/testcase>)/g,
  )) {
    tests++;
    const failure = (m[3] ?? "").match(/<(failure|error)\b([^>]*?)(\/>|>)/);
    if (!failure) continue;
    const a = attrs(m[1]);
    const f = attrs(failure[2]);
    failures.push({
      file: a.file ?? "",
      line: a.line ?? "",
      name: a.name ?? "(unnamed)",
      type: f.type ?? failure[1],
      message: (f.message ?? "").split("\n")[0].trim(),
    });
  }
  return { tests, failures };
}

/** Reads every `*.xml` in `dir`; `expect` lists the layers that must have one. */
export function collect(dir, expect = []) {
  const files = existsSync(dir)
    ? readdirSync(dir)
        .filter((f) => f.endsWith(".xml"))
        .sort()
    : [];
  const layers = files.map((f) => ({
    layer: basename(f, ".xml"),
    ...parseJunit(readFileSync(join(dir, f), "utf8")),
  }));
  const have = new Set(layers.map((l) => l.layer));
  const missing = expect.filter((e) => !have.has(e));
  const reached = {};
  for (const layer of missing) {
    const log = join(dir, "..", `server-${layer}-tests.log`);
    const at = existsSync(log) && progress(readFileSync(log, "utf8"));
    if (at) reached[layer] = at;
  }
  return { layers, missing, reached };
}

/** How far a `bun test` came, from its log: undefined when the log does not say. No `last`: it started no file. */
export function progress(log) {
  // `::group::` in the file; GitHub shows it as `##[group]`.
  const started = [...log.matchAll(/^::group::(\S+\.spec\.tsx?):\r?$/gm)].map(
    (m) => m[1],
  );
  const files = /^--shard=\S+: running (\d+)\/\d+ test files?/m.exec(log)?.[1];
  if (!started.length && !files) return undefined;
  return {
    ...(started.length && { last: started.at(-1) }),
    ...(files && { neverRan: Number(files) - new Set(started).size }),
    failed: [
      ...new Set([...log.matchAll(/^\(fail\) (.+?)\r?$/gm)].map((m) => m[1])),
    ],
  };
}

/** What is known of a layer that wrote no report. */
const howFar = (at) => {
  if (!at) return "";
  if (!at.last) {
    return at.neverRan
      ? ` It started no file; ${at.neverRan} never ran.`
      : " It had no file to run.";
  }
  return ` The last file it started was ${at.last}${at.neverRan === undefined ? "" : `; ${at.neverRan} more never ran`}.${at.failed.length ? ` Failed before that: ${at.failed.slice(0, MAX_LISTED).join("; ")}.` : ""}`;
};

const flat = ({ layers }) =>
  layers.flatMap((l) => l.failures.map((f) => ({ ...f, layer: l.layer })));

/** The markdown for the job summary; empty when nothing failed and nothing is missing. */
export function summarize(found) {
  const failed = flat(found);
  if (!failed.length && !found.missing.length) return "";
  const out = ["### Failed specs", ""];
  for (const f of failed.slice(0, MAX_LISTED)) {
    const where = f.file ? `\`${f.file}${f.line ? `:${f.line}` : ""}\` ` : "";
    out.push(
      `- ${where}**${f.name}** (${f.layer}, ${f.type})${f.message ? `: ${f.message}` : ""}`,
    );
  }
  if (failed.length > MAX_LISTED) {
    out.push(
      `- … and ${failed.length - MAX_LISTED} more in the JUnit artifact`,
    );
  }
  if (found.missing.length) {
    out.push(
      "",
      `No JUnit report from: ${found.missing.join(", ")}. That bun-test process did not finish (a spec that failed to load, a crash, or a hang until the job timed out), ran no test, or its step did not run. Read that step's log.`,
      ...found.missing.flatMap((layer) =>
        found.reached?.[layer]
          ? [`- **${layer}**:${howFar(found.reached[layer])}`]
          : [],
      ),
    );
  }
  return `${out.join("\n")}\n`;
}

/** One `::error` workflow command per layer with no report, then per failure (GitHub keeps them on the check run). */
export function annotations(found) {
  const esc = (s) =>
    s.replace(/%/g, "%25").replace(/\r/g, "%0D").replace(/\n/g, "%0A");
  const prop = (s) => esc(s).replace(/:/g, "%3A").replace(/,/g, "%2C");
  const all = flat(found);
  const lines = found.missing.map(
    (layer) =>
      `::error title=${prop(`${layer}: no JUnit report`)}::${esc(`It did not finish, or ran no test.${howFar(found.reached?.[layer])}`)}`,
  );
  const room = Math.max(0, MAX_ANNOTATED - lines.length);
  lines.push(
    ...all
      .slice(0, room)
      .map(
        (f) =>
          `::error title=${prop(`${f.layer}: failed spec`)}${f.file ? `,file=${prop(f.file)}` : ""}${f.line ? `,line=${f.line}` : ""}::${esc(`${f.name}: ${f.type} ${f.message}`.trim())}`,
      ),
  );
  if (all.length > room) {
    lines.push(
      `::error title=more failed specs::and ${all.length - room} more; see the job summary and the JUnit artifact`,
    );
  }
  return lines;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const args = process.argv.slice(2);
  const opt = (name) => {
    const i = args.indexOf(name);
    return i < 0 ? undefined : args[i + 1];
  };
  const dir = args[0] && !args[0].startsWith("--") ? args[0] : undefined;
  if (!dir) {
    console.error(
      "usage: junit-failures.mjs <dir> [--expect a,b] [--summary <file>]",
    );
    process.exit(2);
  }
  const found = collect(
    dir,
    (opt("--expect") ?? "").split(",").filter(Boolean),
  );
  const md = summarize(found);
  if (md) {
    console.log(md);
    const target = opt("--summary") ?? process.env.GITHUB_STEP_SUMMARY;
    if (target) appendFileSync(target, `${md}\n`);
  }
  for (const line of annotations(found)) console.log(line);
}
