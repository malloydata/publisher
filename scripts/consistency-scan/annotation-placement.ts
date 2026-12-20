// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Annotation notes: placement and parse (#2302), and every other check the load runs on one note.
//
// Each note is placed (model, source, query, given, dimension, measure, view, join, or a query's
// output) and handed to the server's own per-note scan (annotation_near_miss.ts
// `annotationNearMisses`), which fails the load on:
//   - <route>-misplaced          a note where its route does not attach
//   - <route>-multi-declaration  a route note before a statement that declares two or more fields
//   - <route>-bad-value          an #(index) or #(column) value it does not take
//   - <route>-unparseable        a note whose tag does not parse
//   - <route>-near-miss          a misspelled materialization route or directive (`#(materialise)`,
//                                `#@ persits`, `# persist`), or a bare `# doc` tag named for an
//                                owned route, under the route it meant
//   - annotation-old-key-form    an old key or value spelling
// Its warnings (another route's `-near-miss`, `annotation-unparseable`) leave the package loading
// and are left out. It also reports
//   - authorize-near-miss, access-filter-near-miss  a misspelled #(authorize) or #(access_filter),
//                                which fails the load
//   - extract-unparseable        an #(extract) whose tag does not parse
//   - reserved                   a note on a reserved route (#(test), #(pipeline),
//                                #(contract)): a warning; it loads and nothing reads it yet.
//                                #(dbt) and #(ingest) are retired: <route>-retired fails
//
// It reads text only: no connection, no schema, no compile. Placement comes from Malloy's own
// parser tokens, the rules from the Publisher checkout itself, so the scan and the server agree.
// A statement note's field count is not known here; statement-notes.ts checks that rule.
//
// Usage, from a Publisher checkout (0.19.1 or later) with `bun install` run:
//   bun <this file> <publisher-checkout> <packages-dir> [--json]
// Every .malloy file under <packages-dir> is read. A package is the directory holding the nearest
// publisher.json. A .malloynb notebook's code cells are read, each at its line in the file;
// its markdown cells are prose and never read.
// Exit code: 0 when nothing would fail, 1 when something would, 2 on a usage
// error or a crash.

import * as fs from "fs";
import * as path from "path";
import { failLoudly, malloyFiles, openCheckout } from "./notes";

failLoudly();

const [checkout, root, ...flags] = process.argv.slice(2);
if (!checkout || !root) {
  console.error(
    "usage: bun annotation-placement.ts <publisher-checkout> <packages-dir> [--json]",
  );
  process.exit(2);
}
const json = flags.includes("--json");
const { reader, nearMiss, authorize, motly, fileNotes } =
  await openCheckout(checkout);
const RESERVED = Object.entries(reader.PUBLISHER_ROUTES)
  .filter(([, spec]) => (spec as { reserved?: boolean }).reserved)
  .map(([route]) => route);

interface Row {
  package: string;
  file: string;
  line: number;
  kind: string;
  route: string;
  placement?: string;
  note: string;
  message: string;
  severity: "fail" | "warn";
}

function packageOf(file: string): string {
  for (
    let dir = path.dirname(file);
    dir.startsWith(path.resolve(root));
    dir = path.dirname(dir)
  ) {
    if (fs.existsSync(path.join(dir, "publisher.json")))
      return path.relative(root, dir) || ".";
    if (dir === path.dirname(dir)) break;
  }
  return path.relative(root, path.dirname(file)) || ".";
}

/** Why an `#(extract)` note's tag does not parse, or undefined. */
function extractUnparseable(text: string): string | undefined {
  if (motly.hasEnvReference(text)) return undefined;
  const [payload = ""] = reader.payloadsOnRoute([text.trimStart()], "extract");
  const { messages } = motly.parseBounded([`# ${payload}`]);
  return messages.length > 0
    ? `\`#(extract)\` does not parse (${messages[0]})`
    : undefined;
}

/** What this scan checks; any other check the load makes is not run here. */
const COVERED = [
  "the server's per-note scan (annotationNearMisses): placement, parse, near misses, bare route tags, #(index), #(column), old key forms, and a notebook's #(rollup) keys",
  "authorize-near-miss and access-filter-near-miss",
  "extract-unparseable",
];

const rows: Row[] = [];
let files = 0;
let notebooks = 0;
let unreadable = 0;

for (const file of malloyFiles(path.resolve(root))) {
  if (file.endsWith(".malloynb")) notebooks++;
  else files++;
  const text = fs.readFileSync(file, "utf8");
  const notes = fileNotes(file, text);
  if (!notes) {
    unreadable++;
    continue;
  }
  const pkg = packageOf(file);
  const rel = path.relative(root, file);
  for (const note of notes) {
    const shown = note.text.trim().split(/\r?\n/)[0].slice(0, 120);
    const route = reader.publisherRouteOf(note.text.trimStart());
    const add = (
      kind: string,
      findingRoute: string,
      message: string,
      severity: Row["severity"],
    ) =>
      rows.push({
        package: pkg,
        file: rel,
        line: note.line,
        kind,
        route: findingRoute,
        placement: note.placement,
        note: shown,
        message,
        severity,
      });
    // Every check the load runs on one authored note (annotation_near_miss.ts):
    // near misses, bare route tags, #(index) and #(column), placement, parse
    // and old key forms. Only a malformed finding fails the load. The others
    // are warnings that leave the package loading, so they are left out. A
    // notebook builds no table, so its `#(rollup)` keys are checked here, as
    // the load checks them (model_annotation_findings.ts).
    for (const f of nearMiss.annotationNearMisses([note], {
      rollupKeys: file.endsWith(".malloynb"),
    })) {
      if (f.outcome !== "malformed") continue;
      add(
        f.code,
        f.route,
        f.rewrite ? `${f.message}; ${f.rewrite}` : f.message,
        "fail",
      );
    }
    // A misspelled gate, which the load refuses (authorize.ts).
    const gate = authorize.gateNearMiss(note.text.trimStart());
    if (gate) {
      add(
        `${gate.route.replace(/_/g, "-")}-near-miss`,
        gate.route,
        gate.message,
        "fail",
      );
    }
    // An `#(extract)` whose tag does not parse.
    const extract =
      route === "extract" && !note.output
        ? extractUnparseable(note.text)
        : undefined;
    if (extract) add("extract-unparseable", "extract", extract, "fail");
    if (route !== undefined && RESERVED.includes(route)) {
      add(
        "reserved",
        route,
        "on a reserved route: still loads, read by nothing",
        "warn",
      );
    }
  }
}

const failing = rows.filter((r) => r.severity === "fail");
if (json) {
  console.log(
    JSON.stringify(
      {
        covers: COVERED,
        files,
        notebooks,
        unreadableFiles: unreadable,
        rows,
      },
      null,
      2,
    ),
  );
} else {
  console.log(`Covers: ${COVERED.join("; ")}.`);
  console.log(
    "Not covered (the server checks these too): other key and value errors on #@, #(materialize), #(rollup), #(extract) and the gates, and compile errors.\n",
  );
  for (const r of rows) {
    console.log(
      `${r.file}:${r.line}\t${r.kind}\t${r.placement ?? "-"}\t${r.note}`,
    );
  }
  const packages = new Set(failing.map((r) => r.package));
  console.log(
    `\n${files} .malloy files and ${notebooks} notebooks read (${unreadable} that do not parse skipped). ` +
      `${failing.length} notes in ${packages.size} packages would fail the load; ` +
      `${rows.length - failing.length} informational.`,
  );
}
process.exit(failing.length > 0 ? 1 : 0);
