// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Freshness values (#2314). Finds every declaration of the retired `freshness.fallback="fail"`, and of
 * any other fallback outside `live` and `stale_ok`. A Publisher release that
 * retires `fail` fails to load the package, or refuses the manifest, at each
 * of these places, for `fail` and for every other invalid value alike. It
 * also reports a `freshness.window` that is not a positive duration (a whole
 * number and one of s, m, h, d, w), and a manifest entry's
 * `freshnessWindowSeconds` that is not a positive whole number, which fail
 * the same way. `--fail-only` reports `fallback` `fail` alone.
 *
 *   bun freshness.ts <publisher-checkout> <dir-or-file>... [--json] [--fail-only]
 *
 * It scans a package tree, a directory of packages, or single files:
 *
 *  - `.malloy` / `.malloynb`: the `freshness` group a declaration's notes
 *    set on `#@ persist`, `#@ preaggregate`, `#(materialize)`, `#(rollup)`,
 *    `#(preaggregate)` or `#(index)`, and the model file's
 *    `## freshness` and `## materialization.freshness`. Each route is read as
 *    the server reads it: Malloy routes the notes (block notes included, a
 *    `#(doc)` that mentions freshness never), merges a declaration's notes
 *    on the route, and the server's own `freshnessValueProblem` judges the
 *    values.
 *  - `publisher.json`: `materialization.freshness.fallback == "fail"`.
 *  - Any other `.json`, read as a build manifest:
 *    `entries.<id>.freshnessFallback == "fail"`, which a host's
 *    `manifestLocation` bind now refuses.
 *
 * Text only: nothing is compiled, and `node_modules`, `.git` and
 * `publisher_data` are skipped. It prints one line per finding
 * (`path:line: where: text`), or JSON with `--json`. It exits 1 when it finds
 * anything, 0 when it finds nothing, and 2 on a usage error or a crash.
 *
 * JSON is read as text, so recall comes before precision there.
 */

import { readdirSync, readFileSync, statSync } from "fs";
import { basename, extname, join } from "path";
import { byTarget, failLoudly, openCheckout, type Checkout } from "./notes";

failLoudly();

interface Finding {
  path: string;
  line: number;
  where: string;
  text: string;
}

const SKIP_DIRS = new Set(["node_modules", ".git", "publisher_data"]);

const ACCEPTED = new Set(["live", "stale_ok"]);

/** Whether a window is one the load reads: a whole number above zero and a unit. */
function validWindow(value: unknown): boolean {
  if (typeof value !== "string") return false;
  const m = /^\s*(\d+)\s*([smhdw])\s*$/.exec(value);
  return !!m && Number.isSafeInteger(Number(m[1])) && Number(m[1]) > 0;
}
let failOnly = false;

/** Whether a fallback value is one the scan reports. */
function reported(value: unknown): value is string {
  if (typeof value !== "string") return value !== undefined && value !== null;
  return failOnly ? value === "fail" : !ACCEPTED.has(value);
}
let checkout: Checkout;

/** The routes a `freshness` group is read on, and how a finding names each. */
const FRESHNESS_ROUTES: Record<string, string> = {
  "@": "#@ persist",
  materialize: "#(materialize)",
  rollup: "#(rollup)",
  preaggregate: "#(preaggregate)",
  index: "#(index)",
};

function scanMalloy(path: string, text: string, out: Finding[]): void {
  const { fileNotes, reader, routeTag, noteSetting, freshness } = checkout;
  const notes = fileNotes(path, text);
  if (!notes) return;
  const refused = (group: {
    has(...p: string[]): boolean;
    text(...p: string[]): string | undefined;
  }) =>
    failOnly
      ? group.text("fallback") === "fail"
      : freshness.freshnessValueProblem(group) !== undefined;
  // Publisher builds no table from a `.malloynb` notebook: of these, a load
  // reads only `#(index)` there.
  const notebook = path.endsWith(".malloynb");
  for (const declaration of byTarget(notes.filter((n) => !n.output))) {
    const model = declaration[0].placement === "model";
    const routes = model ? { "": "model file ##" } : FRESHNESS_ROUTES;
    for (const [route, label] of Object.entries(routes)) {
      if (notebook && route !== "index") continue;
      const notesOnRoute = declaration.filter(
        (n) => reader.routeOfNote(n.text) === route,
      );
      // Each `#(rollup)` note is its own rollup, read alone; a declaration's
      // other notes on a route merge.
      const readings =
        route === "rollup" ? notesOnRoute.map((n) => [n]) : [notesOnRoute];
      for (const onRoute of readings) {
        if (onRoute.length === 0) continue;
        const tag = routeTag(onRoute, route);
        const paths = model
          ? [["freshness"], ["materialization", "freshness"]]
          : [["freshness"]];
        for (const p of paths) {
          const group = tag?.tag(...p);
          if (!group || !refused(group)) continue;
          // The key the server refuses first, as freshnessValueProblem reads them.
          const key = (failOnly ? ["fallback"] : ["window", "fallback"]).find(
            (k) =>
              group.has(k) &&
              freshness.freshnessKeyProblem(k, group.text(k)) !== undefined,
          );
          const note = noteSetting(
            onRoute,
            route,
            key === undefined ? p : [...p, key],
          );
          out.push({
            path,
            line: note.line,
            where:
              route === "@" && tag?.has("preaggregate")
                ? "#@ preaggregate"
                : label,
            text: note.text.replace(/\s+/g, " ").trim().slice(0, 200),
          });
        }
      }
    }
  }
}

/** The 1-based line of the first match of `pattern` in `text`, or 1. */
function lineOf(text: string, pattern: RegExp): number {
  const at = text.search(pattern);
  return at < 0 ? 1 : text.slice(0, at).split("\n").length;
}

function scanJson(path: string, text: string, out: Finding[]): void {
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return;
  }
  if (!parsed || typeof parsed !== "object") return;
  const json = parsed as {
    materialization?: {
      freshness?: { fallback?: unknown; window?: unknown };
    };
    entries?: Record<
      string,
      {
        freshnessFallback?: unknown;
        freshnessWindowSeconds?: unknown;
      } | null
    >;
  };
  if (basename(path) === "publisher.json") {
    const fallback = json.materialization?.freshness?.fallback;
    if (fallback !== undefined && reported(fallback)) {
      out.push({
        path,
        line: lineOf(text, /"fallback"\s*:/),
        where: "publisher.json materialization.freshness.fallback",
        text: `"fallback": ${JSON.stringify(fallback)}`,
      });
    }
    const window = json.materialization?.freshness?.window;
    if (
      !failOnly &&
      window !== undefined &&
      window !== null &&
      !validWindow(window)
    ) {
      out.push({
        path,
        line: lineOf(text, /"window"\s*:/),
        where: "publisher.json materialization.freshness.window",
        text: `"window": ${JSON.stringify(window)}`,
      });
    }
    return;
  }
  if (!json.entries || typeof json.entries !== "object") return;
  for (const [id, entry] of Object.entries(json.entries)) {
    const seconds = entry?.freshnessWindowSeconds;
    if (
      !failOnly &&
      seconds !== undefined &&
      seconds !== null &&
      !(
        typeof seconds === "number" &&
        Number.isSafeInteger(seconds) &&
        seconds > 0
      )
    ) {
      out.push({
        path,
        line: lineOf(
          text,
          new RegExp(`"${id.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}"`),
        ),
        where: "build manifest entry freshnessWindowSeconds",
        text: `entries.${id}.freshnessWindowSeconds: ${JSON.stringify(seconds)}`,
      });
    }
    const fallback = entry?.freshnessFallback;
    if (fallback === undefined || !reported(fallback)) continue;
    out.push({
      path,
      line: lineOf(
        text,
        new RegExp(`"${id.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}"`),
      ),
      where: "build manifest entry freshnessFallback",
      text: `entries.${id}.freshnessFallback: ${JSON.stringify(fallback)}`,
    });
  }
}

function scanFile(path: string, out: Finding[]): void {
  const ext = extname(path);
  if (ext !== ".malloy" && ext !== ".malloynb" && ext !== ".json") return;
  let text: string;
  try {
    text = readFileSync(path, "utf8");
  } catch {
    return;
  }
  if (ext === ".json") scanJson(path, text, out);
  else scanMalloy(path, text, out);
}

function walk(path: string, out: Finding[]): void {
  let stat;
  try {
    stat = statSync(path);
  } catch {
    return;
  }
  if (stat.isDirectory()) {
    if (SKIP_DIRS.has(basename(path))) return;
    for (const name of readdirSync(path).sort()) walk(join(path, name), out);
  } else if (stat.isFile()) {
    scanFile(path, out);
  }
}

async function main(argv: string[]): Promise<number> {
  const json = argv.includes("--json");
  failOnly = argv.includes("--fail-only");
  const [root, ...roots] = argv.filter(
    (a) => a !== "--json" && a !== "--fail-only",
  );
  if (!root || roots.length === 0) {
    process.stderr.write(
      "usage: bun freshness.ts <publisher-checkout> <dir-or-file>... [--json] [--fail-only]\n",
    );
    return 2;
  }
  checkout = await openCheckout(root);
  const findings: Finding[] = [];
  for (const root of roots) walk(root, findings);
  if (json) {
    process.stdout.write(JSON.stringify(findings, null, 2) + "\n");
  } else {
    for (const f of findings) {
      process.stdout.write(`${f.path}:${f.line}: ${f.where}: ${f.text}\n`);
    }
    process.stderr.write(
      `${findings.length} ${failOnly ? 'declaration(s) of freshness.fallback="fail"' : "invalid freshness declaration(s)"}\n`,
    );
  }
  return findings.length > 0 ? 1 : 0;
}

process.exit(await main(process.argv.slice(2)));
