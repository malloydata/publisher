#!/usr/bin/env bun
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * index-rule (#2312, #2322): find the index notes a Publisher with the index rule
 * refuses, in package files on disk, without loading them.
 *
 *   bun index-rule.ts <publisher-checkout> <dir-or-file>... [--json]
 *
 * Walks each path for `.malloy` and `.malloynb` files (a notebook's malloy
 * cells only; `node_modules` and dot-directories skipped) and prints one line
 * per finding: `file:line: [code] text; fix`. Exits 1 when it found any, 0
 * when none, 2 on a usage error or a crash. `--json` prints one JSON object
 * per finding instead, then a summary object.
 *
 * The rule is the server's own, imported from the checkout
 * (`indexRuleFindings` in annotation_near_miss.ts: index_note.ts and the
 * placement check): only `#(index)`, on a line of its own, on a dimension,
 * with `refresh=`, `freshness.window=` and `freshness.fallback=`, each with a
 * value its key takes. Its codes are `index-misplaced`, `index-bad-value`,
 * `index-near-miss`, `index-unparseable`,
 * `index-unknown-key` and `index-retired-key`. Notes are placed from Malloy's
 * parse-step tokens (notes.ts). A Publisher load is the authority; this is
 * for finding the packages to look at.
 */

import { readFileSync } from "node:fs";
import { failLoudly, malloyFiles, openCheckout } from "./notes";

failLoudly();

interface Finding {
  file: string;
  line: number;
  code: string;
  text: string;
  message: string;
  fix: string;
}

async function main(argv: string[]): Promise<number> {
  const json = argv.includes("--json");
  const [checkout, ...paths] = argv.filter((a) => a !== "--json");
  if (!checkout || paths.length === 0) {
    console.error(
      "usage: bun index-rule.ts <publisher-checkout> <dir-or-file>... [--json]",
    );
    return 2;
  }
  const { nearMiss, fileNotes } = await openCheckout(checkout);
  const files = paths.flatMap((p) => [...malloyFiles(p)]);
  const findings: Finding[] = [];
  for (const file of files) {
    const notes = fileNotes(file, readFileSync(file, "utf8")) ?? [];
    const shown = new Map(
      notes.map((n) => [n.line, n.text.trim().split(/\r?\n/)[0]]),
    );
    for (const f of nearMiss.indexRuleFindings(notes)) {
      const line = (f.at?.range.start.line ?? 0) + 1;
      findings.push({
        file,
        line,
        code: f.code,
        text: shown.get(line) ?? "",
        message: f.message,
        fix: f.rewrite ?? "",
      });
    }
  }
  const byCode: Record<string, number> = {};
  for (const f of findings) byCode[f.code] = (byCode[f.code] ?? 0) + 1;
  const filesWith = new Set(findings.map((f) => f.file));
  if (json) {
    for (const f of findings) console.log(JSON.stringify(f));
    console.log(
      JSON.stringify({
        summary: {
          filesScanned: files.length,
          filesWithFindings: filesWith.size,
          findings: findings.length,
          byCode,
        },
      }),
    );
  } else {
    for (const f of findings) {
      console.log(
        `${f.file} line ${f.line}: \`${f.text}\`: ${f.message}; ${f.fix} [${f.code}]`,
      );
    }
    console.log(
      `${files.length} files scanned, ${filesWith.size} with findings, ${findings.length} findings` +
        (findings.length
          ? ` (${Object.entries(byCode)
              .map(([c, n]) => `${c} ${n}`)
              .join(", ")})`
          : ""),
    );
  }
  return findings.length > 0 ? 1 : 0;
}

process.exit(await main(process.argv.slice(2)));
