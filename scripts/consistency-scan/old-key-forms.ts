// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Old key forms (#2315): lists every annotation in .malloy / .malloynb files
// that the key/value style rule refuses at load (`annotation-old-key-form`),
// with file, line and the exact rewrite. Text only: no server, no compile, no
// data. The rules are the server's own (packages/server/src/service/
// old_key_forms.ts), imported from the Publisher checkout, so the scan and the
// server agree.
//
//   bun old-key-forms.ts <publisher-checkout> <dir-or-file>... [--json] [--md]
//
// --md also scans the fenced code blocks of .md files (documentation).
//
// A key inside `#@ persist { … }` on a view or a named query is listed as
// `persist-retired-key`, the code the server fails it with: its rewrite moves
// every key to `#(materialize)`. So is any other Publisher key `#@ persist`
// carries there.
//
// Exit code 1 when any is found, 0 otherwise, 2 on a usage error or a crash.
//
// Notes are placed from Malloy's parse-step tokens (notes.ts), so a given's
// note is checked as a given's and a block note is read like a line note.

import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import { resolve } from "node:path";
import { byTarget, failLoudly, malloyFiles, openCheckout } from "./notes";

failLoudly();

const args = process.argv.slice(2);
const json = args.includes("--json");
const markdown = args.includes("--md");
const [checkout, ...roots] = args.filter((a) => !a.startsWith("--"));
if (!checkout || roots.length === 0) {
  console.error(
    "usage: bun old-key-forms.ts <publisher-checkout> <dir-or-file>... [--json] [--md]",
  );
  process.exit(2);
}
const { nearMiss, fileNotes, persistKeyFindings } =
  await openCheckout(checkout);
// Its path before the server's reorganisation (0.28.2) is the fallback.
const OLD_KEY_FORMS = [
  "packages/server/src/service/core/annotations/old_key_forms.ts",
  "packages/server/src/service/old_key_forms.ts",
].map((p) => resolve(checkout, p));
const { ANNOTATION_OLD_KEY_FORM_CODE } = await import(
  OLD_KEY_FORMS.find((p) => existsSync(p)) ?? OLD_KEY_FORMS[0]
);

/** Markdown files under `p`, when `--md` asks for them. */
function markdownFiles(p: string): string[] {
  const out: string[] = [];
  const visit = (q: string) => {
    const st = statSync(q);
    if (st.isFile()) {
      if (q.endsWith(".md")) out.push(q);
      return;
    }
    for (const name of readdirSync(q).sort()) {
      if (name === "node_modules" || name.startsWith(".")) continue;
      visit(`${q}/${name}`);
    }
  };
  visit(p);
  return out;
}

function files(paths: string[]): string[] {
  return paths
    .flatMap((p) => [...malloyFiles(p), ...(markdown ? markdownFiles(p) : [])])
    .sort();
}

/** A Markdown file's text with every line outside a fenced code block blanked, so line numbers hold. */
function fencedOnly(text: string): string {
  let inFence = false;
  return text
    .split("\n")
    .map((line) => {
      if (/^\s*(```|~~~)/.test(line)) {
        inFence = !inFence;
        return "";
      }
      return inFence ? line : "";
    })
    .join("\n");
}

const found: {
  file: string;
  line: number;
  code: string;
  message: string;
  rewrite: string;
}[] = [];
for (const file of files(roots)) {
  const raw = readFileSync(file, "utf8");
  const text = file.endsWith(".md") ? fencedOnly(raw) : raw;
  const notes = fileNotes(file, text) ?? [];
  for (const f of nearMiss.annotationNearMisses(notes)) {
    if (f.code !== ANNOTATION_OLD_KEY_FORM_CODE) continue;
    found.push({
      file,
      line: (f.at?.range.start.line ?? 0) + 1,
      code: f.code,
      message: f.message,
      rewrite: f.rewrite ?? "",
    });
  }
  // A key in `#@ persist { … }` on a view or a named query is reported by
  // the server as persist-retired-key, in place of an old key form. A
  // `.malloynb` notebook builds no table, so a load reads no persist there.
  const builds = !file.endsWith(".malloynb");
  for (const declaration of byTarget(
    notes.filter((n) => builds && !n.output),
  )) {
    for (const f of persistKeyFindings(declaration)) {
      if (f.code !== "persist-retired-key") continue;
      found.push({
        file,
        line: f.note.line,
        code: f.code,
        message: f.message,
        rewrite: f.rewrite ?? "",
      });
    }
  }
}
if (json) {
  console.log(JSON.stringify(found, null, 2));
} else {
  for (const f of found) {
    console.log(`${f.file}:${f.line}: ${f.message} -> ${f.rewrite}`);
  }
  console.error(`${found.length} old key form(s)`);
}
process.exit(found.length > 0 ? 1 : 0);
