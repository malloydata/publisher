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
// Exit code 1 when any old form is found, 0 otherwise, 2 on a usage error.
//
// Text-only limits: a `#` note's placement is not known, so a given's
// `range_min`/`range_max` are checked only on a note that writes `control`,
// `suggest` or a range; the server checks every given note.

import { readdirSync, readFileSync, statSync } from "node:fs";
import { join, resolve } from "node:path";

type OldFormPlacement = "model" | "given" | "field";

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
const { oldKeyForms, ANNOTATION_OLD_KEY_FORM_CODE } = await import(
  resolve(checkout, "packages/server/src/service/old_key_forms.ts")
);

interface Note {
  route: string;
  payload: string;
  placement?: OldFormPlacement;
  line: number;
}

const SKIP_DIRS = new Set(["node_modules", ".git", "publisher_data"]);

function files(paths: string[]): string[] {
  const out: string[] = [];
  const visit = (p: string) => {
    const st = statSync(p);
    if (st.isDirectory()) {
      for (const name of readdirSync(p)) {
        if (!SKIP_DIRS.has(name)) visit(join(p, name));
      }
    } else if (/\.malloy(nb)?$/.test(p) || (markdown && p.endsWith(".md"))) {
      out.push(p);
    }
  };
  for (const p of paths) visit(p);
  return out.sort();
}

/** `#@`, `#(route)`, `##(route)`, `#`, `##`, optionally a block (`|`), and the rest of the line. */
const PREFIX = /^(\s*)(##?)(\|)?(?:(@)|\((\w+)\))?(?=[\s]|$)([\s\S]*)$/;

/** The annotation notes in a file's text, block notes joined. */
function notes(text: string): Note[] {
  const lines = text.split("\n");
  const out: Note[] = [];
  for (let i = 0; i < lines.length; i++) {
    const match = PREFIX.exec(lines[i]);
    if (!match) continue;
    const [, , hashes, block, at, named] = match;
    let payload = match[6];
    const route = at ? "@" : (named ?? "");
    const start = i;
    if (block) {
      const close = /\|##?\s*$/;
      const body = [payload];
      while (!close.test(body[body.length - 1]) && i + 1 < lines.length) {
        i += 1;
        body.push(lines[i]);
      }
      payload = body.join("\n").replace(close, "");
    }
    out.push({
      route,
      payload,
      line: start,
      ...(hashes === "##" && route === ""
        ? { placement: "model" as const }
        : {}),
    });
  }
  return out;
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
  written: string;
  rewrite: string;
}[] = [];
for (const file of files(roots)) {
  const raw = readFileSync(file, "utf8");
  const text = file.endsWith(".md") ? fencedOnly(raw) : raw;
  for (const note of notes(text)) {
    for (const form of oldKeyForms(note)) {
      found.push({
        file,
        line: note.line + form.line + 1,
        code: ANNOTATION_OLD_KEY_FORM_CODE,
        written: form.written,
        rewrite: form.rewrite,
      });
    }
  }
}
if (json) {
  console.log(JSON.stringify(found, null, 2));
} else {
  for (const f of found) {
    console.log(`${f.file}:${f.line}: \`${f.written}\` -> ${f.rewrite}`);
  }
  console.error(`${found.length} old key form(s)`);
}
process.exit(found.length > 0 ? 1 : 0);
