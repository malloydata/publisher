// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Persist keys and storage= (#2318, #2319): the annotations Publisher 0.19.1
// fails at load, or warns about and will fail in a future release.
//
//   bun persist-keys.ts <publisher-checkout> <dir> [<dir> ...] > findings.jsonl
//
// Reads every .malloy and .malloynb file under each directory, places each
// note from Malloy's parse-step tokens (notes.ts), and reads each
// declaration's notes on a route together, as Malloy merges them, so a
// block note, a deletion (`-storage`) and a key on a later line mean what
// they mean to the server. The rules are the server's own, imported from
// the checkout. One JSON object per finding on stdout, then a summary on
// stderr. Exit code 0, or 2 on a usage error or a crash.
//
// Rules:
//   `#@ persist` with a Publisher key (persistKeysRetiredFindings in
//   annotation_reader.ts): persist-retired-key on a view or a named query,
//   which fails the load; deprecated-persist-keys on a source, a warning.
//   `storage=` on `#@ persist` or `#(materialize)`: on a source,
//   storage-rewritten, a warning (still rewritten to an extract), when it
//   names a destination, and persist-invalid or materialize-invalid when it
//   names none; on a view or named query the load fails, persist-retired-key
//   or materialize-retired-key. On each `#(rollup)` note, read alone: a
//   non-empty value is storage-rewritten (dropped, with a warning);
//   `storage=""` is rollup-invalid. The retired `#(preaggregate)` and
//   `#@ preaggregate` fail the load whatever they hold, which
//   annotation-placement.ts reports.
// A `.malloynb` notebook is skipped: Publisher builds no table from one.
// A bare `# doc …` tag named for an owned route is annotation-placement.ts's,
// which runs the server's own check.

import { readFileSync } from "fs";
import {
  byTarget,
  failLoudly,
  malloyFiles,
  openCheckout,
  type PlacedNote,
} from "./notes";

failLoudly();

interface Finding {
  file: string;
  line: number;
  code: string;
  text: string;
  rewrite: string;
}

const [checkout, ...dirs] = process.argv.slice(2);
if (!checkout || dirs.length === 0) {
  console.error(
    "usage: bun persist-keys.ts <publisher-checkout> <dir> [<dir> ...]",
  );
  process.exit(2);
}
const {
  reader,
  declaration,
  fileNotes,
  routeTag,
  noteSetting,
  persistKeyFindings,
} = await openCheckout(checkout);

const EXTRACT_REWRITE = (value: string) =>
  `#(extract) into="<connection>.<table>" (storage="${value}" is retired)`;
const EMPTY_STORAGE_REWRITE =
  'remove storage="": it names no destination. To copy the table into a lake, write #(extract) into="<connection>.<table>"';

function scanFile(file: string, out: Finding[]): void {
  // Publisher builds no table from a `.malloynb` notebook, so a load reads
  // none of these routes there.
  if (file.endsWith(".malloynb")) return;
  const notes = fileNotes(file, readFileSync(file, "utf8"));
  if (!notes) return;
  for (const group of byTarget(notes.filter((n) => !n.output))) {
    const placement = group[0].placement;
    const onRoute = (route: string) =>
      group.filter((n) => reader.routeOfNote(n.text) === route);
    const push = (note: PlacedNote, code: string, rewrite: string) => {
      out.push({
        file,
        line: note.line,
        code,
        text: note.text.trim().split(/\r?\n/)[0],
        rewrite,
      });
    };
    /** A source's `storage=`: an extract when it names a destination, a load failure when it names none. */
    const sourceStorage = (
      route: string,
      notesOnRoute: readonly PlacedNote[],
      invalidCode: string,
    ) => {
      const tag = routeTag(notesOnRoute, route);
      if (!tag?.has("storage")) return;
      const note = noteSetting(notesOnRoute, route, ["storage"]);
      if (declaration.emptyStorageOf(tag)) {
        push(note, invalidCode, EMPTY_STORAGE_REWRITE);
      } else {
        push(
          note,
          "storage-rewritten",
          EXTRACT_REWRITE(declaration.storageOf(tag)),
        );
      }
    };

    const sigil = onRoute("@");
    if (placement === "source" && routeTag(sigil, "@")?.has("persist")) {
      sourceStorage("@", sigil, "persist-invalid");
    }
    for (const f of persistKeyFindings(group)) {
      push(f.note, f.code, f.rewrite ?? f.message);
    }

    const materialize = onRoute("materialize");
    if (placement === "view" || placement === "query") {
      if (routeTag(materialize, "materialize")?.has("storage")) {
        const note = noteSetting(materialize, "materialize", ["storage"]);
        push(
          note,
          "materialize-retired-key",
          EXTRACT_REWRITE(
            routeTag(materialize, "materialize")?.text("storage") ?? "",
          ),
        );
      }
    } else if (materialize.length > 0) {
      const tag = routeTag(materialize, "materialize");
      // A `-storage` leaves the key written and deleted, even under a later
      // `storage=`: the load reads it as a storage= that is no string.
      if (tag?.properties?.storage !== undefined && !tag.has("storage")) {
        push(
          noteSetting(materialize, "materialize", ["storage"]),
          "materialize-invalid",
          "remove every storage= and -storage line: storage= is retired",
        );
      }
      sourceStorage("materialize", materialize, "materialize-invalid");
    }

    // Each `#(rollup)` note is its own rollup, read alone.
    for (const note of onRoute("rollup")) {
      const tag = routeTag([note], "rollup");
      if (!tag?.has("storage")) continue;
      if (declaration.emptyStorageOf(tag)) {
        push(note, "rollup-invalid", 'remove storage="": it names nothing');
      } else {
        push(
          note,
          "storage-rewritten",
          "remove storage=: the rollup is built in its base's own warehouse",
        );
      }
    }
  }
}

const findings: Finding[] = [];
let files = 0;
for (const dir of dirs) {
  for (const file of malloyFiles(dir)) {
    files++;
    scanFile(file, findings);
  }
}
for (const f of findings) console.log(JSON.stringify(f));
const byCode: Record<string, number> = {};
for (const f of findings) byCode[f.code] = (byCode[f.code] ?? 0) + 1;
console.error(`${files} files, ${findings.length} findings`);
for (const [k, n] of Object.entries(byCode).sort())
  console.error(`  ${k}: ${n}`);
