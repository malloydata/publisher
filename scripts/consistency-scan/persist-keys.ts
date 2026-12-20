// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Persist keys and storage= (#2318, #2319): the annotations Publisher 0.28.0
// fails at load: a positive `#@ persist`, bare or keyed, and `storage=`.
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
//   A positive `#@ persist` fails the load: with a Publisher key, the
//   server's persistKeysRetiredFindings (annotation_reader.ts); bare,
//   persist-retired. `storage=` on `#@ persist` or `#(materialize)`: on a
//   source, the route's -retired-key (persist-retired-key or
//   materialize-retired-key) when it names a destination, and
//   materialize-bad-value when it names none; on a view or named query the load fails, persist-retired-key
//   or materialize-retired-key. `#(materialize)` on a source: a key outside
//   its closed set, deleted or written (`-bogus`, `bogus=`), is
//   materialize-unknown-key, and a retired one written is
//   materialize-retired-key (readRouteTag); deleting a key it reads or has
//   retired declares nothing. On each `#(rollup)` declaration (a line, with
//   any line that only deletes keys beside it: routeDeclarations): a
//   non-empty value is rollup-retired-key, a load failure;
//   `storage=""` is rollup-bad-value. On every route, a `key=` after a `-key`
//   deleted it is annotation-deleted-key-reset, a warning
//   (deletedKeyResets). The retired `#(preaggregate)` and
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
  annotationsOf,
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
      retiredCode: string,
    ) => {
      const tag = routeTag(notesOnRoute, route);
      if (!tag?.has("storage")) return;
      const note = noteSetting(notesOnRoute, route, ["storage"]);
      if (declaration.emptyStorageOf(tag)) {
        push(note, invalidCode, EMPTY_STORAGE_REWRITE);
      } else {
        push(note, retiredCode, EXTRACT_REWRITE(declaration.storageOf(tag)));
      }
    };

    const sigil = onRoute("@");
    if (placement === "source" && routeTag(sigil, "@")?.has("persist")) {
      sourceStorage("@", sigil, "materialize-bad-value", "persist-retired-key");
    }
    const keyed = persistKeyFindings(group);
    for (const f of keyed) {
      push(f.note, f.code, f.rewrite ?? f.message);
    }
    // A positive `#@ persist` with no Publisher key fails the load too
    // (persist-retired); `#@ -persist` stays valid.
    if (keyed.length === 0 && routeTag(sigil, "@")?.has("persist")) {
      push(
        noteSetting(sigil, "@", ["persist"]) ?? sigil[0],
        "persist-retired",
        "#(materialize)",
      );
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
      for (const f of reader.readRouteTag(
        annotationsOf(materialize),
        "materialize",
      ).findings) {
        push(materialize[0], f.code, f.rewrite ?? f.message);
      }
      sourceStorage(
        "materialize",
        materialize,
        "materialize-bad-value",
        "materialize-retired-key",
      );
    }

    // Each `#(rollup)` line is its own rollup, a line that only deletes
    // keys read with the line above it.
    for (const rollup of reader.routeDeclarations(
      onRoute("rollup"),
      "rollup",
    )) {
      const tag = routeTag(rollup, "rollup");
      if (!tag?.has("storage")) continue;
      const note = noteSetting(rollup, "rollup", ["storage"]);
      if (declaration.emptyStorageOf(tag)) {
        push(note, "rollup-bad-value", 'remove storage="": it names nothing');
      } else {
        push(
          note,
          "rollup-retired-key",
          "remove storage=: the rollup is built in its base's own warehouse",
        );
      }
    }

    for (const route of new Set(group.map((n) => reader.routeOfNote(n.text)))) {
      if (route === undefined) continue;
      for (const f of reader.deletedKeyResets(onRoute(route), route)) {
        const line = (f.at?.range.start.line ?? 0) + 1;
        push(
          group.find((n) => n.line === line) ?? group[0],
          f.code,
          f.rewrite ?? f.message,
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
