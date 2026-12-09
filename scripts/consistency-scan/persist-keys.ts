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
//   storage-rewritten, a warning (still rewritten to an extract); on a view
//   or named query the load fails, persist-retired-key or
//   materialize-retired-key. On `#(rollup)`, `#(preaggregate)` or
//   `#@ preaggregate`: a non-empty value is storage-rewritten (dropped, with a
//   warning); `storage=""` is rollup-invalid.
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
const { reader, annotationsOf, fileNotes, routeTag } =
  await openCheckout(checkout);

const EXTRACT_REWRITE = (value: string) =>
  `#(extract) into="<connection>.<table>" (storage="${value}" is retired)`;

function scanFile(file: string, out: Finding[]): void {
  const notes = fileNotes(file, readFileSync(file, "utf8"));
  if (!notes) return;
  for (const group of byTarget(notes.filter((n) => !n.output))) {
    const placement = group[0].placement;
    const position =
      placement === "source" || placement === "view" || placement === "query"
        ? placement
        : undefined;
    const onRoute = (route: string) =>
      group.filter((n) => reader.routeOfNote(n.text) === route);
    const push = (
      route: string,
      notesOnRoute: readonly PlacedNote[],
      key: string | undefined,
      code: string,
      rewrite: string,
    ) => {
      // The line that sets the key, written at the top or inside `persist { … }`.
      const note =
        key === undefined
          ? notesOnRoute[0]
          : (notesOnRoute.find((n) => {
              const tag = routeTag([n], route);
              return tag?.has(key) || tag?.has("persist", key);
            }) ?? notesOnRoute[0]);
      out.push({
        file,
        line: note.line,
        code,
        text: note.text.trim().split(/\r?\n/)[0],
        rewrite,
      });
    };
    const rollupStorage = (route: string, notesOnRoute: PlacedNote[]) => {
      const tag = routeTag(notesOnRoute, route);
      if (!tag?.has("storage")) return;
      const value = tag.text("storage") ?? "";
      if (value === "") {
        push(
          route,
          notesOnRoute,
          "storage",
          "rollup-invalid",
          'remove storage="": it names nothing',
        );
      } else {
        push(
          route,
          notesOnRoute,
          "storage",
          "storage-rewritten",
          "remove storage=: the rollup is built in its base's own warehouse",
        );
      }
    };

    const sigil = onRoute("@");
    const sigilTag = sigil.length > 0 ? routeTag(sigil, "@") : undefined;
    if (sigilTag?.has("persist") && position) {
      if (position === "source" && sigilTag.has("storage")) {
        push(
          "@",
          sigil,
          "storage",
          "storage-rewritten",
          EXTRACT_REWRITE(sigilTag.text("storage") ?? ""),
        );
      }
      for (const f of reader.persistKeysRetiredFindings(
        annotationsOf(sigil),
        position,
      )) {
        push("@", sigil, f.key, f.code, f.rewrite ?? f.message);
      }
    } else if (sigilTag?.has("preaggregate")) {
      rollupStorage("@", sigil);
    }

    const materialize = onRoute("materialize");
    const materializeTag = routeTag(materialize, "materialize");
    if (materialize.length > 0 && materializeTag?.has("storage")) {
      push(
        "materialize",
        materialize,
        "storage",
        position === "view" || position === "query"
          ? "materialize-retired-key"
          : "storage-rewritten",
        EXTRACT_REWRITE(materializeTag.text("storage") ?? ""),
      );
    }
    for (const route of ["rollup", "preaggregate"]) {
      const rollup = onRoute(route);
      if (rollup.length > 0) rollupStorage(route, rollup);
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
