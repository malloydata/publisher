#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The registry of breaking changes waiting for a breaking release.
//
//   bun run pending-breaks            list the work for the next breaking release
//
// `pending-breaks.json` at the repository root holds one entry per break:
// `{ id, breaksIn, summary, adopt, tracking }`, where `breaksIn` is the 0.N
// line it ships in. The code that changes then carries `PENDING-BREAK(<id>)`.
// `pending-breaks.spec.ts` holds every id to a marker and every marker to an
// id. The `Release` check refuses a window's landing on main while an entry
// still names that window's line, so no promised break is skipped silently.

import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

export const REGISTRY = "pending-breaks.json";
const MARKER = /PENDING-BREAK\(([a-z0-9][a-z0-9-]*)\)/g;

/** Read and validate the registry's entries. */
export function readRegistry(path = REGISTRY) {
  const entries = JSON.parse(readFileSync(path, "utf8"));
  if (!Array.isArray(entries)) throw new Error(`${path} must be a JSON array`);
  const ids = new Set();
  for (const entry of entries) {
    for (const field of ["id", "breaksIn", "summary", "adopt", "tracking"]) {
      if (typeof entry[field] !== "string" || !entry[field]) {
        throw new Error(
          `${path}: entry ${JSON.stringify(entry.id ?? entry)} has no ${field}`,
        );
      }
    }
    if (!/^[a-z0-9][a-z0-9-]*$/.test(entry.id)) {
      throw new Error(
        `${path}: id "${entry.id}" must be lower-case words joined by hyphens`,
      );
    }
    if (!/^0\.\d+$/.test(entry.breaksIn)) {
      throw new Error(
        `${path}: ${entry.id}'s breaksIn "${entry.breaksIn}" must be a 0.N line`,
      );
    }
    if (ids.has(entry.id))
      throw new Error(`${path}: id "${entry.id}" appears twice`);
    ids.add(entry.id);
  }
  return entries;
}

/** Every `PENDING-BREAK(<id>)` marker in tracked files: id → [file]. */
export function findMarkers(cwd = process.cwd()) {
  let out = "";
  try {
    out = execFileSync(
      "git",
      [
        "grep",
        "-I",
        "-o",
        "-E",
        "PENDING-BREAK\\([a-z0-9-]+\\)",
        "--",
        ".",
        ":!pending-breaks.json",
        ":!RELEASING.md",
        ":!scripts/release/",
      ],
      {
        cwd,
        encoding: "utf8",
      },
    );
  } catch (error) {
    if (error.status !== 1) throw error; // 1: no match
  }
  const markers = new Map();
  for (const line of out.split("\n").filter(Boolean)) {
    const [file, text] = [
      line.slice(0, line.indexOf(":")),
      line.slice(line.indexOf(":") + 1),
    ];
    for (const match of text.matchAll(MARKER)) {
      markers.set(match[1], [...(markers.get(match[1]) ?? []), file]);
    }
  }
  return markers;
}

/** Whether a version has reached a 0.N line. */
export function reached(version, line) {
  const [vMajor, vMinor] = version.split(".").map(Number);
  const [lMajor, lMinor] = line.split(".").map(Number);
  return vMajor > lMajor || (vMajor === lMajor && vMinor >= lMinor);
}

/** The registry's problems, as sentences; empty when it holds. */
export function registryProblems(entries, markers) {
  const problems = [];
  const ids = new Set(entries.map((e) => e.id));
  for (const entry of entries) {
    if (!markers.has(entry.id)) {
      problems.push(
        `${entry.id} is registered but no file carries PENDING-BREAK(${entry.id}).`,
      );
    }
  }
  for (const [id, files] of markers) {
    if (!ids.has(id)) {
      problems.push(
        `PENDING-BREAK(${id}) in ${files.join(", ")} names no entry in ${REGISTRY}.`,
      );
    }
  }
  return problems;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const entries = readRegistry();
  const markers = findMarkers();
  const lines = [...new Set(entries.map((e) => e.breaksIn))].sort(
    (a, b) => Number(a.split(".")[1]) - Number(b.split(".")[1]),
  );
  if (entries.length === 0) {
    console.log("No breaking changes are pending.");
  }
  for (const line of lines) {
    console.log(`Breaking in ${line}:`);
    for (const entry of entries.filter((e) => e.breaksIn === line)) {
      console.log(`  ${entry.id}: ${entry.summary}`);
      console.log(`    adopt now: ${entry.adopt}`);
      console.log(`    tracking:  ${entry.tracking}`);
      console.log(
        `    code:      ${(markers.get(entry.id) ?? ["(no marker)"]).join(", ")}`,
      );
    }
  }
}
