// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Each metric that docs/configuration.md lists, and each value that it gives of
 * a label, is one that the server's code can record. By a search of the text of
 * the sources: it finds one that is recorded nowhere, not one whose code never runs.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";

const SRC = import.meta.dir;
const DOCS = path.resolve(SRC, "../../../docs/configuration.md");

/** What a description names that is no value now: another metric or field, or a value of an earlier release. */
const NOT_VALUES: Record<string, string[]> = {
   publisher_duckdb_memory_bytes: ["memory_usage_bytes"],
   publisher_materialization_build_read_bytes: ["build_total"],
   publisher_materialization_incremental_step_total: [
      "ledger_unreadable",
      "ledger_unheld",
   ],
   publisher_materialization_drop_tables_total: ["in_warehouse"],
   publisher_query_route_duration_ms: ["route_total"],
};

const sources = new Map(
   (fs.readdirSync(SRC, { recursive: true }) as string[])
      .filter((file) => /\.ts$/.test(file) && !/\.spec\.ts$/.test(file))
      .filter((file) => !/^(test_helpers|api\.ts)/.test(file))
      .map((file) => [file, fs.readFileSync(path.join(SRC, file), "utf8")]),
);
/** Without what only lists the values: a type, or a constant list of them. */
const recording = [...sources.values()]
   .map((text) =>
      text
         .replace(/^(export )?type \w+ =[^;]*;/gm, "")
         .replace(/^(export )?const \w+ = \[[^\]]*\] as const[^;]*;/gm, "")
         .replace(/^\s*(\/\/|\/?\*).*$/gm, ""),
   )
   .join("\n");

interface Documented {
   names: string[];
   labels: string[];
   values: string[];
}

const NAME = /`([a-z]*_[a-z0-9_]+)(?:\{([^}`]*)\})?`/g;
const documented: Documented[] = fs
   .readFileSync(DOCS, "utf8")
   .split(/\r?\n/)
   .filter((line) => /^\| `(publisher|malloy)_/.test(line))
   .map((line) => {
      const [, first, , ...rest] = line.split(/(?<!\\)\|/);
      const named = [...first!.matchAll(NAME)];
      return {
         names: named.map(([, name]) => name!),
         labels: [
            ...new Set(
               named.flatMap(([, , labels]) => labels?.split(",") ?? []),
            ),
         ].filter((label) => label !== "…"),
         values: [
            ...rest.join("|").matchAll(/`([a-z][a-z0-9]*(?:_[a-z0-9]+)*)`/g),
         ].map(([, value]) => value!),
      };
   });

/** What records the metric `name`, or why nothing does. */
function problemOf(name: string): string | undefined {
   const literal = `"${name}"`;
   const of = [...sources].find(([, text]) => text.includes(literal));
   if (!of) return "no source names it";
   const [file, text] = of;
   const before = text.slice(0, text.indexOf(literal));
   const held = /(?:const|let) (\w+) = \w+(?:<[^>]*>)?\(\s*$/.exec(before)?.[1];
   if (!held) return undefined;
   const uses = [...text.matchAll(new RegExp(`\\b${held}\\b`, "g"))].slice(1);
   if (uses.length === 0) return "nothing records it";
   const recorders = uses.map(({ index }) => {
      const starts = [
         ...text
            .slice(0, index)
            .matchAll(/^(export )?(?:async )?function (\w+)/gm),
      ];
      return starts.at(-1);
   });
   const isCalled = recorders.some((recorder) => {
      if (!recorder) return true;
      const [, exported, fn] = recorder;
      const call = new RegExp(`\\b${fn}\\b`, "g");
      if ((text.match(call)?.length ?? 0) > 1) return true;
      return (
         exported !== undefined &&
         [...sources].some(
            ([other, its]) => other !== file && new RegExp(call).test(its),
         )
      );
   });
   return isCalled ? undefined : "nothing calls what records it";
}

describe("the metrics of docs/configuration.md", () => {
   it("are found in its tables", () => {
      expect(documented.length).toBeGreaterThan(90);
   });

   it("are each recorded by some source", () => {
      const problems = documented.flatMap(({ names }) =>
         names.flatMap((name) => {
            // A short form, which leaves out what it shares with the one before.
            if (name.startsWith("_")) {
               const shared = names[0]!.split("_").slice(0, 2).join("_");
               const isNamed = [...sources.values()].some((text) =>
                  new RegExp(`"${shared}\\w*${name}"`).test(text),
               );
               return isNamed ? [] : [`${name}: no source names it`];
            }
            const problem = problemOf(name);
            return problem ? [`${name}: ${problem}`] : [];
         }),
      );
      expect(problems).toEqual([]);
   });

   it("have no label, nor value of one, that no source gives", () => {
      const problems = documented.flatMap(({ names, labels, values }) => [
         ...labels
            .filter((label) => !new RegExp(`\\b${label}\\b`).test(recording))
            .map((label) => `${names[0]}{${label}}`),
         ...values
            .filter((value) => !NOT_VALUES[names[0]!]?.includes(value))
            .filter(
               (value) =>
                  !recording.includes(`"${value}"`) &&
                  !new RegExp(`\\b${value}:`).test(recording),
            )
            .map((value) => `${names[0]}: ${value}`),
      ]);
      expect(problems).toEqual([]);
   });
});
