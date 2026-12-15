// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Two places read an annotation's route without Malloy's compiler: the SDK
// (packages/sdk/src/utils/annotationRoute.ts), which would otherwise bundle
// the whole compiler to read a pill, and the eval-loop's Python
// (skills/eval-loop/scripts/rules.py `route_of`), which runs with no server.
// Each ports Malloy's `parsePrefix`. This holds both to Malloy's own
// `routeOf` and `payloadOf` over one corpus, so a change to the prefix rule
// in a Malloy upgrade fails here.

import { routeOf, payloadOf } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import path from "node:path";
import {
  payloadOfNote,
  routeOfNote,
} from "../packages/sdk/src/utils/annotationRoute";

const CORPUS = [
  "#",
  "# bar_chart",
  "## artifact { layout=grid }",
  "#(doc) Orders placed online",
  "##(doc) The model",
  "#[doc] bracket",
  "#<doc> angle",
  "#{doc} brace",
  "#|(doc)\nA block doc.",
  "##|(doc)\nA model block.",
  "#|@\npersist",
  '#@ persist name="t"',
  "#@persist",
  "#@-persist",
  "#@ -persist",
  "#! experimental",
  "##! experimental.givens",
  '#" A doc string',
  '#"glued',
  "#(doc)glued",
  '#(materialize){name="t"}',
  "#( materialize )",
  "#()",
  "#(unclosed",
  "#(a)(b)",
  "#word",
  "#(bar-chart) x",
  "#(https://x/y) z",
  "#(v1.2.3)",
  "#:",
  "#%% reserved",
  "#(materialize)\r\n",
  "#(doc)\ttabbed",
  "#(ünïcode) x",
];

const COMPILER = CORPUS.map((value) => ({
  route: routeOf({ value } as Parameters<typeof routeOf>[0]),
  payload: payloadOf({ value } as Parameters<typeof payloadOf>[0]),
}));

describe("annotation routes outside the compiler", () => {
  it("the SDK reads every prefix as Malloy does", () => {
    expect(
      CORPUS.map((text) => ({
        route: routeOfNote(text),
        payload: payloadOfNote(text),
      })),
    ).toEqual(COMPILER);
  });

  const PYTHON_TIMEOUT_MS = 30_000;
  const python = spawnSync("python3", ["--version"]);
  it.skipIf(python.status !== 0)(
    "the eval-loop's Python reads every prefix as Malloy does",
    () => {
      const scripts = path.resolve(
        import.meta.dir,
        "../skills/eval-loop/scripts",
      );
      const run = spawnSync(
        "python3",
        [
          "-c",
          "import json, sys, rules\n" +
            "corpus = json.loads(sys.stdin.buffer.read().decode('utf-8'))\n" +
            "print(json.dumps([list(rules.route_of(t)) for t in corpus]))",
        ],
        {
          cwd: scripts,
          input: JSON.stringify(CORPUS),
          encoding: "utf8",
          // Python decodes sys.stdin with the locale's code page, which is
          // cp1252 on a Windows runner and UTF-8 almost everywhere else, so
          // a text read of stdin turns the corpus's non-ASCII into mojibake
          // on Windows only. Forcing that code page here makes every OS run
          // the Windows path; the script above reads stdin's bytes as UTF-8.
          // Its output needs no such care: json.dumps escapes non-ASCII.
          env: { ...process.env, PYTHONIOENCODING: "cp1252" },
          // Ends a Python that hangs before the test's own limit, so the
          // failure names the cause (run.error) and not a JSON parse of "".
          timeout: PYTHON_TIMEOUT_MS - 5_000,
        },
      );
      expect(run.error).toBeUndefined();
      expect(run.stderr).toBe("");
      const got = (JSON.parse(run.stdout) as [string | null, string][]).map(
        ([route, payload]) => ({ route: route ?? undefined, payload }),
      );
      expect(got).toEqual(COMPILER);
    },
    // This checks what Python prints, not how fast it starts. On a Windows
    // runner one Python start has taken from 0.3 s to about 8 s on the same
    // image, and the default 5 s limit then failed the release gate. The
    // limit is about three times the slowest start seen.
    PYTHON_TIMEOUT_MS,
  );
});
