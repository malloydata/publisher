// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Loaded first by the main thread and by each load worker of a profiled copy of a release: samples
// the stacks of its own thread, and writes them out, folded, each time the test asks for a cut.
import { samplingProfilerStackTraces, startSamplingProfiler } from "bun:jsc";
import { readFileSync, renameSync, writeFileSync } from "node:fs";
import process from "node:process";
import { isMainThread, threadId } from "node:worker_threads";

const dir = process.env.STORAGE_PROFILE;
if (dir) {
   startSamplingProfiler();
   let last = 0;
   const timer = setInterval(() => {
      let cut = 0;
      try {
         cut = Number(readFileSync(`${dir}/cut`, "utf8"));
      } catch {
         return;
      }
      if (!(cut > last)) return;
      last = cut;
      const got = samplingProfilerStackTraces();
      const { interval, traces } =
         typeof got === "string" ? JSON.parse(got) : got;
      const folded = {};
      for (const t of traces) {
         // Innermost first. A line tells a module of the bundle.
         const key = t.frames
            .map(
               (f) =>
                  `${f.name || "?"}|${(f.sourceURL ?? "").split("/").slice(-7).join("/")}|${f.line > 4e9 ? 0 : f.line}`,
            )
            .join("\n");
         folded[key] = (folded[key] ?? 0) + 1;
      }
      const file = `${dir}/${isMainThread ? "main" : `worker${threadId}`}-${cut}.json`;
      writeFileSync(
         `${file}.part`,
         JSON.stringify({ interval, samples: traces.length, folded }),
      );
      renameSync(`${file}.part`, file);
   }, 100);
   timer.unref?.();
}
