// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { spawnSync } from "bun";
import { readdirSync, readFileSync } from "fs";

const linux = process.platform === "linux";
const read = (f: string): string => readFileSync(f, "utf8");

/** CPU seconds by thread since it began. */
export function threads(
   pid: number,
): Map<string, { name: string; cpu: number }> {
   const all = new Map<string, { name: string; cpu: number }>();
   if (linux) {
      for (const tid of readdirSync(`/proc/${pid}/task`)) {
         try {
            const dir = `/proc/${pid}/task/${tid}`;
            const stat = read(`${dir}/stat`);
            const f = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
            let cpu = (Number(f[11]) + Number(f[12])) / 100;
            try {
               const ns = Number(read(`${dir}/schedstat`).split(" ")[0]);
               if (ns > 0) cpu = ns / 1e9;
            } catch {
               // Not readable here: hundredths of a second will do.
            }
            const name =
               tid === String(pid)
                  ? "main"
                  : stat.slice(stat.indexOf("(") + 1, stat.lastIndexOf(")"));
            // A thread's number can be used again: its start time tells the two apart.
            all.set(`${tid}/${f[19]}`, { name, cpu });
         } catch {
            // It ended between the two reads.
         }
      }
      return all;
   }
   const seconds = (s: string): number =>
      s.split(":").reduce((t, p) => t * 60 + Number(p), 0);
   const lines = spawnSync(["ps", "-M", "-p", String(pid)])
      .stdout.toString()
      .trim()
      .split("\n")
      .slice(1);
   lines.forEach((l, i) => {
      const times = l.match(/\d+:\d\d\.\d\d/g) ?? [];
      if (times.length > 1)
         all.set(String(i), {
            name: i ? "other" : "main",
            cpu: seconds(times[0]!) + seconds(times[1]!),
         });
   });
   return all;
}
