// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Holds a built server, or a release, to the goal: once ready, it compiles a model only for a reason
// it can name, and never one it compiled before.
//
//   bun compile-goal.ts --server dir:/path/to/packages/server --home DIR --out DIR [--port 4700]
//   bun compile-goal.ts --server image:0.31.0 --home DIR --out DIR
//
// The steps are those of tests/harness/compile_goal.ts, which the integration spec runs too. Exits 1
// when a step compiled for a reason it may not have, and 2 for a server too old to count compiles.
import { mkdirSync, rmSync, writeFileSync } from "fs";
import path from "path";
import {
   COMPILES_METRIC,
   compilesIn,
   faultsOf,
   goalConfig,
   runCompileGoal,
} from "../../../tests/harness/compile_goal.ts";
import { common, labelOf, Server } from "./common.ts";

const o = common();
const work = path.join(o.home, "compile-goal", labelOf(o.kind));
rmSync(work, { recursive: true, force: true });
const packages = path.join(work, "src");
mkdirSync(packages, { recursive: true });
mkdirSync(o.out, { recursive: true });
const config = path.join(work, "config.json");
writeFileSync(config, JSON.stringify(goalConfig(packages)));

let starts = 0;
const start = (): Promise<Server> =>
   Server.start({
      kind: o.kind,
      root: path.join(work, "root"),
      config,
      work,
      log: path.join(work, `server-${++starts}.log`),
      cpus: o.cpus,
      workers: 1,
      port: o.port,
      memoryMib: o.memoryMib,
      bun: o.bun,
      init: starts === 1,
   });

let server = await start();
let code = 0;
try {
   const metrics = await (await fetch(`${server.url}/metrics`)).text();
   if (!compilesIn(metrics)) {
      console.log(`${labelOf(o.kind)} exports no ${COMPILES_METRIC}`);
      code = 2;
   } else {
      const steps = await runCompileGoal(
         {
            baseUrl: () => server.url,
            restart: async () => {
               await server.stop();
               server = await start();
            },
         },
         packages,
      );
      writeFileSync(
         path.join(o.out, `compile-goal-${labelOf(o.kind)}.json`),
         JSON.stringify(steps, null, 1),
      );
      console.log("| Step | Models compiled, by reason | Not allowed |");
      console.log("| --- | --- | --- |");
      for (const s of steps) {
         const by = Object.entries(s.compiled).map(([r, n]) => `${r} ${n}`);
         console.log(
            `| ${s.name} | ${by.join(", ") || "none"} | ${faultsOf(s).join(", ")} |`,
         );
      }
      if (steps.some((s) => faultsOf(s).length > 0)) code = 1;
   }
} finally {
   await server.stop();
}
process.exit(code);
