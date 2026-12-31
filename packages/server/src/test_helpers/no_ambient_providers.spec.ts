// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, describe, expect, it } from "bun:test";
import { spawnSync } from "child_process";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { retrievalVariables } from "./no_ambient_providers";

const PRELOAD = path.join(import.meta.dir, "no_ambient_providers.ts");
const NAMES = retrievalVariables();

describe("a provider's variables in the shell", () => {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ambient-"));
   afterAll(() => fs.rmSync(dir, { recursive: true, force: true }));

   it("are every one that can turn a provider on or say where it is", () => {
      expect(NAMES).toEqual(
         expect.arrayContaining([
            "EMBEDDING_API_KEY",
            "EMBEDDING_API_BASE",
            "LLM_API_KEY",
            "PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY",
            "PUBLISHER_RETRIEVAL_EMBEDDING_BASE_URL",
            "PUBLISHER_RETRIEVAL_EMBEDDING_PROVIDER",
            "PUBLISHER_RETRIEVAL_LLM_API_KEY",
            "PUBLISHER_RETRIEVAL_LLM_PROVIDER",
         ]),
      );
   });

   it("are blank in this process", () => {
      expect(NAMES.filter((name) => process.env[name])).toEqual([]);
   });

   // Publisher keeps the settings it loaded first, and another preload's
   // imports can load them.
   it.each(["server", "cli", "create-malloy-package"])(
      "are blanked before any other preload of packages/%s",
      async (name) => {
         const dir = path.resolve(import.meta.dir, "../../..", name);
         const { test } = (await import(path.join(dir, "bunfig.toml"))) as {
            test: { preload: string[] };
         };
         expect(path.resolve(dir, test.preload[0])).toBe(PRELOAD);
      },
   );

   // Each way a spec starts a child, by name on the PATH and by Bun's full
   // path, beside a `.env` file that has the variables too.
   it("reach no child, however it is started", () => {
      const lines = NAMES.map((name) => `${name}=from-a-file`);
      fs.writeFileSync(path.join(dir, ".env"), lines.join("\n"));
      const child = path.join(dir, "child.ts");
      fs.writeFileSync(
         child,
         `const names = ${JSON.stringify(NAMES)};
          console.log(JSON.stringify([process.env.OTHER, ...names.filter((name) => process.env[name])]));`,
      );
      const parent = path.join(dir, "parent.ts");
      fs.writeFileSync(
         parent,
         `import { spawnSync } from "child_process";
          const child = ${JSON.stringify(child)};
          const env = { ...process.env };
          const outputs = ["bun", process.execPath].flatMap((bun) => [
             spawnSync(bun, [child]),
             spawnSync(bun, [child], { env }),
             Bun.spawnSync([bun, child]),
             Bun.spawnSync([bun, child], { env }),
             Bun.spawnSync({ cmd: [bun, child] }),
          ]).map((run) => run.stdout.toString());
          outputs.push(await new Response(Bun.spawn([process.execPath, child]).stdout).text());
          console.log(JSON.stringify(outputs.map((text) => JSON.parse(text))));`,
      );
      const run = spawnSync(process.execPath, ["--preload", PRELOAD, parent], {
         cwd: dir,
         env: {
            ...process.env,
            OTHER: "kept",
            ...Object.fromEntries(NAMES.map((name) => [name, "from-a-shell"])),
         },
      });
      expect(run.stderr.toString()).toBe("");
      expect(JSON.parse(run.stdout.toString())).toEqual(
         Array.from({ length: 11 }, () => ["kept"]),
      );
   });
});
