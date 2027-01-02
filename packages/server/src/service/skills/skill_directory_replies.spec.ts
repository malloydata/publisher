// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { SKILL_MD } from "./__fixtures__/skill-directory/fixture";
import { skillDirectoryReplies } from "../../test_helpers/skill_directory_replies";

it("serves the fixture's workflow with its set exactly as the set's own read does, and its SKILL.md as written", async () => {
   const { skillSet, workflow } = await skillDirectoryReplies();
   const { source, ...own } = skillSet;
   // The same bytes, key order included: a consumer pins one and reads either.
   expect(JSON.stringify(workflow.skillSets[0])).toBe(JSON.stringify(own));
   expect(source?.definitionSha).toBeUndefined();
   expect(workflow.source.definitionSha).toMatch(/^sha256:[0-9a-f]{64}$/);
   expect(
      skillSet.skills.find((f) => f.relative_filepath === "pricing/SKILL.md")
         ?.file_contents,
   ).toBe(SKILL_MD);
});

it("are written by scripts/generate-skill-directory-replies.ts, run as a plain script", async () => {
   const { skillSet, workflow } = await skillDirectoryReplies();
   const out = fs.mkdtempSync(path.join(os.tmpdir(), "skill-replies-script-"));
   try {
      // As a person runs it: `bun test` sets NODE_ENV.
      const { NODE_ENV: _, ...env } = process.env;
      const script = Bun.spawn(
         [
            process.execPath,
            "--no-env-file",
            "scripts/generate-skill-directory-replies.ts",
            out,
         ],
         {
            cwd: path.join(import.meta.dir, "../../.."),
            env,
            stdout: "pipe",
            stderr: "pipe",
            timeout: 180_000,
         },
      );
      const [stdout, stderr, code] = await Promise.all([
         new Response(script.stdout).text(),
         new Response(script.stderr).text(),
         script.exited,
      ]);
      expect({ code, output: code === 0 ? "" : stdout + stderr }).toEqual({
         code: 0,
         output: "",
      });
      for (const [name, reply] of [
         ["publisher_skill_directory_skill_set.json", skillSet],
         ["publisher_skill_directory_definition.json", workflow],
      ] as const) {
         expect(fs.readFileSync(path.join(out, name), "utf8")).toBe(
            `${JSON.stringify(reply, null, 2)}\n`,
         );
      }
   } finally {
      fs.rmSync(out, { recursive: true, force: true });
   }
}, 190_000);
