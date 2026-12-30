// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A dlt child that does what a script file says: `bun fake_child.ts <script.json>` (FakeScript).
import { spawn, spawnSync } from "child_process";
import fs from "fs";
import path from "path";
import { json } from "stream/consumers";

export interface FakeScript {
   /** Where the child records its request, environment and argv, before its first step. */
   record?: string;
   /** Where the child records its pid and its helper's, one per line. */
   pids?: string;
   ignoreTerm?: boolean;
   /** On SIGTERM the child leaves only after a moment, and writes this file as its last act. */
   left?: string;
   /** A `sleep` holding the child's stdout, in its process group or in a session of its own. */
   helper?: "group" | "session";
   /** `$OUT` in a step stands for `staging.dir/out`, `$STREAM` for the stream asked for, and `$AS_OF` for the run's `asOf` in whole seconds, where every plan ends. */
   steps: Array<
      | { emit: Record<string, unknown> }
      | { raw: string }
      | { stderr: string }
      | { copy: string; to: string }
      /** Puts a link where `to` is. */
      | { link: string; to: string }
      | { hardLink: string; to: string }
      | { fifo: string }
      /** A directory whose file no `rm -r` of this user removes. */
      | { locked: string }
      /** Waits until the host has claimed this file. */
      | { claimed: string }
      | { temporary: string }
      | { exit: number }
      | { hang: true }
   >;
}

const script: FakeScript = JSON.parse(fs.readFileSync(process.argv[2], "utf8"));
if (script.ignoreTerm) process.on("SIGTERM", () => undefined);
const { left } = script;
if (left) {
   process.on("SIGTERM", () =>
      setTimeout(() => {
         fs.writeFileSync(left, "");
         process.exit(0);
      }, 500),
   );
}
const helper =
   script.helper &&
   spawn("sleep", ["300"], {
      detached: script.helper === "session",
      stdio: ["ignore", "inherit", "ignore"],
   });
if (script.pids) {
   fs.writeFileSync(script.pids, `${process.pid}\n${helper?.pid ?? ""}\n`);
}

const request = (await json(process.stdin)) as {
   asOf: string;
   staging: { dir: string };
   streams: Array<{ name: string }>;
};
if (script.record) {
   fs.writeFileSync(
      script.record,
      JSON.stringify({ request, env: Bun.env, argv: process.argv }),
   );
}
const filled = (text: string) =>
   text
      .replaceAll("$OUT", path.join(request.staging.dir, "out"))
      .replaceAll("$STREAM", request.streams[0].name)
      .replaceAll("$AS_OF", request.asOf.replace(/\.\d+Z$/, "Z"));
const say = (text: string) =>
   new Promise<void>((resolve) => process.stdout.write(text, () => resolve()));

for (const step of script.steps) {
   if ("emit" in step) await say(`${filled(JSON.stringify(step.emit))}\n`);
   else if ("raw" in step) await say(step.raw);
   else if ("copy" in step) fs.copyFileSync(step.copy, filled(step.to));
   else if ("stderr" in step) fs.writeSync(2, step.stderr);
   else if ("link" in step) {
      const to = path.resolve(filled(step.to));
      fs.rmSync(to, { recursive: true, force: true });
      fs.symlinkSync(step.link, to);
   } else if ("locked" in step) {
      fs.mkdirSync(path.join(filled(step.locked), "in"), { recursive: true });
      fs.chmodSync(filled(step.locked), 0);
   } else if ("claimed" in step) {
      const file = filled(step.claimed);
      await new Promise<void>((resolve) => {
         const watcher = fs.watch(path.dirname(file), () => gone());
         const gone = () => {
            if (fs.existsSync(file)) return;
            watcher.close();
            resolve();
         };
         gone();
      });
   } else if ("fifo" in step) spawnSync("mkfifo", [filled(step.fifo)]);
   else if ("hardLink" in step) fs.linkSync(step.hardLink, filled(step.to));
   else if ("temporary" in step) {
      fs.writeFileSync(path.join(Bun.env.TMPDIR!, step.temporary), "");
   } else if ("exit" in step) process.exit(step.exit);
   else {
      setInterval(() => undefined, 1 << 30);
      await new Promise(() => undefined);
   }
}
process.exit(0);
