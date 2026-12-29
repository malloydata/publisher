// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Stands in for the relay with the child behind it: what stages is in a session of its own, so killing this process does not end it. It then gives the host a reason to end it (`--wrong`); on SIGTERM it says more, ends the writer, and leaves after it.
//   bun child_behind_relay.ts --wrong=file|line|event|json|first|version|none
import { spawn } from "child_process";
import fs from "fs";
import path from "path";
import { AS_OF, emit, PROTOCOL, stdioPeer } from "./child_support";

/** The writer: a directory no host can empty while it runs, given up a moment after its relay is done with it or gone. */
function write(dir: string): void {
   fs.mkdirSync(dir);
   fs.writeFileSync(path.join(dir, "part"), "rows");
   fs.chmodSync(dir, 0o555);
   process.stdout.write("ready\n");
   process.stdin.resume().on("end", () =>
      setTimeout(() => {
         fs.chmodSync(dir, 0o755);
         fs.rmSync(dir, { recursive: true });
         process.exit(0);
      }, 100),
   );
}

async function relay(wrong: string): Promise<void> {
   const peer = stdioPeer();
   const input = JSON.parse(await peer.readLine());
   const stream: string = input.streams[0].name;
   const { dir } = input.staging;
   const writer = spawn(
      process.execPath,
      [process.argv[1], path.join(dir, "dlt", "held")],
      { detached: true, stdio: ["pipe", "pipe", "ignore"] },
   );
   await new Promise((resolve) => writer.stdout.once("data", resolve));
   const days = ["2024-01-01T00:00:00Z", "2024-01-02T00:00:00Z", AS_OF];
   const range = (at: number) => ({
      range: at,
      from: at ? days[at] : null,
      to: days[at + 1],
   });
   const complete = (at: number, file: string) =>
      emit(peer, {
         type: "range_complete",
         stream,
         ...range(at),
         objects: [{ path: file, rows: 1, bytes: 1 }],
      });
   process.on("SIGTERM", () => {
      // More than the pipe holds and a line may be, so it is only taken by a host that goes on reading and reads no meaning in it. `none` says only what a host still listening would act on.
      if (wrong !== "none") peer.write(`${"x".repeat(2 << 20)}\n`);
      const good = path.join(dir, "out", "b.parquet");
      fs.writeFileSync(good, "rows");
      complete(wrong === "none" ? 0 : 1, good);
      emit(peer, { type: "finished", outcome: "failed", code: "source-error" });
      writer.on("exit", () => process.stdout.write("", () => process.exit(0)));
      writer.stdin.end();
   });
   if (wrong === "version") emit(peer, { ...PROTOCOL, version: 0 });
   else if (wrong !== "first") emit(peer, PROTOCOL);
   emit(peer, {
      type: "planned",
      stream,
      mode: "merge",
      cursor: "updated_at",
      key: ["id"],
      ranges: [range(0), range(1)],
   });
   if (wrong === "file") complete(0, path.join(dir, "stray"));
   if (wrong === "line") peer.write(`${"x".repeat(2 << 20)}\n`);
   if (wrong === "event") emit(peer, PROTOCOL);
   if (wrong === "json") peer.write("{\n");
}

const [, wrong] = process.argv[2].split("--wrong=");
if (wrong) void relay(wrong);
else write(process.argv[2]);
