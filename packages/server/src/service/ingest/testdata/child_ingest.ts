// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A child that stages what a scenario file says, for a host's build specs: it plans and completes each stream's ranges as the scenario lists them, copying the Parquet files the spec wrote into the run's staging directory.
//   bun child_ingest.ts --scenario=file [--inputs=file] [--counter=file]
// `--scenario` is `{invocations: Invocation[]}`, the run's (counted in `--counter`) picking its entry; `--inputs` appends each RunInput line the child read.
import fs from "fs";
import path from "path";
import {
   CODE_VERSION,
   emit,
   parseArgs,
   PROTOCOL,
   stdioPeer,
   type Peer,
} from "./child_support";

interface RangeScenario {
   /** Parquet files to stage, copied into staging. */
   files?: string[];
   /** Stage a symbolic link to this path in place of the files. */
   symlinkTo?: string;
   /** Bytes of a file the child stages and never lists. */
   unlistedBytes?: number;
   /** Bytes dlt's own working files hold, in the run's `dlt/` directory. */
   dltBytes?: number;
   /** Grow the first staged file to this many bytes without writing them: a sparse object. */
   sparseTo?: number;
   /** Empty directories the child makes in staging. */
   unlistedDirs?: number;
   /** A chain of this many directories the child makes in staging, deeper than the host removes. */
   deepDirs?: number;
   /** Empty files the child makes in staging. */
   unlistedFiles?: number;
   /** Wait this long before staging the range, so the host has handled the ranges before it. */
   delayMs?: number;
   /** Fail the stream here with this child code. */
   fail?: string;
   from?: string | number;
   to?: string | number;
}

interface StreamScenario {
   /** Fail the stream before it is planned. */
   failPlan?: string;
   planned?: {
      mode: "merge" | "replace";
      cursor: string | null;
      key: string[] | null;
      ranges: Array<{
         range: number;
         from: string | number;
         to: string | number;
      }>;
   };
   ranges?: RangeScenario[];
   /** Plan under this stream name instead of the declared one. */
   plannedAs?: string;
}

interface Invocation {
   streams: Record<string, StreamScenario>;
   /** End with `failed` and this code in place of `done`. */
   failWith?: string;
   /** Exit after the streams without a terminal event. */
   vanish?: boolean;
   /** SIGKILL itself after the streams, once what it wrote has been flushed: a process that dies, not one that exits. */
   kill?: boolean;
}

const args = parseArgs(process.argv.slice(2));

function invocationIndex(): number {
   const file = args.flags.get("counter");
   if (!file) return 0;
   const seen = fs.existsSync(file) ? Number(fs.readFileSync(file, "utf8")) : 0;
   fs.writeFileSync(file, String(seen + 1));
   return seen;
}

async function run(peer: Peer): Promise<void> {
   emit(peer, PROTOCOL);
   const line = await peer.readLine();
   const input = JSON.parse(line);
   const inputs = args.flags.get("inputs");
   if (inputs) fs.appendFileSync(inputs, `${line}\n`);
   const seen = args.flags.get("staging-log");
   if (seen) {
      fs.appendFileSync(
         seen,
         `${JSON.stringify({ dir: input.staging.dir, entries: fs.readdirSync(input.staging.dir) })}\n`,
      );
   }
   const scenario = JSON.parse(
      fs.readFileSync(args.flags.get("scenario")!, "utf8"),
   ) as { invocations: Invocation[] };
   const mine = scenario.invocations[invocationIndex()] ?? { streams: {} };
   // The host makes `out/` (what it collects) and `dlt/` (the child's own files) in staging.dir.
   const out = path.join(input.staging.dir, "out");
   for (const stream of input.streams) {
      const plan = mine.streams[stream.name];
      if (!plan) continue;
      if (plan.failPlan) {
         emit(peer, {
            type: "stream_failed",
            stream: stream.name,
            range: null,
            code: plan.failPlan,
         });
         continue;
      }
      // "$ASOF" is the run's own start, which a spec cannot know ahead.
      const at = (bound: string | number | undefined) =>
         bound === "$ASOF" ? input.asOf : bound;
      const ranges = plan.planned!.ranges.map((r) => ({
         ...r,
         from: at(r.from)!,
         to: at(r.to)!,
      }));
      emit(peer, {
         type: "planned",
         stream: plan.plannedAs ?? stream.name,
         codeVersion: CODE_VERSION,
         ...plan.planned,
         ranges,
      });
      if (input.planOnly) continue;
      for (const [index, range] of (plan.ranges ?? []).entries()) {
         if (range.delayMs) {
            await new Promise((resolve) => setTimeout(resolve, range.delayMs));
         }
         if (range.fail) {
            emit(peer, {
               type: "stream_failed",
               stream: stream.name,
               range: index,
               code: range.fail,
            });
            break;
         }
         const objects = (range.files ?? []).map((file, k) => {
            const staged = path.join(
               out,
               `${stream.name}-${index}-${k}.parquet`,
            );
            fs.copyFileSync(file, staged);
            if (k === 0 && range.sparseTo)
               fs.truncateSync(staged, range.sparseTo);
            return {
               path: staged,
               rows: 0,
               bytes: fs.statSync(staged).size,
            };
         });
         if (range.symlinkTo) {
            const staged = path.join(out, `${stream.name}-link.parquet`);
            fs.symlinkSync(range.symlinkTo, staged);
            objects.push({ path: staged, rows: 0, bytes: 0 });
         }
         for (let d = 0; d < (range.unlistedDirs ?? 0); d++) {
            fs.mkdirSync(path.join(out, `empty-${index}-${d}`));
         }
         if (range.deepDirs) {
            let at = out;
            for (let d = 0; d < range.deepDirs; d++) {
               at = path.join(at, `d${d}`);
               fs.mkdirSync(at);
            }
         }
         if (range.unlistedFiles) {
            const files = path.join(out, `files-${index}`);
            fs.mkdirSync(files);
            for (let f = 0; f < range.unlistedFiles; f++) {
               fs.closeSync(fs.openSync(path.join(files, String(f)), "w"));
            }
         }
         if (range.dltBytes) {
            fs.writeFileSync(
               path.join(input.staging.dir, "dlt", `junk-${index}`),
               Buffer.alloc(range.dltBytes, 1),
            );
         }
         if (range.unlistedBytes) {
            fs.writeFileSync(
               path.join(out, `${stream.name}-junk-${index}`),
               Buffer.alloc(range.unlistedBytes, 1),
            );
         }
         emit(peer, {
            type: "range_complete",
            stream: stream.name,
            range: index,
            from: at(range.from) ?? ranges[index].from,
            to: at(range.to) ?? ranges[index].to,
            objects,
         });
      }
   }
   if (mine.vanish) process.exit(0);
   if (mine.kill) {
      await new Promise((resolve) => process.stdout.write("", resolve));
      process.kill(process.pid, "SIGKILL");
      // The signal is asynchronous to this thread: never reach `done`.
      await new Promise(() => undefined);
   }
   if (mine.failWith)
      emit(peer, { type: "finished", outcome: "failed", code: mine.failWith });
   else emit(peer, { type: "finished", outcome: "done" });
   peer.end();
}

void run(stdioPeer()).then(() => process.exit(0));
