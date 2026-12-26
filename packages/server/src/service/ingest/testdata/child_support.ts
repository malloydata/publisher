// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Shared by the fixture children: one RunInput line in, NDJSON events out.
import fs from "fs";

interface Args {
   flags: Map<string, string>;
}

/** `--name=value` flags. */
export function parseArgs(argv: string[]): Args {
   const flags = new Map<string, string>();
   for (const arg of argv) {
      const match = /^--([a-z-]+)=(.*)$/.exec(arg);
      if (match) flags.set(match[1], match[2]);
   }
   return { flags };
}

export function trace(args: Args, line: string): void {
   const file = args.flags.get("trace");
   if (file) fs.appendFileSync(file, `${line}\n`);
}

/** Records pids, one per line, so a test can check they died. */
export function recordPids(args: Args, ...pids: number[]): void {
   const file = args.flags.get("pids");
   if (file) fs.appendFileSync(file, pids.map(String).join("\n") + "\n");
}

export interface Peer {
   readLine(): Promise<string>;
   write(text: string): void;
   /** Resolves when the peer sends EOF or closes. */
   closed: Promise<void>;
   end(): void;
}

/** A peer over this process's stdio. */
export function stdioPeer(): Peer {
   return peerOver(process.stdin, process.stdout);
}

function peerOver(
   input: NodeJS.ReadableStream,
   output: NodeJS.WritableStream,
): Peer {
   let buffer = "";
   const waiting: Array<(line: string) => void> = [];
   let ended = false;
   const closed = new Promise<void>((resolve) => {
      input.on("end", () => {
         ended = true;
         for (const resolveLine of waiting.splice(0)) resolveLine("");
         resolve();
      });
      input.on("close", () => resolve());
      input.on("error", () => resolve());
   });
   input.on("data", (chunk) => {
      buffer += chunk.toString();
      for (;;) {
         const newline = buffer.indexOf("\n");
         if (newline < 0 || waiting.length === 0) break;
         const line = buffer.slice(0, newline);
         buffer = buffer.slice(newline + 1);
         waiting.shift()!(line);
      }
   });
   return {
      readLine: () =>
         new Promise((resolve) => {
            const newline = buffer.indexOf("\n");
            if (newline >= 0) {
               const line = buffer.slice(0, newline);
               buffer = buffer.slice(newline + 1);
               resolve(line);
            } else if (ended) resolve("");
            else waiting.push(resolve);
         }),
      write: (text) => {
         output.write(text);
      },
      closed,
      end: () => output.end(),
   };
}

export const emit = (peer: Peer, event: Record<string, unknown>) =>
   peer.write(`${JSON.stringify(event)}\n`);

export const PROTOCOL = { type: "started", version: 3 };

/** The specs' `asOf`, where a plan that covers the pull ends. */
export const AS_OF = "2024-06-01T00:00:00Z";

/** The events of a stream pulled whole in one range, as `done` needs of every stream the run asked for. */
export const wholeStream = (stream: string) => {
   const range = {
      range: 0,
      from: null,
      to: AS_OF,
   };
   return [
      {
         type: "planned",
         stream,
         mode: "merge",
         cursor: "updated_at",
         key: ["id"],
         ranges: [range],
      },
      { type: "range_complete", stream, ...range, objects: [] },
   ];
};
