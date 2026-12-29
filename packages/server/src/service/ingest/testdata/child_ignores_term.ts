// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Sends its protocol line, then ignores SIGTERM; a helper in its process group does too.
//   bun child_ignores_term.ts --pids=file
import { spawn } from "child_process";
import {
   emit,
   parseArgs,
   PROTOCOL,
   recordPids,
   stdioPeer,
} from "./child_support";

const args = parseArgs(process.argv.slice(2));
// An ignored signal stays ignored across `exec`.
const helper = spawn("sh", ["-c", "trap '' TERM; exec sleep 300"], {
   stdio: "ignore",
});
recordPids(args, process.pid, helper.pid!);
process.on("SIGTERM", () => undefined);
const peer = stdioPeer();
emit(peer, PROTOCOL);
setInterval(() => undefined, 1 << 30);
