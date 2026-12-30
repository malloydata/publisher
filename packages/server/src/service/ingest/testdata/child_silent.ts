// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Never sends a protocol line, and leaves only when it is signalled.
import { parseArgs, recordPids, stdioPeer } from "./child_support";

const args = parseArgs(process.argv.slice(2));
recordPids(args, process.pid);
const peer = stdioPeer();
void peer.readLine();
setInterval(() => undefined, 1 << 30);
