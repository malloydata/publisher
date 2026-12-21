// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Plans a stream, then exits before its range completes and without done.
import { CODE_VERSION, emit, PROTOCOL, stdioPeer } from "./child_support";

const peer = stdioPeer();
emit(peer, PROTOCOL);
const input = JSON.parse(await peer.readLine());
emit(peer, {
   type: "planned",
   stream: input.streams[0].name,
   codeVersion: CODE_VERSION,
   mode: "replace",
   cursor: null,
   key: null,
   ranges: [
      { range: 0, from: "2024-01-01T00:00:00Z", to: "2024-01-02T00:00:00Z" },
   ],
});
process.exit(3);
