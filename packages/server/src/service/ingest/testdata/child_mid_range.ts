// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Plans a stream, then exits before its range completes and without done.
import { AS_OF, emit, PROTOCOL, stdioPeer } from "./child_support";

const peer = stdioPeer();
emit(peer, PROTOCOL);
const input = JSON.parse(await peer.readLine());
emit(peer, {
   type: "planned",
   stream: input.streams[0].name,
   mode: "replace",
   cursor: null,
   key: null,
   ranges: [{ range: 0, from: null, to: AS_OF }],
});
process.exit(3);
