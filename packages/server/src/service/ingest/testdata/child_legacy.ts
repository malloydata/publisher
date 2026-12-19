// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A protocol 1 child, from before secrets went by name: it takes `secrets` as values, so a name it is sent is a credential the source rejects.
import { emit, stdioPeer } from "./child_support";

const peer = stdioPeer();
emit(peer, { event: "protocol", version: 1 });
const input = JSON.parse(await peer.readLine());
const [secret] = Object.values<string>(input.secrets ?? {});
emit(peer, {
   event: "failed",
   code: secret === "SEKRET-VALUE" ? "source-error" : "credential-rejected",
});
process.exit(0);
