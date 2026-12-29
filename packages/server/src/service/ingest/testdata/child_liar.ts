// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Breaks the protocol in the way its first argument names, then exits.
import { AS_OF, emit, PROTOCOL, stdioPeer, wholeStream } from "./child_support";

const mode = process.argv[2];
const peer = stdioPeer();

const planned = (stream: string, extra: Record<string, unknown> = {}) => ({
   type: "planned",
   stream,
   mode: "merge",
   cursor: "updated_at",
   key: ["id"],
   ranges: [{ range: 0, from: null, to: AS_OF }],
   ...extra,
});

const input = JSON.parse((await peer.readLine()) || "{}");
const stream: string = input.streams?.[0]?.name ?? "orders";
/** The stream asked for at `at`, or the first. */
const streamAt = (at: number): string => input.streams?.[at]?.name ?? stream;
const script: Record<string, () => void> = {
   "wrong-protocol": () => emit(peer, { type: "started", version: 1 }),
   "no-protocol": () => emit(peer, planned(stream)),
   "bad-json-first": () => peer.write("not json\n"),
   "bad-json": () => {
      emit(peer, PROTOCOL);
      peer.write("{nope\n");
      emit(peer, { type: "finished", outcome: "done" });
   },
   "no-type": () => {
      emit(peer, PROTOCOL);
      emit(peer, { stream: "orders" });
      emit(peer, { type: "finished", outcome: "done" });
   },
   "unknown-event": () => {
      emit(peer, PROTOCOL);
      emit(peer, { type: "heartbeat" });
      emit(peer, { type: "finished", outcome: "done" });
   },
   "bad-code": () => {
      emit(peer, PROTOCOL);
      emit(peer, {
         type: "stream_failed",
         stream,
         range: 0,
         code: "no spaces; allowed",
         detail: "free text leaks a row",
      });
      emit(peer, { type: "finished", outcome: "done" });
   },
   "bad-code-failed": () => {
      emit(peer, PROTOCOL);
      emit(peer, {
         type: "finished",
         outcome: "failed",
         code: "1starts-with-digit",
      });
   },
   "undeclared-cursor": () => {
      emit(peer, PROTOCOL);
      emit(peer, planned(stream, { cursor: "not_a_column" }));
      emit(peer, { type: "finished", outcome: "done" });
   },
   "undeclared-key": () => {
      emit(peer, PROTOCOL);
      emit(peer, planned(stream, { key: ["id", "not_a_column"] }));
      emit(peer, { type: "finished", outcome: "done" });
   },
   "unknown-stream": () => {
      emit(peer, PROTOCOL);
      emit(peer, planned("no_such_stream"));
      emit(peer, { type: "finished", outcome: "done" });
   },
   "extra-fields": () => {
      emit(peer, { ...PROTOCOL, build: "x" });
      emit(peer, planned(stream, { surprise: 1 }));
      emit(peer, { ...wholeStream(stream)[1], surprise: 1 });
      emit(peer, { type: "finished", outcome: "done", surprise: 2 });
   },
   "mapped-codes": () => {
      emit(peer, PROTOCOL);
      emit(peer, {
         type: "stream_failed",
         stream: streamAt(0),
         range: 1,
         code: "credential-rejected",
         detail: "row 7: alice@example.com",
      });
      emit(peer, {
         type: "stream_failed",
         stream: streamAt(1),
         range: null,
         code: "something-new",
         detail: "free text",
      });
      emit(peer, {
         type: "stream_failed",
         stream: streamAt(2),
         range: null,
         code: "type-mismatch",
         detail: "row 9: bob@example.com",
      });
      emit(peer, {
         type: "finished",
         outcome: "failed",
         code: "stream-unknown",
         detail: "secret-value in here",
      });
   },
   // The secret the host set in this child's environment, which a source's own code can read and print, in a field the grammar accepts.
   "secret-in-field": () => {
      const secret = Bun.env[Object.values<string>(input.secrets)[0]]!;
      emit(peer, PROTOCOL);
      emit(peer, planned(stream));
      emit(peer, {
         type: "range_complete",
         stream,
         range: 0,
         from: null,
         to: AS_OF,
         objects: [{ path: `/s/${secret}.parquet`, rows: 1, bytes: 1 }],
      });
      emit(peer, { type: "finished", outcome: "done" });
   },
   // Free text outside `detail` is refused, whatever event carries it.
   "message-on-stream-failed": () => {
      emit(peer, PROTOCOL);
      emit(peer, {
         type: "stream_failed",
         stream,
         range: null,
         code: "source-error",
         message: "row 3: alice@example.com",
      });
      emit(peer, { type: "finished", outcome: "done" });
   },
   "message-on-finished": () => {
      emit(peer, PROTOCOL);
      emit(peer, {
         type: "finished",
         outcome: "failed",
         code: "source-error",
         message: "alice@example.com",
      });
   },
   "message-on-planned": () => {
      emit(peer, PROTOCOL);
      emit(peer, planned(stream, { message: "alice@example.com" }));
      emit(peer, { type: "finished", outcome: "done" });
   },
   "no-final-newline": () => {
      emit(peer, PROTOCOL);
      peer.write(JSON.stringify({ type: "finished", outcome: "done" }));
   },
   "after-done": () => {
      emit(peer, PROTOCOL);
      for (const event of wholeStream(stream)) emit(peer, event);
      emit(peer, { type: "finished", outcome: "done" });
      emit(peer, { type: "progress" });
      emit(peer, { type: "heartbeat" });
   },
};
(script[mode] ?? (() => undefined))();
process.exit(0);
