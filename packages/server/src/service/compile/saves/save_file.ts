// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One saved file: a line of JSON that says what follows, then the compressed
 * text of an object graph (object_graph.ts).
 *
 * The line holds the key the save was made for and a hash of the packed bytes,
 * so a file that was cut short, changed, or put under another name is found
 * out before anything in it is used. The format's number is in the file and
 * not in the key, so a later release can read older files.
 *
 * Two saves of one key can differ in the names Malloy draws at random (the
 * `QuerySource-…` and `internal://…` ones), and in their compressed size. So
 * never compare two saves to say whether they are the same.
 *
 * Packing is synchronous and slow: work for a worker. Unpacking takes tens of
 * milliseconds for a large model, so {@link unpackSaveInTurns} lets others run
 * between its steps. Its longest step is the parse of the whole text, which
 * cannot stop.
 */

import { constants, zstdCompressSync, zstdDecompressSync } from "zlib";
import { sha256Hex } from "../../address/digest";
import { yieldToEventLoop } from "../../core/event_loop_yield";
import {
   decodeObjectGraph,
   encodeObjectGraph,
   graphDifference,
} from "./object_graph";

/** Raised when this release writes files an older one cannot read. */
const SAVE_FORMAT = 1;

const NEWLINE = 0x0a;

/** Longer than any first line. */
export const FIRST_LINE_BYTES = 1024;

interface SaveHeader {
   format: number;
   key: string;
   /** Bytes of the text before compression. */
   rawBytes: number;
   packedBytes: number;
   /** The hash of the packed bytes. */
   sha256: string;
}

/** What a save holds, with the size of its text, which a memory limit counts. */
export interface Unpacked {
   value: unknown;
   rawBytes: number;
}

/**
 * `value` as the bytes of the save of `key`. They are read back and compared
 * first. Throws when `value` cannot be kept exactly.
 */
export function packSave(
   key: string,
   value: unknown,
): { bytes: Uint8Array; rawBytes: number } {
   const raw = Buffer.from(encodeObjectGraph(value), "utf8");
   // Level 1: the higher levels take longer and save little on this text.
   const packed = zstdCompressSync(raw, {
      params: { [constants.ZSTD_c_compressionLevel]: 1 },
   });
   const header: SaveHeader = {
      format: SAVE_FORMAT,
      key,
      rawBytes: raw.length,
      packedBytes: packed.length,
      sha256: sha256Hex(packed),
   };
   const bytes = Buffer.concat([
      Buffer.from(`${JSON.stringify(header)}\n`, "utf8"),
      packed,
   ]);
   const difference = graphDifference(value, unpackSave(key, bytes).value);
   if (difference !== undefined) {
      throw new Error(
         `A save does not read back as it was given: ${difference}.`,
      );
   }
   return { bytes, rawBytes: raw.length };
}

/**
 * The first line of a save of `key`, and where its content starts. Throws,
 * saying why, when this release cannot use it.
 */
function readHeader(
   key: string,
   start: Uint8Array,
): { header: Partial<SaveHeader>; contentAt: number } {
   const end = start.subarray(0, FIRST_LINE_BYTES).indexOf(NEWLINE);
   if (end < 0) throw new Error("it has no header");
   const header = JSON.parse(
      Buffer.from(start.subarray(0, end)).toString("utf8"),
   ) as Partial<SaveHeader> | null;
   if (header?.format !== SAVE_FORMAT) {
      throw new Error(`its format is ${header?.format}, not ${SAVE_FORMAT}`);
   }
   if (header.key !== key) throw new Error("it was saved for another key");
   return { header, contentAt: end + 1 };
}

/**
 * Whether a file of `fileBytes` that starts with `start` is a whole save of
 * `key` that this release reads. A changed byte in the content is not seen:
 * {@link unpackSave} finds it.
 */
export function looksWhole(
   key: string,
   start: Uint8Array,
   fileBytes: number,
): boolean {
   try {
      const { header, contentAt } = readHeader(key, start);
      return contentAt + (header.packedBytes ?? NaN) === fileBytes;
   } catch {
      // Any fault here is one that unpackSave names when the file is read.
      return false;
   }
}

/**
 * What is saved in `bytes`, a whole file. Throws, saying why, when they are
 * not a sound save of `key`.
 */
export function unpackSave(key: string, bytes: Uint8Array): Unpacked {
   const steps = unpacking(key, bytes);
   for (;;) {
      const step = steps.next();
      if (step.done) return step.value;
   }
}

/** {@link unpackSave}, with a turn of the event loop after each step. */
export async function unpackSaveInTurns(
   key: string,
   bytes: Uint8Array,
): Promise<Unpacked> {
   const steps = unpacking(key, bytes);
   for (;;) {
      const step = steps.next();
      if (step.done) return step.value;
      await yieldToEventLoop();
   }
}

/** Stops after each step that takes time. */
function* unpacking(key: string, bytes: Uint8Array): Generator<void, Unpacked> {
   const { header, contentAt } = readHeader(key, bytes);
   const packed = bytes.subarray(contentAt);
   if (
      packed.length !== header.packedBytes ||
      sha256Hex(packed) !== header.sha256
   ) {
      throw new Error("its content is not what was written");
   }
   yield;
   const raw = zstdDecompressSync(packed);
   if (raw.length !== header.rawBytes) {
      throw new Error("its size is not the one it states");
   }
   yield;
   const text = raw.toString("utf8");
   yield;
   const table: unknown = JSON.parse(text);
   yield;
   return { value: yield* decodeObjectGraph(table), rawBytes: raw.length };
}
