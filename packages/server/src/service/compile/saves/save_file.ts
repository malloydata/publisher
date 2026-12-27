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
 * Packing and unpacking are synchronous, and take tens of milliseconds for a
 * large model: work for a worker, not for the main thread.
 */

import { constants, zstdCompressSync, zstdDecompressSync } from "zlib";
import { sha256Hex } from "../../address/digest";
import {
   decodeObjectGraph,
   encodeObjectGraph,
   graphDifference,
} from "./object_graph";

/** Raised when this release writes files an older one cannot read. */
const SAVE_FORMAT = 1;

const NEWLINE = 0x0a;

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
 * What is saved in `bytes`, a whole file. Throws, saying why, when they are
 * not a sound save of `key`.
 */
export function unpackSave(key: string, bytes: Uint8Array): Unpacked {
   const end = bytes.indexOf(NEWLINE);
   if (end < 0) throw new Error("it has no header");
   const header = JSON.parse(
      Buffer.from(bytes.subarray(0, end)).toString("utf8"),
   ) as Partial<SaveHeader> | null;
   if (header?.format !== SAVE_FORMAT) {
      throw new Error(`its format is ${header?.format}, not ${SAVE_FORMAT}`);
   }
   if (header.key !== key) throw new Error("it was saved for another key");
   const packed = bytes.subarray(end + 1);
   if (
      packed.length !== header.packedBytes ||
      sha256Hex(packed) !== header.sha256
   ) {
      throw new Error("its content is not what was written");
   }
   const raw = zstdDecompressSync(packed);
   if (raw.length !== header.rawBytes) {
      throw new Error("its size is not the one it states");
   }
   return {
      value: decodeObjectGraph(raw.toString("utf8")),
      rawBytes: raw.length,
   };
}
