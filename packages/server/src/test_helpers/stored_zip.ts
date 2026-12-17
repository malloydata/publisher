// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { crc32, deflateRawSync } from "zlib";

export interface StoredZipEntry {
   name: string;
   content?: string;
   /** The entry's unix mode, as an archiver writes a symbolic link (`0o120777`). */
   mode?: number;
   /** Written as a DOS tool marks a directory: made by DOS (0), attribute 0x10, no unix mode. */
   dosDirectory?: boolean;
}

/** A zip of `entries`, each stored without compression, for tests that need an archive of a chosen shape. */
export function storedZip(entries: StoredZipEntry[]): Buffer {
   const locals: Buffer[] = [];
   const centrals: Buffer[] = [];
   let offset = 0;
   for (const { name, content = "", mode, dosDirectory } of entries) {
      const fileName = Buffer.from(name);
      const data = Buffer.from(content);
      const local = Buffer.alloc(30);
      local.writeUInt32LE(0x04034b50, 0);
      local.writeUInt16LE(20, 4);
      local.writeUInt32LE(crc32(data), 14);
      local.writeUInt32LE(data.length, 18);
      local.writeUInt32LE(data.length, 22);
      local.writeUInt16LE(fileName.length, 26);
      const central = Buffer.alloc(46);
      central.writeUInt32LE(0x02014b50, 0);
      central.writeUInt16LE(dosDirectory ? 0x001e : 0x031e, 4);
      central.writeUInt16LE(20, 6);
      central.writeUInt32LE(crc32(data), 16);
      central.writeUInt32LE(data.length, 20);
      central.writeUInt32LE(data.length, 24);
      central.writeUInt16LE(fileName.length, 28);
      central.writeUInt32LE(
         dosDirectory ? 0x10 : ((mode ?? 0o100644) << 16) >>> 0,
         38,
      );
      central.writeUInt32LE(offset, 42);
      locals.push(local, fileName, data);
      centrals.push(central, fileName);
      offset += local.length + fileName.length + data.length;
   }
   const directory = Buffer.concat(centrals);
   const end = Buffer.alloc(22);
   end.writeUInt32LE(0x06054b50, 0);
   end.writeUInt16LE(entries.length, 8);
   end.writeUInt16LE(entries.length, 10);
   end.writeUInt32LE(directory.length, 12);
   end.writeUInt32LE(offset, 16);
   return Buffer.concat([...locals, directory, end]);
}

/**
 * A zip of one method-8 entry `a` whose compressed bytes are `compressed`, and
 * whose headers declare `declared` bytes and a `crc`: the shape of an entry a
 * truncated or corrupt deflate stream sits in.
 */
export function deflatedZip(
   compressed: Buffer,
   declared: number,
   crc = 0,
): Buffer {
   const name = Buffer.from("a");
   const local = Buffer.alloc(30);
   local.writeUInt32LE(0x04034b50, 0);
   local.writeUInt16LE(20, 4);
   local.writeUInt16LE(8, 8);
   local.writeUInt32LE(crc, 14);
   local.writeUInt32LE(compressed.length, 18);
   local.writeUInt32LE(declared, 22);
   local.writeUInt16LE(1, 26);
   const central = Buffer.alloc(46);
   central.writeUInt32LE(0x02014b50, 0);
   central.writeUInt16LE(20, 4);
   central.writeUInt16LE(20, 6);
   central.writeUInt16LE(8, 10);
   central.writeUInt32LE(crc, 16);
   central.writeUInt32LE(compressed.length, 20);
   central.writeUInt32LE(declared, 24);
   central.writeUInt16LE(1, 28);
   central.writeUInt32LE((0o100644 << 16) >>> 0, 38);
   const directory = Buffer.concat([central, name]);
   const end = Buffer.alloc(22);
   end.writeUInt32LE(0x06054b50, 0);
   end.writeUInt16LE(1, 8);
   end.writeUInt16LE(1, 10);
   end.writeUInt32LE(directory.length, 12);
   end.writeUInt32LE(31 + compressed.length, 16);
   return Buffer.concat([local, name, compressed, directory, end]);
}

/**
 * A zip of one deflated entry `a` holding `real` bytes that declares
 * `declared`, in both its headers: an entry that lies about its size.
 */
export function misdeclaredZip(real: number, declared: number): Buffer {
   const data = Buffer.alloc(real, 0x61);
   return deflatedZip(deflateRawSync(data), declared, crc32(data));
}
