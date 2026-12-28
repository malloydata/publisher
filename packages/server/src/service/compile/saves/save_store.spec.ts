// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { failFlushOf, recordFlushes } from "../../../test_helpers/flushes";
import { sha256Hex } from "../../address/digest";
import { NotEncodableError } from "./object_graph";
import { SaveStore } from "./save_store";

const KEY = sha256Hex("a model");
const OTHER = sha256Hex("another model");

const note = { text: "#(authorize) $role = 'admin'" };
const MODEL = { name: "m", sources: [{ notes: [note] }, { notes: [note] }] };

describe("the store of saves", () => {
   let root: string;
   let folder: string;
   let store: SaveStore;

   beforeEach(() => {
      root = fs.mkdtempSync(path.join(os.tmpdir(), "saves-"));
      folder = path.join(root, ".compiled");
      store = new SaveStore(folder);
   });
   afterEach(() => fs.rmSync(root, { recursive: true, force: true }));

   const fileOf = (key: string) => path.join(folder, key);
   const expectDamaged = async (why: string | RegExp) => {
      const read = await store.get(KEY);
      if (read.found || read.reason !== "damaged")
         throw new Error("not damaged");
      expect(read.error.message).toMatch(why);
   };
   /** Rewrite the first line of the save, leaving its content as it is. */
   const changeHeader = (change: Record<string, unknown>) => {
      const bytes = fs.readFileSync(fileOf(KEY));
      const end = bytes.indexOf(0x0a);
      const header = JSON.parse(bytes.subarray(0, end).toString()) as object;
      fs.writeFileSync(
         fileOf(KEY),
         Buffer.concat([
            Buffer.from(JSON.stringify({ ...header, ...change })),
            bytes.subarray(end),
         ]),
      );
   };

   it("gives back what was put, shared objects still shared", async () => {
      const { rawBytes, fileBytes } = await store.put(KEY, MODEL);
      expect(fs.readdirSync(folder)).toEqual([KEY]);
      expect(fs.statSync(fileOf(KEY)).size).toBe(fileBytes);

      const read = await store.get(KEY);
      if (!read.found) throw new Error(read.reason);
      expect(read.rawBytes).toBe(rawBytes);
      const { sources } = read.value as typeof MODEL;
      expect(read.value).toEqual(MODEL);
      expect(sources[0]!.notes[0]).toBe(sources[1]!.notes[0]!);
   });

   it("says a save is missing, from a folder that is not there too", async () => {
      expect(await store.get(KEY)).toEqual({ found: false, reason: "missing" });
      await store.put(OTHER, MODEL);
      expect(await store.get(KEY)).toEqual({ found: false, reason: "missing" });
   });

   it("flushes the file before the rename", async () => {
      const steps: string[] = [];
      const flushes = recordFlushes((target) => {
         if (target.endsWith(".tmp")) steps.push(`flush ${target}`);
      });
      const rename = fs.promises.rename;
      const renames = spyOn(fs.promises, "rename").mockImplementation(
         async (from, to) => {
            steps.push(`rename ${String(from)}`);
            return rename(from, to);
         },
      );
      try {
         await store.put(KEY, MODEL);
      } finally {
         renames.mockRestore();
         flushes.mockRestore();
      }
      const temporary = steps[0]!.slice("flush ".length);
      expect(path.dirname(temporary)).toBe(folder);
      expect(steps).toEqual([`flush ${temporary}`, `rename ${temporary}`]);
   });

   it("puts a save in place of a damaged one", async () => {
      await store.put(KEY, MODEL);
      fs.writeFileSync(fileOf(KEY), "x");
      await store.put(KEY, MODEL);
      expect((await store.get(KEY)).found).toBe(true);
   });

   it("finds a file that was cut short, changed or misplaced", async () => {
      await store.put(KEY, MODEL);
      const whole = fs.readFileSync(fileOf(KEY));

      fs.writeFileSync(fileOf(KEY), whole.subarray(0, 20));
      await expectDamaged("no header");
      fs.writeFileSync(fileOf(KEY), "not json\n");
      await expectDamaged(/JSON/);
      fs.writeFileSync(fileOf(KEY), "null\n");
      await expectDamaged("format");
      fs.writeFileSync(fileOf(KEY), whole.subarray(0, -1));
      await expectDamaged("not what was written");
      const changed = Buffer.from(whole);
      changed[changed.length - 1]! ^= 1;
      fs.writeFileSync(fileOf(KEY), changed);
      await expectDamaged("not what was written");
      await store.put(OTHER, MODEL);
      fs.copyFileSync(fileOf(OTHER), fileOf(KEY));
      await expectDamaged("another key");
   });

   it("finds a header that does not fit the content", async () => {
      for (const [change, why] of [
         [{ format: 2 }, "format is 2"],
         [{ rawBytes: 1 }, "size"],
         [{ packedBytes: 1 }, "not what was written"],
         [{ sha256: KEY }, "not what was written"],
         [{ sha256: undefined }, "not what was written"],
      ] as const) {
         await store.put(KEY, MODEL);
         changeHeader(change);
         await expectDamaged(why);
      }
   });

   it("writes nothing for a value it cannot keep exactly", async () => {
      await expect(store.put(KEY, { at: new Date(0) })).rejects.toThrow(
         NotEncodableError,
      );
      expect(await store.get(KEY)).toEqual({ found: false, reason: "missing" });
   });

   it("says a failed read is one, and not that the save is damaged", async () => {
      await store.put(KEY, MODEL);
      const error = Object.assign(new Error("too many"), { code: "EMFILE" });
      const reads = spyOn(fs.promises, "readFile").mockRejectedValueOnce(error);
      try {
         expect(await store.get(KEY)).toEqual({
            found: false,
            reason: "unreadable",
            error,
         });
      } finally {
         reads.mockRestore();
      }
      expect((await store.get(KEY)).found).toBe(true);
   });

   it("keeps the old save when the disk is full at the write or the flush", async () => {
      await store.put(KEY, MODEL);
      const before = fs.readFileSync(fileOf(KEY));
      const flushes = failFlushOf((file) => file.endsWith(".tmp"), "ENOSPC");
      try {
         await expect(store.put(KEY, "other")).rejects.toMatchObject({
            code: "ENOSPC",
         });
      } finally {
         flushes.mockRestore();
      }
      const open = fs.promises.open;
      const opens = spyOn(fs.promises, "open").mockImplementation(
         async (file, flags) => {
            const handle = await open(file, flags);
            handle.writeFile = async () => {
               await handle.write("half");
               throw Object.assign(new Error("full"), { code: "ENOSPC" });
            };
            return handle;
         },
      );
      try {
         await expect(store.put(KEY, "other")).rejects.toMatchObject({
            code: "ENOSPC",
         });
      } finally {
         opens.mockRestore();
      }
      expect(fs.readdirSync(folder)).toEqual([KEY]);
      expect(fs.readFileSync(fileOf(KEY))).toEqual(before);
   });

   it("keeps one whole save when two puts of a key run at once", async () => {
      const values = Array.from({ length: 8 }, (_, i) => ({ i, MODEL }));
      await Promise.all(values.map((value) => store.put(KEY, value)));
      const read = await store.get(KEY);
      if (!read.found) throw new Error(read.reason);
      expect(values).toContainEqual(read.value as (typeof values)[number]);
      expect(fs.readdirSync(folder)).toEqual([KEY]);
   });

   it("fails with the disk's own error, and leaves no file behind", async () => {
      const full = spyOn(fs.promises, "rename").mockRejectedValue(
         Object.assign(new Error("full"), { code: "ENOSPC" }),
      );
      try {
         await expect(store.put(KEY, MODEL)).rejects.toMatchObject({
            code: "ENOSPC",
         });
         expect(full).toHaveBeenCalledTimes(1);
      } finally {
         full.mockRestore();
      }
      expect(fs.readdirSync(folder)).toEqual([]);
   });

   it("tries again while another process holds the file", async () => {
      const busy = Object.assign(new Error("held"), { code: "EPERM" });
      const renames = spyOn(fs.promises, "rename")
         .mockRejectedValueOnce(busy)
         .mockRejectedValueOnce(busy);
      const reads = spyOn(fs.promises, "readFile").mockRejectedValueOnce(busy);
      try {
         await store.put(KEY, MODEL);
         expect(renames).toHaveBeenCalledTimes(3);
         expect((await store.get(KEY)).found).toBe(true);
         expect(reads).toHaveBeenCalledTimes(2);

         renames.mockClear();
         renames.mockRejectedValue(busy);
         await expect(store.put(KEY, MODEL)).rejects.toBe(busy);
         expect(renames).toHaveBeenCalledTimes(5);
      } finally {
         reads.mockRestore();
         renames.mockRestore();
      }
      expect(fs.readdirSync(folder)).toEqual([KEY]);
   });

   it("has a save that this release can use, by its first line and size", async () => {
      expect(await store.has(KEY)).toBe(false);
      await store.put(KEY, MODEL);
      expect(await store.has(KEY)).toBe(true);
      const whole = fs.readFileSync(fileOf(KEY));

      changeHeader({ format: 2 });
      expect(await store.has(KEY)).toBe(false);
      changeHeader({ format: 1, key: OTHER });
      expect(await store.has(KEY)).toBe(false);
      changeHeader({ key: KEY, packedBytes: undefined });
      expect(await store.has(KEY)).toBe(false);
      for (const bytes of [
         whole.subarray(0, -1),
         whole.subarray(0, 20),
         Buffer.concat([whole, Buffer.from("x")]),
         Buffer.alloc(0),
         Buffer.from("null\n"),
      ]) {
         fs.writeFileSync(fileOf(KEY), bytes);
         expect(await store.has(KEY)).toBe(false);
      }
      fs.writeFileSync(fileOf(KEY), whole);
      expect(await store.has(KEY)).toBe(true);
   });

   it("does not say that a save is not there when it cannot look", async () => {
      await store.put(KEY, MODEL);
      const error = Object.assign(new Error("too many"), { code: "EMFILE" });
      const opens = spyOn(fs.promises, "open").mockRejectedValue(error);
      try {
         await expect(store.has(KEY)).rejects.toBe(error);
      } finally {
         opens.mockRestore();
      }
   });

   it("lists the saves with their sizes, and nothing else", async () => {
      expect(await store.list()).toEqual(new Map());
      const one = await store.put(KEY, MODEL);
      const two = await store.put(OTHER, [MODEL, "more"]);
      fs.writeFileSync(path.join(folder, "notes.txt"), "x");
      fs.mkdirSync(fileOf(sha256Hex("a folder")));
      expect(await store.list()).toEqual(
         new Map([
            [KEY, one.fileBytes],
            [OTHER, two.fileBytes],
         ]),
      );
   });

   it("deletes one save, and one that is not there", async () => {
      await store.put(KEY, MODEL);
      await store.put(OTHER, MODEL);
      await store.delete(KEY);
      await store.delete(KEY);
      expect([...(await store.list()).keys()]).toEqual([OTHER]);
   });

   it("deletes what a killed put left, and nothing else", async () => {
      await store.deleteUnfinished();
      const renames = spyOn(fs.promises, "rename");
      await store.put(KEY, MODEL);
      const temporary = String(renames.mock.calls[0]![0]);
      renames.mockRestore();
      fs.writeFileSync(temporary, "half a sa");
      fs.writeFileSync(path.join(folder, ".hidden"), "x");

      await store.deleteUnfinished();
      expect(fs.readdirSync(folder).sort()).toEqual([".hidden", KEY].sort());
   });

   it("lets only a hash name a file", async () => {
      for (const key of ["../../escape", KEY.toUpperCase(), KEY.slice(1), ""]) {
         await expect(store.get(key)).rejects.toThrow("sha256");
         await expect(store.put(key, MODEL)).rejects.toThrow("sha256");
         await expect(store.delete(key)).rejects.toThrow("sha256");
      }
   });
});
