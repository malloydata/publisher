// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { sha256Hex } from "../../address/digest";
import { MakeOnce, type Make, type Unusable } from "./make_once";
import { SaveStore } from "./save_store";

const KEY = sha256Hex("a model");
const OTHER = sha256Hex("another model");
const failure = Object.assign(new Error("too many"), { code: "EMFILE" });

describe("one compile for each key", () => {
   let folder: string;
   let store: SaveStore;
   let once: MakeOnce;
   let made: { key: string; why: Unusable["reason"] }[];

   beforeEach(() => {
      folder = fs.mkdtempSync(path.join(os.tmpdir(), "make-once-"));
      store = new SaveStore(folder);
      once = new MakeOnce(store);
      made = [];
   });
   afterEach(() => fs.rmSync(folder, { recursive: true, force: true }));

   /** Makes the save of `key`, after `before`. */
   const maker =
      (key: string, before: Promise<unknown> = Promise.resolve()): Make =>
      async (why) => {
         made.push({ key, why: why.reason });
         await before;
         await store.put(key, { made: made.length });
      };

   it("makes a save that is missing, and gives what the store then holds", async () => {
      expect((await once.read(KEY, maker(KEY))).value).toEqual({ made: 1 });
      expect((await once.read(KEY, maker(KEY))).value).toEqual({ made: 1 });
      await once.ensure(KEY, maker(KEY));
      expect(made).toEqual([{ key: KEY, why: "missing" }]);
   });

   it("has everyone else wait for the one compile", async () => {
      const gate = Promise.withResolvers<void>();
      const asked = [
         ...Array.from({ length: 5 }, () =>
            once.read(KEY, maker(KEY, gate.promise)),
         ),
         ...Array.from({ length: 5 }, () =>
            once.ensure(KEY, maker(KEY, gate.promise)),
         ),
      ];
      // Another key does not wait for it.
      await once.ensure(OTHER, maker(OTHER));
      gate.resolve();
      await Promise.all(asked);
      expect(made.filter(({ key }) => key === KEY)).toHaveLength(1);
      expect(made).toHaveLength(2);
   });

   it("does not make what was made between a caller's look and its turn", async () => {
      const looked = spyOn(store, "has").mockResolvedValueOnce(false);
      await store.put(KEY, "there");
      await once.ensure(KEY, maker(KEY));
      expect(looked).toHaveBeenCalledTimes(1);
      expect(made).toEqual([]);
   });

   it("makes a damaged save again, and says why", async () => {
      await store.put(KEY, "old");
      const file = path.join(folder, KEY);
      const bytes = fs.readFileSync(file);
      bytes[bytes.length - 1]! ^= 1;
      fs.writeFileSync(file, bytes);
      const reads = await Promise.all([
         once.read(KEY, maker(KEY)),
         once.read(KEY, maker(KEY)),
      ]);
      expect(reads.map(({ value }) => value)).toEqual([
         { made: 1 },
         { made: 1 },
      ]);
      expect(made).toEqual([{ key: KEY, why: "damaged" }]);
   });

   it("gives a failed compile to all who wait, and tries again for the next", async () => {
      const gate = Promise.withResolvers<void>();
      const fails: Make = async () => {
         made.push({ key: KEY, why: "missing" });
         await gate.promise;
         throw new Error("full");
      };
      const both = Promise.allSettled([
         once.read(KEY, fails),
         once.ensure(KEY, fails),
      ]);
      // Both have looked and wait by the time another key's save is made.
      await once.ensure(OTHER, maker(OTHER));
      made = made.filter(({ key }) => key === KEY);
      gate.resolve();
      const asked = await both;
      expect(asked.map(({ status }) => status)).toEqual([
         "rejected",
         "rejected",
      ]);
      expect(made).toHaveLength(1);
      await once.ensure(KEY, maker(KEY));
      expect(made).toHaveLength(2);
   });

   it("fails when the compile left no save", async () => {
      await expect(once.read(KEY, async () => {})).rejects.toThrow("missing");
   });

   it("reads again when a read fails, and compiles nothing", async () => {
      await store.put(KEY, "sound");
      const reads = spyOn(store, "get")
         .mockResolvedValueOnce({
            found: false,
            reason: "unreadable",
            error: failure,
         })
         .mockResolvedValueOnce({
            found: false,
            reason: "unreadable",
            error: failure,
         });
      expect((await once.read(KEY, maker(KEY))).value).toBe("sound");
      expect(reads).toHaveBeenCalledTimes(3);
      const looks = spyOn(store, "has").mockRejectedValueOnce(failure);
      await once.ensure(KEY, maker(KEY));
      expect(looks).toHaveBeenCalledTimes(2);
      expect(made).toEqual([]);
   });

   it("gives the caller the error of a read that goes on failing", async () => {
      spyOn(store, "get").mockResolvedValue({
         found: false,
         reason: "unreadable",
         error: failure,
      });
      spyOn(store, "has").mockRejectedValue(failure);
      const asked = await Promise.allSettled([
         once.read(KEY, maker(KEY)),
         once.ensure(KEY, maker(KEY)),
      ]);
      for (const result of asked) {
         expect(result).toEqual({ status: "rejected", reason: failure });
      }
      expect(made).toEqual([]);
   });
});
