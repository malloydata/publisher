// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Where a version's contractLocation may be (docs/inputs.md, §2): under the
// environment's package storage or a configured contractLocationRoots root,
// matched by whole path segments of the same scheme and bucket.
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { BadRequestError } from "../../errors";
import {
   assertContractLocationAllowed,
   requestContractLocation,
} from "./contract_location";

const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "roots-")));
const storage = path.join(dir, "storage");
const hostRoot = path.join(dir, "host");
const elsewhere = path.join(dir, "elsewhere");
for (const d of [storage, hostRoot, elsewhere]) fs.mkdirSync(d);

afterAll(() => fs.rmSync(dir, { recursive: true, force: true }));

const ROOTS = ["gs://bucket/prefix", "gs://b/a/b", "s3://whole/", hostRoot];
const check = (location: string, roots: readonly string[] = ROOTS) =>
   assertContractLocationAllowed(location, { storageRoot: storage, roots });

describe("a contractLocation under a configured root", () => {
   it("is allowed under an object-store prefix, a whole bucket, a local root and package storage", async () => {
      expect(await check("gs://bucket/prefix/v1/contract.json")).toBe(
         "gs://bucket/prefix/v1/contract.json",
      );
      expect(await check("s3://whole/any/contract.json")).toBe(
         "s3://whole/any/contract.json",
      );
      const local = path.join(hostRoot, "c.json");
      fs.writeFileSync(local, "{}");
      expect(await check(local)).toBe(local);
      const stored = path.join(storage, "c.json");
      fs.writeFileSync(stored, "{}");
      expect(await check(stored, [])).toBe(stored);
      // A name that only begins with two dots is no parent segment.
      const dotted = path.join(hostRoot, "..report.json");
      fs.writeFileSync(dotted, "{}");
      expect(await check(dotted)).toBe(dotted);
   });

   const refused: [string, string][] = [
      ["another bucket that starts the same", "gs://bucket-evil/prefix/c.json"],
      ["a prefix that only starts the same", "gs://bucket/prefix2/c.json"],
      ["the prefix itself, not under it", "gs://bucket/prefix"],
      ["another scheme", "s3://bucket/prefix/c.json"],
      ["an empty segment inside the root's key", "gs://b/a//b/x.json"],
      ["an empty first segment", "gs://b//a/b/x.json"],
      ["a trailing /", "gs://b/a/b/x/"],
      ["an empty segment under a whole bucket", "s3://whole//c.json"],
      ["a .. segment", "gs://bucket/prefix/../secret/c.json"],
      ["an encoded .. segment", "gs://bucket/prefix/%2e%2e/secret/c.json"],
      ["a backslash", "gs://bucket/prefix/..\\secret.json"],
      ["a local path through ..", `${hostRoot}/../elsewhere/c.json`],
      ["a local path under no root", path.join(elsewhere, "c.json")],
   ];
   for (const [label, location] of refused) {
      it(`is refused: ${label}`, async () => {
         await expect(check(location)).rejects.toBeInstanceOf(BadRequestError);
      });
   }

   it("is refused for a control or line-terminator character, with that reason", async () => {
      for (const c of ["\n", "\r", "\u2028", "\u0001"]) {
         await expect(
            check(`gs://bucket/prefix/a${c}b/contract.json`),
         ).rejects.toThrow(/contains a control or line-terminator character/);
      }
   });

   it("is refused when no root is configured for it", async () => {
      await expect(
         check("gs://bucket/prefix/v1/contract.json", []),
      ).rejects.toThrow(/no configured object-store root/);
   });

   it("is refused through a symlink that leads out of a local root, and read at its resolved path inside one", async () => {
      const out = path.join(elsewhere, "secret.json");
      fs.writeFileSync(out, "{}");
      const escape = path.join(hostRoot, "escape.json");
      fs.symlinkSync(out, escape);
      await expect(check(escape)).rejects.toBeInstanceOf(BadRequestError);
      const target = path.join(hostRoot, "target.json");
      fs.writeFileSync(target, "{}");
      const inside = path.join(hostRoot, "inside.json");
      fs.symlinkSync(target, inside);
      expect(await check(inside)).toBe(target);
   });
});

describe("an empty contractLocation on a request", () => {
   it("is a 400 on every carrier, as the manifest bind answers it; only an absent field names none", () => {
      for (const empty of ["", null]) {
         expect(() => requestContractLocation(empty)).toThrow(BadRequestError);
         expect(() => requestContractLocation(empty)).toThrow(
            "omit it to name none",
         );
      }
      expect(requestContractLocation(undefined)).toBeUndefined();
      expect(requestContractLocation("/abs/contract.json")).toBe(
         "/abs/contract.json",
      );
   });
});
