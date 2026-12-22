// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The expiry gate: no register entry may still be here at or past its
 * `removeIn`. The removal ships, or the entry takes a dated slip
 * (registry.ts, `waitsOn.slips`); there is no skip flag.
 *
 * "Now" is PUBLISHER_RELEASE_VERSION when it is set: the release workflow's
 * `deprecation-gate` job runs this spec with the version it is about to
 * publish, before either stage job builds a package or an image, so a
 * release at or past a due removal stops there. That job is the gate.
 * Otherwise it is the newest Publisher release tag (`v*`) reachable from
 * HEAD: a version already released, so an entry the next minor removes never
 * turns main red before that release is cut. A clone with no tags judges
 * nothing, and CI's pull-request and main checkouts are shallow and carry no
 * tags, so there it is a local check for a developer's full clone.
 */
import { describe, expect, it } from "bun:test";
import { execFileSync } from "node:child_process";
import path from "node:path";
import { compareReleases, dueAt } from "./expiry";
import { DEPRECATIONS } from "./registry";
import type { Deprecation, Release } from "./types";

const REPO = path.resolve(import.meta.dir, "../../../..");
const RELEASE = /^(\d+)\.(\d+)\.(\d+)$/;

function newestTag(): Release | undefined {
   let out = "";
   try {
      out = execFileSync("git", ["tag", "--merged", "HEAD", "--list", "v*"], {
         cwd: REPO,
         encoding: "utf8",
      });
   } catch {
      return undefined;
   }
   return newest(
      out
         .split(/\r?\n/)
         .map((tag) => tag.trim().slice(1))
         .filter((v) => RELEASE.test(v)) as Release[],
   );
}

function newest(versions: readonly Release[]): Release | undefined {
   return [...versions].sort(compareReleases).at(-1);
}

/** The version the gate judges, or undefined in a clone with no tags. */
function gateVersion(): Release | undefined {
   const planned = process.env.PUBLISHER_RELEASE_VERSION;
   if (planned !== undefined && planned !== "") {
      if (!RELEASE.test(planned)) {
         throw new Error(`PUBLISHER_RELEASE_VERSION=${planned} is not x.y.z`);
      }
      return planned as Release;
   }
   return newestTag();
}

describe("the deprecation expiry gate", () => {
   it("finds no entry still in the register at or past its removeIn", () => {
      const version = gateVersion();
      if (version === undefined) return; // no tags: nothing released to judge
      const due = dueAt(DEPRECATIONS as readonly Deprecation[], version).map(
         (e) =>
            `${e.id} (removeIn ${e.removeIn}${e.waitsOn ? `, waits on ${e.waitsOn.party}` : ""})`,
      );
      expect(
         due,
         `Releasing ${version} with these entries due. Ship each removal, or, when it waits on a host, append a dated slip (from, to, date, reason, approvedBy) to its waitsOn.slips and move its removeIn to the slip's \`to\` (src/deprecations/registry.ts, docs/deprecations.md).`,
      ).toEqual([]);
   });

   describe("on a register past due", () => {
      const entry = (over: Partial<Deprecation>): Deprecation => ({
         id: "x",
         kind: "deprecation",
         surface: "api-field",
         oldForm: "x",
         replacement: "y",
         stage: "accepted",
         deprecatedIn: "0.25.0",
         removeIn: "0.27.0",
         uses: [],
         uncountedBecause: "fixture",
         docs: "docs/deprecations.md",
         ...over,
      });

      it("fails an entry at or past its removeIn, waiting on a host or not", () => {
         const register = [
            entry({ id: "due" }),
            entry({
               id: "waiting",
               waitsOn: { party: "service", note: "n" },
            }),
            entry({ id: "later", removeIn: "0.28.0" }),
            entry({ id: "kept", removeIn: "1.0.0" }),
            entry({ id: "v0", removeIn: "v0-retirement" }),
            entry({ id: "guard", kind: "guard" }),
            entry({ id: "tombstone", kind: "tombstone", stage: "refused" }),
         ];
         expect(dueAt(register, "0.26.9").map((e) => e.id)).toEqual([]);
         expect(dueAt(register, "0.27.0").map((e) => e.id)).toEqual([
            "due",
            "waiting",
            "tombstone",
         ]);
         expect(dueAt(register, "0.27.1").map((e) => e.id)).toEqual([
            "due",
            "waiting",
            "tombstone",
         ]);
         expect(dueAt(register, "1.0.0").map((e) => e.id)).toEqual([
            "due",
            "waiting",
            "later",
            "kept",
            "tombstone",
         ]);
      });

      it("never fails a tombstone once its removal has turned it into a guard", () => {
         const removed = entry({
            id: "tombstone",
            kind: "guard",
            stage: "refused",
         });
         expect(dueAt([removed], "1.0.0")).toEqual([]);
      });
   });
});
