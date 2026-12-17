// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The expiry gate: no register entry may still be here at or past its
 * `removeIn`. The removal ships, or the entry takes a dated slip
 * (registry.ts, `waitsOn.slips`); there is no skip flag.
 *
 * "Now" is the newest of: PUBLISHER_RELEASE_VERSION (a release run's planned
 * version), the newest Publisher release tag (`v*`) reachable from HEAD, and
 * the newest docs/upgrading-to-<x.y>.md as x.y.0, since a minor's upgrade
 * guide is written by the PRs that ship it. A shallow clone with no tags still
 * has the guides, so the gate never runs blind.
 */
import { describe, expect, it } from "bun:test";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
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
         .split("\n")
         .map((tag) => tag.trim().slice(1))
         .filter((v) => RELEASE.test(v)) as Release[],
   );
}

function newestGuide(): Release | undefined {
   return newest(
      fs
         .readdirSync(path.join(REPO, "docs"))
         .map((f) => /^upgrading-to-(\d+\.\d+)\.md$/.exec(f)?.[1])
         .filter((v): v is string => v !== undefined)
         .map((v) => `${v}.0` as Release),
   );
}

function newest(versions: readonly Release[]): Release | undefined {
   return [...versions].sort(compareReleases).at(-1);
}

/** The version the gate judges, and where each candidate came from. */
function gateVersion(): Release {
   const planned = process.env.PUBLISHER_RELEASE_VERSION;
   if (planned !== undefined && !RELEASE.test(planned)) {
      throw new Error(`PUBLISHER_RELEASE_VERSION=${planned} is not x.y.z`);
   }
   const found = newest(
      [planned as Release | undefined, newestTag(), newestGuide()].filter(
         (v): v is Release => v !== undefined,
      ),
   );
   if (found === undefined)
      throw new Error("no version to judge the register at");
   return found;
}

describe("the deprecation expiry gate", () => {
   it("finds no entry still in the register at or past its removeIn", () => {
      const version = gateVersion();
      const due = dueAt(DEPRECATIONS as readonly Deprecation[], version).map(
         (e) =>
            `${e.id} (removeIn ${e.removeIn}${e.waitsOn ? `, waits on ${e.waitsOn.party}` : ""})`,
      );
      expect(
         due,
         `At ${version} these are due: remove each, or append a dated slip to its waitsOn.slips and move its removeIn (src/deprecations/registry.ts)`,
      ).toEqual([]);
   });

   it("judges at least the newest upgrade guide's minor", () => {
      expect(compareReleases(gateVersion(), "0.26.0")).toBeGreaterThanOrEqual(
         0,
      );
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
         ];
         expect(dueAt(register, "0.26.9").map((e) => e.id)).toEqual([]);
         expect(dueAt(register, "0.27.0").map((e) => e.id)).toEqual([
            "due",
            "waiting",
         ]);
         expect(dueAt(register, "0.27.1").map((e) => e.id)).toEqual([
            "due",
            "waiting",
         ]);
         expect(dueAt(register, "1.0.0").map((e) => e.id)).toEqual([
            "due",
            "waiting",
            "later",
            "kept",
         ]);
      });
   });
});
