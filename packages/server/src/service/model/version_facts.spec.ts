// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { PackageModelPolicy } from "./model_policy";
import { versionFact, VersionFacts } from "./version_facts";

const TABLES = versionFact<string>("tables");
const OTHER = versionFact<string>("tables");

describe("what a version knows of its models", () => {
   it("is each version's own, over one model both read", () => {
      const model = {};
      const one = new VersionFacts();
      const two = new VersionFacts();
      one.of(model).set(TABLES, "one's");
      expect(two.of(model).get(TABLES)).toBeUndefined();
      two.of(model).set(TABLES, "two's");
      expect(one.of(model).get(TABLES)).toBe("one's");
   });

   it("is each model's own, in one version", () => {
      const version = new VersionFacts();
      const model = {};
      version.of(model).set(TABLES, "a");
      expect(version.of(model).get(TABLES)).toBe("a");
      expect(version.of({}).get(TABLES)).toBeUndefined();
   });

   it("tells two facts apart by the fact, not its name", () => {
      const facts = new VersionFacts().of({});
      facts.set(TABLES, "a");
      expect(facts.get(OTHER)).toBeUndefined();
      facts.delete(TABLES);
      expect(facts.get(TABLES)).toBeUndefined();
   });

   it("is worked out once, also when the answer is undefined", () => {
      const facts = new VersionFacts().of({});
      const fact = versionFact<string | undefined>("maybe");
      let made = 0;
      const make = () => {
         made++;
         return undefined;
      };
      facts.getOrMake(fact, make);
      facts.getOrMake(fact, make);
      expect(made).toBe(1);
   });

   it("outlives a reload's new policy, for the models the reload keeps", () => {
      const model = {};
      const before = new PackageModelPolicy();
      const kept = before.forModel("m.malloy");
      kept.versionFacts.of(model).set(TABLES, "a");
      const after = new PackageModelPolicy(before.versionFacts);
      before.handOffTo(after);
      expect(kept.versionFacts).toBe(after.versionFacts);
      expect(
         after.forModel("m.malloy").versionFacts.of(model).get(TABLES),
      ).toBe("a");
   });
});
