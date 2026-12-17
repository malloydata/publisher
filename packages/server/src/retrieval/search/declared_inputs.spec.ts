// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type {
   PackageIndex,
   ResolvedRequest,
   SourceContextEntry,
} from "../model/types";
import { authorize } from "./authorize";
import type { PerSourceState } from "../index/per_source_state";
import { sourceContextKey } from "../model/package_entities";
import { checkDeclaredInputs } from "./declared_inputs";

const entry = (
   name: string,
   modelPath: string,
   givens: string[],
   filters: string[] = [],
): SourceContextEntry => ({
   name,
   modelPath,
   doc: "",
   joins: [],
   ...(givens.length > 0 ? { givens: givens.map((n) => ({ name: n })) } : {}),
   ...(filters.length > 0
      ? { filters: filters.map((n) => ({ name: n, type: "string" })) }
      : {}),
});

const pkgIndex = (dropped: string[] = []) => ({
   sourceContext: new Map(
      [
         entry("orders", "shop.malloy", ["TENANT", "SINCE"], ["status"]),
         entry("payroll", "hr.malloy", ["DEPARTMENT"]),
         entry("vault", "hr.malloy", ["VAULT_KEY"]),
      ].map((e) => [sourceContextKey(e.modelPath, e.name), e]),
   ),
   droppedSources: new Set(dropped),
});

describe("checkDeclaredInputs (box 1)", () => {
   it("passes a given that any source in scope declares", () => {
      expect(
         checkDeclaredInputs({ givens: { DEPARTMENT: "x" } }, pkgIndex()),
      ).toEqual({ warnings: [] });
   });

   it("refuses a given no source in scope declares, naming it and the declared ones", () => {
      const out = checkDeclaredInputs(
         { givens: { TENANT: "a", TENNANT: "a" } },
         pkgIndex(),
      );
      expect(out.refusal).toBe(
         'Invalid givens: no source in this call\'s scope declares the given "TENNANT". The givens declared here are "DEPARTMENT", "SINCE", "TENANT" and "VAULT_KEY". Fix: send only givens a source declares, spelled as declared (each card\'s source_info.givens lists them).',
      );
   });

   it("reads only the sources the scope reaches and the caller may see", () => {
      // Declared in hr.malloy, not in the scoped file.
      expect(
         checkDeclaredInputs(
            { modelPath: "shop.malloy", givens: { DEPARTMENT: "x" } },
            pkgIndex(),
         ).refusal,
      ).toContain('declares the given "DEPARTMENT"');
      // Declared only by a deny-all source.
      expect(
         checkDeclaredInputs(
            { givens: { VAULT_KEY: "k" } },
            pkgIndex([sourceContextKey("hr.malloy", "vault")]),
         ).refusal,
      ).toContain('declares the given "VAULT_KEY"');
   });

   it("counts a given declared only by a source the caller's lock hides", () => {
      // The caller's secure given fails vault's lock: vault is hidden, and
      // the call is still served the other sources, not refused.
      const vault = sourceContextKey("hr.malloy", "vault");
      const locked = {
         ...pkgIndex([vault]),
         lockedSources: new Set([vault]),
      };
      expect(
         checkDeclaredInputs({ givens: { VAULT_KEY: "low" } }, locked),
      ).toEqual({ warnings: [] });
      // A misspelling is still refused, and the list names only the givens
      // of sources the caller sees.
      expect(
         checkDeclaredInputs({ givens: { VAULT_KYE: "low" } }, locked).refusal,
      ).toBe(
         'Invalid givens: no source in this call\'s scope declares the given "VAULT_KYE". The givens declared here are "DEPARTMENT", "SINCE" and "TENANT". Fix: send only givens a source declares, spelled as declared (each card\'s source_info.givens lists them).',
      );
   });

   it("says the declaring sources are hidden, not missing, when the caller's locks hide them all", () => {
      const all = [
         sourceContextKey("shop.malloy", "orders"),
         sourceContextKey("hr.malloy", "payroll"),
         sourceContextKey("hr.malloy", "vault"),
      ];
      expect(
         checkDeclaredInputs(
            { givens: { VAULT_KYE: "low" } },
            { ...pkgIndex(all), lockedSources: new Set(all) },
         ).refusal,
      ).toBe(
         "Invalid givens: no source in this call's scope declares the given \"VAULT_KYE\". Every source here that declares a given is hidden from this caller by its #(authorize) lock. Fix: send only givens a source declares, spelled as declared (each card's source_info.givens lists them).",
      );
   });

   it("checks no given when some model could not say which givens it declares", () => {
      expect(
         checkDeclaredInputs(
            { givens: { TENNANT: "a" } },
            { ...pkgIndex(), givensUnknown: true },
         ),
      ).toEqual({ warnings: [] });
   });

   it("only warns for a filter name no source in scope declares", () => {
      const out = checkDeclaredInputs(
         { filterParams: { status: "x", colour: "red" } },
         pkgIndex(),
      );
      expect(out.refusal).toBeUndefined();
      expect(out.warnings).toEqual([
         "No source in this search's scope declares the filter \"colour\", so it was ignored. Each card's source_info.filter_params lists the filters a source declares.",
      ]);
   });
});

describe("authorize refuses an undeclared given (box 1)", () => {
   const request = (givens: Record<string, string>): ResolvedRequest => ({
      pureSourceListing: false,
      environmentName: "env",
      packageName: "pkg",
      kinds: new Set(["measure"]),
      searches: [
         {
            targetIndex: 0,
            targetType: "measure",
            text: "sales",
            kinds: ["measure"],
         },
      ],
      valueSearches: [],
      listingOnly: false,
      includeCode: false,
      unsupported: [],
      limit: 20,
      offset: 0,
      entityOffset: 0,
      givens,
   });
   const index = () =>
      ({
         ...pkgIndex(),
         skills: [],
         pkg: {},
      }) as unknown as PackageIndex;

   it("answers a search naming an undeclared given with an error that names it, before reading the index", async () => {
      const out = await authorize({
         request: request({ TENNANT: "a" }),
         pkgIndex: index(),
         state: undefined,
         warnings: [],
      });
      expect("refusal" in out && out.refusal.ok).toBe(false);
      if (!("refusal" in out) || out.refusal.ok) return;
      expect(out.refusal.error.message).toStartWith(
         'Invalid givens: no source in this call\'s scope declares the given "TENNANT".',
      );
   });

   it("lets a declared given through to the index", async () => {
      const out = await authorize({
         request: request({ TENANT: "a" }),
         pkgIndex: index(),
         state: { status: "error", message: "no index here" } as PerSourceState,
         warnings: [],
      });
      // Past the check: the next refusal is the index's own.
      if (!("refusal" in out) || out.refusal.ok) throw new Error("no refusal");
      expect(out.refusal.error.message).toContain("no index here");
   });
});
