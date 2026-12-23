// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// `RefusedSource.neverLive` states the declared policy; the `reason` decides
// what a query on the refused source gets. api-doc.yaml lists each reason
// under one answer, and this holds that list to the code that decides it.
import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";
import type { components } from "../../../api";
import { testSourceID } from "../../../test_helpers/test_file_url";
import { heldRefused } from "../domain/never_live";
import { computeServeVerdicts, type ServeVerdictFacts } from "./serve_verdict";

type Reason = components["schemas"]["RefusedSource"]["reason"];

const { enum: reasons, description } = parse(
   readFileSync(
      resolve(import.meta.dir, "../../../../../../api-doc.yaml"),
      "utf8",
   ),
).components.schemas.RefusedSource.properties.reason as {
   enum: Reason[];
   description: string;
};

/** The reasons api-doc.yaml lists after `label`, up to the full stop. */
function listed(label: string): Reason[] {
   const text = description.replace(/\s+/g, " ");
   const from = text.indexOf(`${label}: `);
   expect(from).toBeGreaterThanOrEqual(0);
   const list = text.slice(from + label.length, text.indexOf(".", from));
   return [...list.matchAll(/`([a-z_]+)`/g)].map(([, r]) => r as Reason);
}

const HELD = listed("Refused when the fallback is `refuse`, else live");
const REFUSED = listed("Always refused");
const EXTRACT = listed("Answered from the extract's copy");
const LIVE = listed("Answered live, whatever the fallback");

/** The verdict on a source refused for `reason` under `fallback`. */
function verdictOf(reason: Reason, fallback: "live" | "refuse") {
   const sourceID = testSourceID("s", "pkg", "m.malloy");
   const refused = {
      name: "s",
      sourceID,
      modelPath: "m.malloy",
      tier: "database",
      reason,
      message: "x",
      freshness: { window: "1d", fallback },
   } as components["schemas"]["RefusedSource"];
   const [verdict] = computeServeVerdicts({
      plan: {
         graphs: [],
         sources: {},
         refusedSources: { [sourceID]: refused },
      },
      persistedViewOf: () => undefined,
      connectionCanHoldTable: () => undefined,
   } as unknown as ServeVerdictFacts);
   return { held: heldRefused(refused), verdict };
}

describe("what a query on a refused source gets, as api-doc.yaml lists it", () => {
   it("lists every reason under exactly one answer", () => {
      expect([...HELD, ...REFUSED, ...EXTRACT, ...LIVE].sort()).toEqual(
         [...reasons].sort(),
      );
   });

   it("refuses a held reason only under refuse", () => {
      for (const reason of HELD) {
         const refuse = verdictOf(reason, "refuse");
         expect([reason, refuse.held]).toEqual([reason, true]);
         expect(refuse.verdict.message).toContain("409 SOURCE_REFUSED");
         const live = verdictOf(reason, "live");
         expect([reason, live.held]).toEqual([reason, false]);
         expect(live.verdict.message).toContain("answered live");
      }
   });

   it("answers every other stored source, though its fallback is refuse", () => {
      for (const reason of LIVE) {
         const { held, verdict } = verdictOf(reason, "refuse");
         expect([reason, held]).toEqual([reason, false]);
         expect(verdict.message).toContain("answered live");
      }
      for (const reason of EXTRACT) {
         const { held, verdict } = verdictOf(reason, "refuse");
         expect([reason, held]).toEqual([reason, false]);
         expect(verdict.verdict).toBe("extract");
      }
   });

   it("leaves an extract's own refusal to the extract binder, which refuses its readers", () => {
      expect(REFUSED).toEqual(["extract_finding"]);
   });
});
