// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { components } from "../api";
import {
   mergeSyncs,
   toPublicConnection,
   toPublicSync,
} from "./connections/connection_public_view";

type ApiConnection = components["schemas"]["Connection"];
type ApiSync = components["schemas"]["Sync"];

const twilio: ApiSync = {
   name: "twilio",
   source: "twilio",
   package: "shop",
   settings: { start_date: "2024-01-01" },
   secrets: { account_sid: "SID-1", auth_token: "TOKEN-1" },
};

describe("a sync's public view", () => {
   it("shows its name, source and settings, never its secrets", () => {
      const view = toPublicSync(twilio);
      expect(view).toEqual({
         name: "twilio",
         source: "twilio",
         package: "shop",
         settings: { start_date: "2024-01-01" },
         withheldFields: ["secrets.account_sid", "secrets.auth_token"],
      });
      expect(JSON.stringify(view)).not.toContain("SID-1");
      expect(JSON.stringify(view)).not.toContain("TOKEN-1");
   });

   it("omits withheldFields for a sync with no secrets", () => {
      const view = toPublicSync({
         name: "plain",
         source: "builtin:url",
         package: "shop",
      });
      expect(view).toEqual({
         name: "plain",
         source: "builtin:url",
         package: "shop",
      });
   });

   it("drops a withheldFields a caller sent, which is the server's to say", () => {
      expect(
         toPublicSync({
            name: "s",
            source: "builtin:url",
            package: "shop",
            withheldFields: ["secrets.forged"],
         }),
      ).not.toHaveProperty("withheldFields");
   });
});

describe("a connection no longer carries syncs", () => {
   it("never returns a syncs field a stored config holds", () => {
      const view = toPublicConnection({
         name: "lake",
         type: "ducklake",
         syncs: [twilio],
      } as unknown as ApiConnection);
      expect(view).not.toHaveProperty("syncs");
      expect(JSON.stringify(view)).not.toContain("SID-1");
   });
});

describe("mergeSyncs", () => {
   const merge = (incoming: ApiSync[]) => mergeSyncs([twilio], incoming);

   it("keeps the secrets of an entry that sends none", () => {
      const [kept] = merge([
         {
            name: "twilio",
            source: "twilio",
            package: "shop",
            settings: { a: 1 },
         },
      ]);
      expect(kept.secrets).toEqual(twilio.secrets);
      expect(kept.settings).toEqual({ a: 1 });
   });

   it("keeps the secrets of an entry that sends an empty map", () => {
      const [kept] = merge([
         { name: "twilio", source: "twilio", package: "shop", secrets: {} },
      ]);
      expect(kept.secrets).toEqual(twilio.secrets);
   });

   it("replaces one secret and keeps the others", () => {
      const [kept] = merge([
         {
            name: "twilio",
            source: "twilio",
            package: "shop",
            secrets: { auth_token: "TOKEN-2" },
         },
      ]);
      expect(kept.secrets).toEqual({
         account_sid: "SID-1",
         auth_token: "TOKEN-2",
      });
   });

   it("sends a cleared secret through, and `null` clears them all", () => {
      const [one] = merge([
         {
            name: "twilio",
            source: "twilio",
            package: "shop",
            secrets: { auth_token: "" },
         },
      ]);
      expect(one.secrets).toEqual({ account_sid: "SID-1", auth_token: "" });
      const [all] = merge([
         {
            name: "twilio",
            source: "twilio",
            package: "shop",
            secrets: null as unknown as ApiSync["secrets"],
         },
      ]);
      expect(all.secrets).toBeNull();
   });

   it("matches an entry to its stored one by name, not by position", () => {
      const hubspot: ApiSync = {
         name: "hubspot",
         source: "hubspot",
         package: "shop",
         secrets: { k: "v" },
      };
      const merged = mergeSyncs(
         [twilio, hubspot],
         [
            { name: "hubspot", source: "hubspot", package: "shop" },
            { name: "twilio", source: "twilio", package: "shop" },
         ],
      );
      expect(merged.map((s) => [s.name, s.secrets])).toEqual([
         ["hubspot", { k: "v" }],
         ["twilio", twilio.secrets],
      ]);
   });

   it("drops a stored sync the list leaves out, and gives a new one only what it sent", () => {
      expect(
         mergeSyncs(
            [twilio],
            [
               {
                  name: "fresh",
                  source: "s",
                  package: "shop",
                  secrets: { x: "1" },
               },
            ],
         ),
      ).toEqual([
         { name: "fresh", source: "s", package: "shop", secrets: { x: "1" } },
      ]);
   });

   it("treats every secret key alike, even one a connection credential slot names", () => {
      // `password` selects the Postgres slot over `connectionString` on a
      // connection; among a sync's own keys it selects nothing.
      const stored: ApiSync = {
         name: "s",
         source: "s",
         package: "shop",
         secrets: { connectionString: "KEEP-ME", password: "old" },
      };
      const [kept] = mergeSyncs(
         [stored],
         [
            {
               name: "s",
               source: "s",
               package: "shop",
               secrets: { password: "new" },
            },
         ],
      );
      expect(kept.secrets).toEqual({
         connectionString: "KEEP-ME",
         password: "new",
      });
   });
});
