// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { changedFields, echoes, sameLocation } from "./versioned_patch";

// What `latest` reads as now, as a GET of the package returns it.
const current = {
   name: "sales",
   versionId: "1.1.0",
   scope: "package",
   explores: ["sales.malloy"],
   queryMetadata: { tags: { team: "growth" } },
   materialization: { schedule: "0 * * * *", freshness: null },
   warnings: ["something"],
};

const changed = (body: Record<string, unknown>) =>
   changedFields(body, current, "sales", "gs://bucket/sales/1.1.0.zip");

describe("changedFields and a GitHub location", () => {
   const published = "https://github.com/o/r/tree/feat#1";
   const against = (location: string) =>
      changedFields({ location }, current, "sales", published);

   it("tells a ref from another, which the recorded location keeps", () => {
      expect(against("https://u:p@github.com/o/r/tree/feat#1")).toEqual([]);
      expect(against("https://github.com/o/r/tree/feat?x=1")).toEqual([
         "location",
      ]);
      expect(against("https://github.com/o/r/tree/feat#2")).toEqual([
         "location",
      ]);
   });
});

describe("changedFields", () => {
   it("accepts the package sent back whole", () => {
      expect(
         changed({ ...current, location: "gs://bucket/sales/1.1.0.zip" }),
      ).toEqual([]);
   });

   it("ignores read-only fields, whatever they say", () => {
      expect(
         changed({
            versionId: "9.9.9",
            warnings: [],
            status: { serving: false },
         }),
      ).toEqual([]);
   });

   it("ignores a reload response's receipt and the inline fields sent back", () => {
      expect(
         changed({
            ...current,
            reloadMode: "recompiled",
            servedRevision: 3,
            sourceContentSha: "abc",
            contentHash: "the hash of the version read before",
            materializationSummary: { mode: "off", counts: {}, items: [] },
            boundManifestDigest: "def",
            classification: { classes: [] },
            secureGivens: [],
         }),
      ).toEqual([]);
   });

   it("reads null, absent and empty-string fields as unset", () => {
      expect(
         changed({
            name: null,
            location: "",
            explores: null,
            queryMetadata: null,
         }),
      ).toEqual([]);
   });

   it("accepts the spec's default for a field latest leaves unset", () => {
      expect(changedFields({ scope: "package" }, {}, "sales", null)).toEqual(
         [],
      );
      expect(changedFields({ scope: "version" }, {}, "sales", null)).toEqual([
         "scope",
      ]);
      // An unset queryableSources reads as "declared", as it does on the
      // PATCH of a package installed from a location (one defaults table).
      expect(
         changedFields({ queryableSources: "declared" }, {}, "sales", null),
      ).toEqual([]);
      expect(
         changedFields({ queryableSources: "all" }, {}, "sales", null),
      ).toEqual(["queryableSources"]);
   });

   it("reads a top-level empty list as unset, as a generated Java client sends one", () => {
      expect(changed({ explores: [], warnings: [] })).toEqual([]);
   });

   it("refuses an empty object, or an emptied field inside one, that would clear what latest has", () => {
      expect(changed({ queryMetadata: {} })).toEqual(["queryMetadata"]);
      expect(changed({ materialization: { schedule: null } })).toEqual([
         "materialization",
      ]);
   });

   it("accepts an empty list for what latest has none of", () => {
      expect(
         changedFields(
            { explores: [] },
            { explores: undefined },
            "sales",
            null,
         ),
      ).toEqual([]);
   });

   it("compares an object on the fields the client names", () => {
      // A client from an older spec, which never heard of `freshness`.
      expect(changed({ materialization: { schedule: "0 * * * *" } })).toEqual(
         [],
      );
      expect(changed({ materialization: { schedule: "5 * * * *" } })).toEqual([
         "materialization",
      ]);
   });

   it("refuses another name, another location, and a real content change", () => {
      expect(
         changed({
            name: "other",
            location: "gs://bucket/elsewhere.zip",
            explores: ["other.malloy"],
            scope: "version",
         }),
      ).toEqual(["name", "location", "explores", "scope"]);
   });

   it("reads the recorded location echoed back (userinfo and fragment aside) as the one latest was published from, and another path or a query as a change", () => {
      const signed = (location: string, publishedFrom: string) =>
         changedFields({ location }, current, "sales", publishedFrom);
      const stored = "https://storage.example.com/sales/1.1.0.zip";
      expect(signed(`${stored}#f`, stored)).toEqual([]);
      // A query's signature cannot be told from a meaningful parameter (`?versionId=2`): never the same location.
      expect(signed(`${stored}?X-Goog-Signature=abc&exp=1#f`, stored)).toEqual([
         "location",
      ]);
      expect(signed(`${stored}?versionId=2`, stored)).toEqual(["location"]);
      expect(
         signed("https://u:token@storage.example.com/sales/1.1.0.zip", stored),
      ).toEqual([]);
      expect(
         signed("https://storage.example.com/sales/9.9.9.zip?sig=abc", stored),
      ).toEqual(["location"]);
      expect(
         signed(
            "gs://bucket/sales/1.1.0.zip?x=1",
            "gs://bucket/sales/1.1.0.zip",
         ),
      ).toEqual(["location"]);
   });

   it("reads an exact echo of a location that holds a literal `?` as the same, where only an https query is refused", () => {
      const echo = (location: string, publishedFrom: string) =>
         changedFields({ location }, current, "sales", publishedFrom);
      for (const location of [
         "gs://b/dir?x/p.zip",
         "s3://b/dir?x/p.zip",
         "/srv/pkgs/what?/p.zip",
      ]) {
         expect(echo(location, location), location).toEqual([]);
      }
      // Not the recorded one, whatever it holds: still a change.
      expect(echo("gs://b/dir?x/q.zip", "gs://b/dir?x/p.zip")).toEqual([
         "location",
      ]);
      expect(echo("gs://b/dir?x/p.zip", "gs://b/dir/p.zip")).toEqual([
         "location",
      ]);
   });

   it("tells two local paths that hold `://` apart, since redaction leaves a path as written", () => {
      expect(
         changedFields(
            { location: "/tmp/team://returns" },
            current,
            "sales",
            "/tmp/team://sales",
         ),
      ).toEqual(["location"]);
      expect(
         changedFields(
            { location: "/tmp/team://sales" },
            current,
            "sales",
            "/tmp/team://sales",
         ),
      ).toEqual([]);
   });

   it("leaves the fields the PATCH applies to the PATCH", () => {
      expect(
         changed({ description: "new", manifestLocation: "gs://m/x.json" }),
      ).toEqual([]);
   });
});

describe("echoes", () => {
   it("matches lists element by element, in order", () => {
      expect(echoes(["a", "b"], ["a", "b"])).toBe(true);
      expect(echoes(["b", "a"], ["a", "b"])).toBe(false);
      expect(echoes(["a"], ["a", "b"])).toBe(false);
   });
});

describe("sameLocation", () => {
   const RECORDED = "https://h.example.test/p.zip";

   it("reads the recorded https location, and its echo with userinfo or a fragment, as the same", () => {
      expect(sameLocation(RECORDED, RECORDED)).toBe(true);
      expect(sameLocation("https://u:p@h.example.test/p.zip#f", RECORDED)).toBe(
         true,
      );
   });

   it.each([
      ["a query", "https://h.example.test/p.zip?sig=x"],
      ["a query behind a leading space", " https://h.example.test/p.zip?sig=x"],
      ["a query behind a leading tab", "\thttps://h.example.test/p.zip?sig=x"],
      [
         "a query behind a trailing space",
         "https://h.example.test/p.zip?sig=x ",
      ],
      ["a query hidden by a tab", "https://h.example.test/p.zip\t?sig=x"],
   ])(
      "reads the recorded location with %s as another location",
      (_label, sent) => {
         expect(sameLocation(sent, RECORDED)).toBe(false);
      },
   );
});
