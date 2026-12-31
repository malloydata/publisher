// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A11: Malloy's `routeOf` reads `#(_)` and `#(-)` as app routes named `_` and
 * `-`, and `#` as the MOTLY route `""`. Publisher's `isReservedRoute` calls a
 * route with no letter or number reserved, so the two disagree on these.
 *
 * Malloy issue: none filed yet.
 * Publisher can match `isReservedRoute` to Malloy's classification now; when
 * Malloy exports the prefix parser (and a `routeKind`) from
 * `@malloydata/malloy-tag`, delete the SDK's `utils/annotationRoute.ts` copy,
 * `isReservedRoute` and `motly.ts onMotlyRoute`.
 */

import { routeOf } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";

describe("A11: routeOf", () => {
   it("reads punctuation in parentheses as an app route", () => {
      const route = (value: string) => routeOf({ value } as never);
      expect(route("#(_) x")).toBe("_");
      expect(route("#(-) x")).toBe("-");
      expect(route("#(doc) x")).toBe("doc");
      expect(route("# x")).toBe("");
      expect(route("#@ persist")).toBe("@");
   });
});
