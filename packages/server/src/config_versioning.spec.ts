// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { getVersionPromotionMode } from "./config";
import { Settings } from "./settings";
import { withSettings } from "./test_helpers/settings_env";

describe("versionPromotion setting", () => {
   it("defaults to promoting on publish", () => {
      withSettings({ file: { frozenConfig: false, environments: [] } }, () =>
         expect(getVersionPromotionMode()).toBe("on-publish"),
      );
   });

   it("reads versionPromotion from publisher.config.json", () => {
      withSettings(
         {
            file: {
               frozenConfig: false,
               versionPromotion: "explicit",
               environments: [],
            },
         },
         () => expect(getVersionPromotionMode()).toBe("explicit"),
      );
   });

   it("lets PUBLISHER_VERSION_PROMOTION override the file", () => {
      withSettings(
         {
            env: { PUBLISHER_VERSION_PROMOTION: "on-publish" },
            file: {
               frozenConfig: false,
               versionPromotion: "explicit",
               environments: [],
            },
         },
         () => expect(getVersionPromotionMode()).toBe("on-publish"),
      );
   });

   it("is case- and whitespace-insensitive", () => {
      withSettings({ env: { PUBLISHER_VERSION_PROMOTION: " Explicit " } }, () =>
         expect(getVersionPromotionMode()).toBe("explicit"),
      );
   });

   it("refuses a value outside the set, naming where it came from", () => {
      withSettings(
         {
            file: {
               frozenConfig: false,
               versionPromotion: "manual",
               environments: [],
            },
         },
         () =>
            expect(() => getVersionPromotionMode()).toThrow(
               /^versionPromotion from .*publisher\.config\.json: expected one of "on-publish" or "explicit", got "manual"$/,
            ),
      );
      withSettings({ env: { PUBLISHER_VERSION_PROMOTION: "later" } }, () =>
         expect(() => getVersionPromotionMode()).toThrow(
            'versionPromotion from PUBLISHER_VERSION_PROMOTION: expected one of "on-publish" or "explicit", got "later"',
         ),
      );
   });

   it("fails startup, rather than giving the default, for a config file that cannot be parsed", () => {
      withSettings({ file: "{ not json" }, () =>
         expect(Settings.current().fileError?.message).toContain(
            "Failed to parse",
         ),
      );
   });
});

// The transition flag for the fields that moved off Package, removed in
// 0.27.0: still set, it is ignored and said so, whatever its value, so a
// package response never carries the fields.
describe("PUBLISHER_PACKAGE_INLINE_FIELDS", () => {
   it("is ignored, with a warning, in any value, from the variable and the file", () => {
      const why =
         "is ignored: packageInlineFields was removed, and a package response never carries the fields that moved off it: read each at its own route (GET …/packages/{pkg}/status, …/build-plan, …/entities, …/embedding-index, …/classification) (see the release notes).";
      for (const value of ["on", "off", "false"]) {
         const loaded = Settings.load({
            argv: [],
            env: { PUBLISHER_PACKAGE_INLINE_FIELDS: value },
            cwd: "/nonexistent",
         });
         expect(loaded.warnings.map((w) => w.message)).toContain(
            `PUBLISHER_PACKAGE_INLINE_FIELDS ${why}`,
         );
      }
      withSettings({ file: { packageInlineFields: "on" } }, () =>
         expect(
            Settings.current().warnings.map((w) => w.message),
         ).toContainEqual(expect.stringContaining(`"packageInlineFields" in `)),
      );
   });
});
