// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   getVersionPromotionMode,
   isPackageInlineFieldsEnabled,
} from "./config";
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

// The transition flag for the fields that moved off Package: off unless set
// to on, so a server that sets nothing answers each field at its own route.
describe("PUBLISHER_PACKAGE_INLINE_FIELDS", () => {
   it("is off when unset, empty or off, in any case", () => {
      withSettings({}, () =>
         expect(isPackageInlineFieldsEnabled()).toBe(false),
      );
      for (const value of ["", "off", " OFF "]) {
         withSettings({ env: { PUBLISHER_PACKAGE_INLINE_FIELDS: value } }, () =>
            expect(isPackageInlineFieldsEnabled()).toBe(false),
         );
      }
   });

   it("is on when on", () => {
      withSettings({ env: { PUBLISHER_PACKAGE_INLINE_FIELDS: "on" } }, () =>
         expect(isPackageInlineFieldsEnabled()).toBe(true),
      );
   });

   it("refuses any other value, naming the setting and the choices", () => {
      withSettings({ env: { PUBLISHER_PACKAGE_INLINE_FIELDS: "false" } }, () =>
         expect(() => isPackageInlineFieldsEnabled()).toThrow(
            'packageInlineFields from PUBLISHER_PACKAGE_INLINE_FIELDS: expected one of "off" or "on", got "false"',
         ),
      );
   });
});
