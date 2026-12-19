// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "node:fs";
import path from "node:path";
import { CONFIG, pinExamples } from "./pin-examples.mjs";

const ROOT = path.join(import.meta.dir, "..", "..");

describe("pinExamples", () => {
  it("pins every example location of the real default config", () => {
    const text = readFileSync(path.join(ROOT, CONFIG), "utf8");
    const pinned = pinExamples(text, "v0.19.4");
    expect(pinned).not.toContain("/tree/main/");
    expect(pinned).toContain(
      "https://github.com/malloydata/publisher/tree/v0.19.4/examples/storefront",
    );
    expect(JSON.parse(pinned)).toBeTruthy();
  });

  it("refuses anything but a release tag, and a config with nothing to pin", () => {
    expect(() => pinExamples("{}", "v0.19.4")).toThrow(/nothing|no example/);
    expect(() =>
      pinExamples(
        '"https://github.com/malloydata/publisher/tree/main/x"',
        "main",
      ),
    ).toThrow(/release tag/);
  });
});
