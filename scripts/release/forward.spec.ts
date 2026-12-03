// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { forward } from "./forward.mjs";

describe("forward", () => {
  it("moves every floating name for the newest version", () => {
    expect(forward("0.19.5", ["0.19.4", "0.19.5", "0.18.12"])).toEqual({
      latest: true,
      line: true,
    });
  });

  it("moves nothing for a version a newer one in its line has passed", () => {
    expect(forward("0.19.5", ["0.19.5", "0.19.6"])).toEqual({
      latest: false,
      line: false,
    });
  });

  it("moves only its line's name once a newer line exists", () => {
    expect(forward("0.19.7", ["0.19.7", "0.20.0"])).toEqual({
      latest: false,
      line: true,
    });
  });
});
