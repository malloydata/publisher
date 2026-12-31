// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readArgs } from "./prof";

describe("the profile comparison's arguments", () => {
   it("keeps both profiles, with --top or without it", () => {
      const files = ["a.cpuprofile", "b.cpuprofile"];
      expect(readArgs(files)).toEqual({ files, top: 25 });
      expect(readArgs([...files, "--top", "5"])).toEqual({ files, top: 5 });
      expect(readArgs(["--top", "5", ...files])).toEqual({ files, top: 5 });
   });
});
