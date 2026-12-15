// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { trinoServerWithPort } from "./trino";

describe("a Trino server with a separate port", () => {
   it("keeps the appended form for a server with no path, as it always has", () => {
      expect(trinoServerWithPort("http://coord", 8080)).toBe(
         "http://coord:8080",
      );
      expect(trinoServerWithPort("coord.internal", 8080)).toBe(
         "coord.internal:8080",
      );
      expect(trinoServerWithPort("http://coord:8080", 8080)).toBe(
         "http://coord:8080",
      );
      expect(trinoServerWithPort("http://coord", undefined)).toBe(
         "http://coord",
      );
   });

   it("puts the port in the authority, before a gateway's path, never inside it", () => {
      expect(trinoServerWithPort("https://gw.internal/clusterA", 8443)).toBe(
         "https://gw.internal:8443/clusterA",
      );
      expect(trinoServerWithPort("https://gw.internal/clusterA/", 8443)).toBe(
         "https://gw.internal:8443/clusterA/",
      );
      // A port the URL already names wins, as the driver merges them.
      expect(
         trinoServerWithPort("https://gw.internal:9443/clusterA", 8443),
      ).toBe("https://gw.internal:9443/clusterA");
   });
});
