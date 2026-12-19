// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { azureQualifiedPath } from "./azure_paths";

describe("azureQualifiedPath", () => {
   it("qualifies every spelling of one blob with its account", () => {
      const want = "az://acct.blob.core.windows.net/c/dir/f.parquet";
      for (const url of [
         "https://acct.blob.core.windows.net/c/dir/f.parquet?sv=1&sig=x",
         "https://ACCT.dfs.core.windows.net/c/dir/f.parquet",
         "abfss://c@acct.dfs.core.windows.net/dir/f.parquet",
         "abfss://acct.dfs.core.windows.net/c/dir/f.parquet",
         "az://acct.blob.core.windows.net/c/dir/f.parquet",
      ]) {
         expect(azureQualifiedPath(url)).toBe(want);
      }
      expect(azureQualifiedPath("az://c/dir/f.parquet", "acct")).toBe(want);
      expect(azureQualifiedPath("abfss://c/dir/f.parquet", "acct")).toBe(want);
   });

   it("answers undefined for a URL that names no container or no account", () => {
      expect(azureQualifiedPath("https://acct.blob.core.windows.net/")).toBe(
         undefined,
      );
      expect(azureQualifiedPath("az://c/dir/f.parquet")).toBeUndefined();
      expect(azureQualifiedPath("s3://b/k")).toBeUndefined();
   });

   it("keeps a directory's trailing slash", () => {
      expect(
         azureQualifiedPath("https://acct.blob.core.windows.net/c/dir/"),
      ).toBe("az://acct.blob.core.windows.net/c/dir/");
      expect(azureQualifiedPath("https://acct.blob.core.windows.net/c")).toBe(
         "az://acct.blob.core.windows.net/c/",
      );
   });
});
