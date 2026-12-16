// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A retired `storage="<destination>"` is rewritten to extract into the one
 * managed DuckLake connection over that destination's catalog. An unset
 * metadata schema and `public` are one catalog, so a managed connection can
 * match one destination implicitly and another exactly: the plan then builds
 * in the exact one (destinationFor). The rewrite accepts a connection only
 * when the destination it would build in is the one `storage=` names.
 */
import { describe, expect, it } from "bun:test";
import type { components } from "../../api";
import { ExtractBinder } from "./extract_binding";

type ApiConnection = components["schemas"]["Connection"];

const lake = (
   name: string,
   metadataSchema: string | undefined,
   managed = false,
): ApiConnection =>
   ({
      name,
      type: "ducklake",
      ...(managed ? { managed: true } : {}),
      ducklakeConnection: {
         catalog: {
            postgresConnection: { host: "pg", databaseName: "cat" },
            ...(metadataSchema ? { metadataSchema } : {}),
         },
         storage: { bucketUrl: "s3://lake/" },
      },
   }) as ApiConnection;

function managedOver(
   destinations: ApiConnection[],
   connections: ApiConnection[],
   name: string,
) {
   const binder = new ExtractBinder(
      { packageName: "pkg", packagePath: "/nowhere" } as never,
      {
         destinations: () => destinations,
         connections: () => connections,
      } as never,
      async () => {
         throw new Error("not opened");
      },
   );
   return (
      binder as unknown as {
         storageRewriteContext(): {
            managedOver(name: string): unknown;
         };
      }
   )
      .storageRewriteContext()
      .managedOver(name);
}

describe("storage= rewrite pairing over one catalog", () => {
   it("refuses a destination whose managed connection builds in another destination", () => {
      // m matches a (public) implicitly and b (unset) exactly: its extracts
      // would build in b, not the a that storage= names.
      expect(
         managedOver(
            [lake("a", "public"), lake("b", undefined)],
            [lake("m", undefined, true)],
            "a",
         ),
      ).toEqual({ candidates: ["m"], destinations: ["a", "b"] });
   });

   it("pairs a destination with the managed connection that builds in it", () => {
      expect(
         managedOver(
            [lake("a", "public"), lake("b", undefined)],
            [lake("m", "public", true)],
            "a",
         ),
      ).toBe("m");
      expect(
         managedOver([lake("a", "public")], [lake("m", undefined, true)], "a"),
      ).toBe("m");
   });
});
