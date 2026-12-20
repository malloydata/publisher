// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A retired `storage="<destination>"`'s refusal names, as the connection to
 * extract into, the one managed DuckLake connection over that destination's
 * catalog. An unset
 * metadata schema and `public` are one catalog, so a managed connection can
 * match one destination implicitly and another exactly: the plan then builds
 * in the exact one (destinationFor). The refusal names a connection only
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
   /** Null for a config that states no data path. */
   bucketUrl: string | null = "s3://lake/",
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
         ...(bucketUrl ? { storage: { bucketUrl } } : {}),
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

   it("pairs a managed connection with no data path that matches two destinations of different paths, as 0.26.0 did", () => {
      // m matches d and e exactly; the plan builds in d (first by name).
      expect(
         managedOver(
            [
               lake("d", undefined, false, "s3://p1"),
               lake("e", undefined, false, "s3://p2"),
            ],
            [lake("m", undefined, true, null)],
            "d",
         ),
      ).toBe("m");
   });
});
