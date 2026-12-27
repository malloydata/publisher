// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which credentials a managed DuckLake connection's tables are written
 * with: the storage destination's over the same catalog, only its
 * credentials, and never a guess between two.
 */

import { describe, expect, it } from "bun:test";
import type { components } from "../../../api";
import { MaterializationEligibilityError } from "../../../errors";
import {
   assertManagedWriteResolvable,
   managedWriteConnection,
} from "./managed_build";

type ApiConnection = components["schemas"]["Connection"];

const CATALOG = { host: "pg", port: 5432, databaseName: "lake" };

function lake(
   name: string,
   role: string,
   extra: {
      bucketUrl?: string;
      destinationSchema?: string;
      readableSchemas?: string[];
      databaseName?: string;
      managed?: boolean;
   } = {},
): ApiConnection {
   return {
      name,
      type: "ducklake",
      ...(extra.managed ? { managed: true } : {}),
      ducklakeConnection: {
         catalog: {
            postgresConnection: {
               ...CATALOG,
               ...(extra.databaseName
                  ? { databaseName: extra.databaseName }
                  : {}),
               userName: role,
               password: `${role}-secret`,
            },
         },
         storage: {
            ...(extra.bucketUrl ? { bucketUrl: extra.bucketUrl } : {}),
            s3Connection: {
               accessKeyId: `${role}-key`,
               secretAccessKey: `${role}-s3`,
            },
         },
         ...(extra.destinationSchema
            ? { destinationSchema: extra.destinationSchema }
            : {}),
         ...(extra.readableSchemas
            ? { readableSchemas: extra.readableSchemas }
            : {}),
      },
   } as ApiConnection;
}

const managed = lake("credible", "reader", {
   managed: true,
   bucketUrl: "s3://b/lake/",
   readableSchemas: ["sales"],
});

/** `connection` with its catalog's `metadataSchema` set to `schema`. */
function withMetadataSchema(
   connection: ApiConnection,
   schema: string,
): ApiConnection {
   const own = connection.ducklakeConnection!;
   return {
      ...connection,
      ducklakeConnection: {
         ...own,
         catalog: { ...own.catalog, metadataSchema: schema },
      },
   };
}

describe("managedWriteConnection reads an unset metadataSchema as public", () => {
   const publicDest = (name: string, role: string) =>
      withMetadataSchema(
         lake(name, role, { bucketUrl: "s3://b/lake/" }),
         "public",
      );

   it("takes the credentials of the one destination naming public over a connection that names none", () => {
      const written = managedWriteConnection(managed, [
         publicDest("lake", "writer"),
      ]);
      expect(
         written.ducklakeConnection?.catalog.postgresConnection?.userName,
      ).toBe("writer");
   });

   it("keeps the destination naming the schema as the connection does, beside one naming public", () => {
      const written = managedWriteConnection(managed, [
         publicDest("a", "public-writer"),
         lake("b", "writer"),
      ]);
      expect(
         written.ducklakeConnection?.catalog.postgresConnection?.userName,
      ).toBe("writer");
   });

   it("never makes the pick ambiguous: two destinations naming public leave the connection's own config", () => {
      expect(
         managedWriteConnection(managed, [
            publicDest("a", "w1"),
            publicDest("b", "w2"),
         ]),
      ).toBe(managed);
   });
});

describe("managedWriteConnection", () => {
   it("keeps the connection's own config with no destination over its catalog", () => {
      const other = lake("elsewhere", "writer", { databaseName: "other" });
      expect(managedWriteConnection(managed, [])).toBe(managed);
      expect(managedWriteConnection(managed, [other])).toBe(managed);
   });

   it("takes only the catalog and storage credentials of the one destination over the catalog", () => {
      const dest = lake("lake", "writer", {
         bucketUrl: "s3://b/lake",
         destinationSchema: "extracts",
      });
      const written = managedWriteConnection(managed, [dest]);
      expect(written.name).toBe("credible");
      expect(written.managed).toBe(true);
      const dl = written.ducklakeConnection!;
      expect(dl.catalog.postgresConnection).toMatchObject({
         ...CATALOG,
         userName: "writer",
         password: "writer-secret",
      });
      expect(dl.storage?.s3Connection?.accessKeyId).toBe("writer-key");
      // The connection's own placement: its data path, readable schemas,
      // and no destination schema.
      expect(dl.storage?.bucketUrl).toBe("s3://b/lake/");
      expect(dl.readableSchemas).toEqual(["sales"]);
      expect(dl.destinationSchema).toBeUndefined();
      // The serve config is left as it was.
      expect(
         managed.ducklakeConnection!.catalog.postgresConnection?.userName,
      ).toBe("reader");
   });

   it("never takes the destination's data path: with none stated, the catalog's recorded one", () => {
      const pathless = lake("credible", "reader", { managed: true });
      const dest = lake("lake", "writer", { bucketUrl: "s3://b/other" });
      const storage = managedWriteConnection(pathless, [dest])
         .ducklakeConnection?.storage;
      expect(storage?.bucketUrl).toBeUndefined();
      expect(storage?.s3Connection?.accessKeyId).toBe("writer-key");
   });

   it("refuses two destinations over the catalog, naming both", () => {
      const a = lake("lake_a", "writer");
      const b = lake("lake_b", "writer");
      let error: unknown;
      try {
         managedWriteConnection(managed, [b, a]);
      } catch (e) {
         error = e;
      }
      expect(error).toBeInstanceOf(MaterializationEligibilityError);
      expect((error as MaterializationEligibilityError).reason).toBe(
         "managed_build_destination_ambiguous",
      );
      expect((error as Error).message).toContain("'lake_a', 'lake_b'");
   });

   it("prefers the one destination that also states the connection's data path, never a name", () => {
      // Named like the connection, but stating no data path.
      const named = lake("credible", "other");
      const exact = lake("zz_exact", "writer", { bucketUrl: "s3://b/lake/" });
      const written = managedWriteConnection(managed, [named, exact]);
      expect(
         written.ducklakeConnection!.catalog.postgresConnection?.userName,
      ).toBe("writer");
   });
});

describe("assertManagedWriteResolvable", () => {
   const env = (destinations: ApiConnection[]) => ({
      getApiConnection: (name: string): ApiConnection => {
         if (name === "credible") return managed;
         if (name === "pg") return { name: "pg", type: "postgres" };
         throw new Error(`no ${name}`);
      },
      listStorageDestinations: () => destinations,
   });
   const two = [lake("lake_a", "writer"), lake("lake_b", "writer")];

   it("refuses a source on a managed connection with two destinations over its catalog, by name", () => {
      expect(() =>
         assertManagedWriteResolvable(env(two), {
            name: "amounts",
            connectionName: "credible",
         }),
      ).toThrow(/^'amounts' is not built: managed connection 'credible'/);
   });

   it("leaves any other source, and an unreadable config, to the build", () => {
      for (const connectionName of ["pg", "missing"]) {
         expect(() =>
            assertManagedWriteResolvable(env(two), {
               name: "s",
               connectionName,
            }),
         ).not.toThrow();
      }
      expect(() =>
         assertManagedWriteResolvable(env([two[0]]), {
            name: "amounts",
            connectionName: "credible",
         }),
      ).not.toThrow();
   });
});
