// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { components } from "../../api";
import { BadRequestError } from "../../errors";
import { managedReadSchemas } from "./connection_type";
import { catalogHash } from "./types";
import {
   destinationOverlaps,
   extractSchemasCurrent,
   destinationsInManagedMain,
   destinationSchemaKey,
   refuseListedDestinationSchema,
   withExtractSchemas,
} from "./destination_overlap";

type ApiConnection = components["schemas"]["Connection"];

const lake = (
   name: string,
   catalog: { host?: string; databaseName?: string; metadataSchema?: string },
   bucketUrl?: string,
): ApiConnection =>
   ({
      name,
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection: {
               host: catalog.host,
               databaseName: catalog.databaseName,
            },
            ...(catalog.metadataSchema
               ? { metadataSchema: catalog.metadataSchema }
               : {}),
         },
         ...(bucketUrl ? { storage: { bucketUrl } } : {}),
      },
   }) as ApiConnection;

/** Why `connection` reaches `destination`, or undefined. */
const destinationOverlap = (connection: ApiConnection, dest: ApiConnection) =>
   destinationOverlaps([connection], [dest])[0]?.reason;

describe("destinationOverlaps' reasons", () => {
   const destination = lake(
      "dest",
      { host: "pg", databaseName: "cat", metadataSchema: "lake" },
      "s3://bucket/lake",
   );

   it("names a connection on the same catalog database and metadata schema", () => {
      expect(
         destinationOverlap(
            lake("c", {
               host: "PG",
               databaseName: "cat",
               metadataSchema: "lake",
            }),
            destination,
         ),
      ).toContain("same DuckLake catalog");
   });

   it("names a connection on the same database whatever role, credentials or form it connects with", () => {
      const named = (connectionString: string, metadataSchema = "lake") =>
         ({
            name: "c",
            type: "ducklake",
            ducklakeConnection: {
               catalog: {
                  postgresConnection: { connectionString },
                  metadataSchema,
               },
            },
         }) as ApiConnection;
      const dest = named(
         "host=pg dbname=cat user=tier password=one sslmode=require",
      );
      for (const connection of [
         named("host=PG dbname=cat user=models password=two"),
         named("postgres://admin:three@pg:5432/cat?sslmode=disable"),
         lake("c", { host: "pg", databaseName: "cat", metadataSchema: "lake" }),
      ]) {
         expect(destinationOverlap(connection, dest)).toContain(
            "same DuckLake catalog",
         );
      }
      expect(
         destinationOverlap(named("host=pg dbname=cat", "other"), dest),
      ).toBeUndefined();
      expect(
         destinationOverlap(named("host=pg dbname=other"), dest),
      ).toBeUndefined();
   });

   it("names a connection whose data path overlaps the destination's", () => {
      for (const url of [
         "s3://bucket/lake/",
         "s3://bucket",
         "s3://bucket/lake/sub",
      ]) {
         expect(
            destinationOverlap(
               lake("c", { host: "pg", databaseName: "other" }, url),
               destination,
            ),
         ).toContain("data path");
      }
   });

   it("says whether an overlap is the same catalog: a data path alone is not", () => {
      const sameCatalog = (connection: ApiConnection) =>
         destinationOverlaps([connection], [destination])[0]?.sameCatalog;
      expect(
         sameCatalog(
            lake("c", {
               host: "pg",
               databaseName: "cat",
               metadataSchema: "lake",
            }),
         ),
      ).toBe(true);
      expect(
         sameCatalog(
            lake("c", { host: "pg", databaseName: "other" }, "s3://bucket"),
         ),
      ).toBe(false);
   });

   it("finds no overlap for another metadata schema and data path, or another type", () => {
      expect(
         destinationOverlap(
            lake(
               "c",
               { host: "pg", databaseName: "cat", metadataSchema: "mine" },
               "s3://bucket/lakehouse",
            ),
            destination,
         ),
      ).toBeUndefined();
      expect(
         destinationOverlap(
            { name: "pg", type: "postgres" } as ApiConnection,
            destination,
         ),
      ).toBeUndefined();
   });

   it("flags a connection that lists the destination's own schema in readableSchemas", () => {
      const withReadable = (
         readableSchemas: string[],
         destinationSchema?: string,
      ) => {
         const dest = lake(
            "dest",
            { host: "pg", databaseName: "cat", metadataSchema: "lake" },
            "s3://bucket/lake",
         );
         dest.ducklakeConnection!.destinationSchema = destinationSchema;
         const view = lake("c", {
            host: "pg",
            databaseName: "cat",
            metadataSchema: "lake",
         });
         view.ducklakeConnection!.readableSchemas = readableSchemas;
         return destinationOverlaps([view], [dest])[0].listsDestinationSchema;
      };
      expect(withReadable(["stripe", "materialized"], "materialized")).toBe(
         "materialized",
      );
      expect(withReadable(["stripe"], "materialized")).toBeUndefined();
      expect(withReadable(["materialized"], "Materialized")).toBe(
         "Materialized",
      );
      expect(withReadable(["Materialized"], "materialized")).toBe(
         "materialized",
      );
      // `main` is readable already; listing it adds no exposure.
      expect(withReadable(["stripe", "main"])).toBeUndefined();
   });

   it("names the schema each overlapping destination builds into, main when it sets none", () => {
      const view = lake("c", {
         host: "pg",
         databaseName: "cat",
         metadataSchema: "lake",
      });
      const set = lake(
         "set",
         { host: "pg", databaseName: "cat", metadataSchema: "lake" },
         "s3://bucket/lake",
      );
      set.ducklakeConnection!.destinationSchema = "materialized";
      const unset = lake(
         "unset",
         { host: "pg", databaseName: "cat", metadataSchema: "lake" },
         "s3://bucket/lake",
      );
      expect(
         destinationOverlaps([view], [set, unset]).map((o) => [
            o.destination,
            o.schema,
         ]),
      ).toEqual([
         ["set", "materialized"],
         ["unset", "main"],
      ]);
   });

   it("says whether the connection can read the destination's schema: a managed read-only view reads main and its readableSchemas only", () => {
      const destination = (destinationSchema?: string) => {
         const dest = lake("dest", {
            host: "pg",
            databaseName: "cat",
            metadataSchema: "lake",
         });
         dest.ducklakeConnection!.destinationSchema = destinationSchema;
         return dest;
      };
      const connection = (
         extra: Partial<ApiConnection>,
         readableSchemas?: string[],
      ) => {
         const c = lake("c", {
            host: "pg",
            databaseName: "cat",
            metadataSchema: "lake",
         });
         c.ducklakeConnection!.readableSchemas = readableSchemas;
         return Object.assign(c, extra);
      };
      const readable = (c: ApiConnection, d: ApiConnection) =>
         destinationOverlaps([c], [d])[0].readable;
      const view = { managed: true } as const;
      expect(readable(connection({}), destination("materialized"))).toBe(true);
      expect(readable(connection(view), destination("materialized"))).toBe(
         false,
      );
      expect(
         readable(connection(view, ["stripe"]), destination("materialized")),
      ).toBe(false);
      expect(
         readable(
            connection(view, ["stripe", "materialized"]),
            destination("Materialized"),
         ),
      ).toBe(true);
      expect(readable(connection(view), destination())).toBe(true);
      expect(readable(connection(view), destination("main"))).toBe(true);
      const writable = connection(view);
      writable.ducklakeConnection!.readOnly = false;
      expect(readable(writable, destination("materialized"))).toBe(true);
   });

   it("lists every overlapping pair", () => {
      expect(
         destinationOverlaps(
            [
               lake("same", {
                  host: "pg",
                  databaseName: "cat",
                  metadataSchema: "lake",
               }),
               lake("apart", { host: "pg", databaseName: "x" }, "gs://other"),
            ],
            [destination],
         ).map((o) => [o.connection, o.destination]),
      ).toEqual([["same", "dest"]]);
   });
});

describe("refuseListedDestinationSchema", () => {
   const catalog = { host: "pg", databaseName: "cat", metadataSchema: "lake" };
   const builds = (schema?: string) => {
      const dest = lake("dest", catalog, "s3://bucket/lake");
      dest.ducklakeConnection!.destinationSchema = schema;
      return dest;
   };
   const listing = (...readableSchemas: string[]) => {
      const view = lake("view", catalog);
      view.ducklakeConnection!.readableSchemas = readableSchemas;
      return view;
   };

   it("refuses, naming the connection, the destination and the schema, a readableSchemas entry a destination builds into", () => {
      let error: unknown;
      try {
         refuseListedDestinationSchema(
            [listing("stripe", "Materialized")],
            [builds("materialized")],
         );
      } catch (e) {
         error = e;
      }
      expect(error).toBeInstanceOf(BadRequestError);
      expect((error as Error).message).toContain('"view"');
      expect((error as Error).message).toContain('"dest"');
      expect((error as Error).message).toContain("materialized");
   });

   it("does not refuse a connection on another catalog whose data path merely nests with the destination's, which still overlaps", () => {
      const dest = lake(
         "dest",
         { host: "pg-a", databaseName: "cat", metadataSchema: "lake" },
         "gs://lake",
      );
      dest.ducklakeConnection!.destinationSchema = "materialized";
      const view = lake(
         "view",
         {
            host: "pg-b",
            databaseName: "other_catalog",
            metadataSchema: "lake",
         },
         "gs://lake/tenant",
      );
      view.ducklakeConnection!.readableSchemas = ["materialized"];
      refuseListedDestinationSchema([view], [dest]);
      const [overlap] = destinationOverlaps([view], [dest]);
      expect(overlap.reason).toContain("data path");
      expect(overlap.listsDestinationSchema).toBeUndefined();
   });

   it("leaves a readableSchemas that is not a list of names to the connection's own validation, which answers 400, instead of throwing", () => {
      for (const readableSchemas of [
         5,
         true,
         { a: "b" },
         [1, null],
         "stripe",
      ]) {
         const view = lake("view", catalog);
         (view.ducklakeConnection as Record<string, unknown>).readableSchemas =
            readableSchemas;
         refuseListedDestinationSchema([view], [builds("materialized")]);
         expect(() =>
            destinationOverlaps([view], [builds("materialized")]),
         ).not.toThrow();
      }
   });

   it("refuses a destination that builds into main on a managed connection's catalog, and never counts main as an extract schema (0.26.0)", () => {
      const managedView = { ...lake("view", catalog), managed: true };
      for (const schema of [undefined, "", "main", "MAIN"]) {
         expect(() =>
            refuseListedDestinationSchema([managedView], [builds(schema)]),
         ).toThrow(/sets ducklakeConnection\.destinationSchema/);
         expect([
            schema,
            destinationsInManagedMain([managedView], [builds(schema)]),
         ]).toEqual([schema, [{ connection: "view", destination: "dest" }]]);
         // main is never a Publisher schema, so the package's own main
         // reads keep loading.
         expect([
            schema,
            (
               withExtractSchemas([managedView], [builds(schema)])[0] as {
                  extractSchemas?: string[];
               }
            ).extractSchemas,
         ]).toEqual([schema, undefined]);
      }
      // Its own schema, an unmanaged connection, or a managed one on another
      // catalog, is not named.
      expect(
         destinationsInManagedMain([managedView], [builds("materialized")]),
      ).toEqual([]);
      expect(
         destinationsInManagedMain([lake("view", catalog)], [builds()]),
      ).toEqual([]);
      expect(
         destinationsInManagedMain(
            [
               {
                  ...lake("apart", { host: "pg", databaseName: "x" }),
                  managed: true,
               },
            ],
            [builds()],
         ),
      ).toEqual([]);
   });

   it("lets through a list that omits the schema, a connection on another catalog, and main", () => {
      refuseListedDestinationSchema(
         [listing("stripe")],
         [builds("materialized")],
      );
      refuseListedDestinationSchema(
         [lake("apart", { host: "pg", databaseName: "x" })],
         [builds("materialized")],
      );
      refuseListedDestinationSchema([listing("main")], [builds()]);
      refuseListedDestinationSchema([listing("materialized")], []);
   });
});

describe("withExtractSchemas", () => {
   const destination = (name: string, destinationSchema: string) => {
      const dest = lake(name, {
         host: "pg",
         databaseName: "cat",
         metadataSchema: "lake",
      });
      dest.ducklakeConnection!.destinationSchema = destinationSchema;
      return dest;
   };
   const view = (name: string, databaseName = "cat") =>
      Object.assign(
         lake(name, { host: "pg", databaseName, metadataSchema: "lake" }),
         { managed: true },
      );

   it("gives a managed view the schemas destinations over its own catalog write extracts into, and nothing else", () => {
      const destinations = [
         destination("d1", "Extracts"),
         destination("d2", "stored"),
      ];
      const [same, other, plain] = withExtractSchemas(
         [
            view("same"),
            view("other", "elsewhere"),
            lake("plain", {
               host: "pg",
               databaseName: "cat",
               metadataSchema: "lake",
            }),
         ],
         destinations,
      ) as (ApiConnection & { extractSchemas?: string[] })[];
      expect(same.extractSchemas).toEqual(["extracts", "stored"]);
      expect(other.extractSchemas).toBeUndefined();
      expect(plain.extractSchemas).toBeUndefined();
      expect([...managedReadSchemas(same)].sort()).toEqual([
         "extracts",
         "main",
         "stored",
      ]);
      expect(extractSchemasCurrent([same], destinations)).toBe(true);
      expect(extractSchemasCurrent([same], [])).toBe(false);
   });

   it("drops a value a config carried: only the destinations decide", () => {
      const forged = Object.assign(view("v"), { extractSchemas: ["crm"] });
      const [held] = withExtractSchemas([forged], []) as (ApiConnection & {
         extractSchemas?: string[];
      })[];
      expect(held.extractSchemas).toBeUndefined();
      expect([...managedReadSchemas(held)]).toEqual(["main"]);
   });
});

describe("an unset metadataSchema is public, where DuckLake keeps the catalog (0.26.0)", () => {
   const managedImplicit = {
      ...lake("models", { host: "pg", databaseName: "cat" }),
      managed: true,
   } as ApiConnection;
   const destinationOn = (metadataSchema?: string, schema?: string) => {
      const d = lake("dest", {
         host: "pg",
         databaseName: "cat",
         metadataSchema,
      });
      return (
         schema
            ? {
                 ...d,
                 ducklakeConnection: {
                    ...d.ducklakeConnection,
                    destinationSchema: schema,
                 },
              }
            : d
      ) as ApiConnection;
   };

   it("refuses a destination naming public that builds into main on a managed connection with none, as one naming it on both sides is", () => {
      expect(() =>
         refuseListedDestinationSchema(
            [managedImplicit],
            [destinationOn("public")],
         ),
      ).toThrow(
         /Storage destination "dest" builds into main, the schema managed connection "models" reads/,
      );
      expect(
         destinationOverlaps([managedImplicit], [destinationOn("public")])[0]
            ?.sameCatalog,
      ).toBe(true);
   });

   it("refuses the other way round: a destination with none, on a managed connection naming public", () => {
      const managedPublic = {
         ...lake("models", {
            host: "pg",
            databaseName: "cat",
            metadataSchema: "public",
         }),
         managed: true,
      } as ApiConnection;
      expect(() =>
         refuseListedDestinationSchema([managedPublic], [destinationOn()]),
      ).toThrow(BadRequestError);
   });

   it("passes a destination naming another schema, or building into a schema of its own", () => {
      expect(() =>
         refuseListedDestinationSchema(
            [managedImplicit],
            [destinationOn("lake")],
         ),
      ).not.toThrow();
      expect(() =>
         refuseListedDestinationSchema(
            [managedImplicit],
            [destinationOn("public", "materialized")],
         ),
      ).not.toThrow();
   });
});

describe("destinationSchemaKey", () => {
   it("places a lake by its catalog and schema, in lower case, `main` when it declares none", () => {
      const destination = lake("dest", { host: "pg", databaseName: "cat" });
      const catalog = catalogHash(destination.ducklakeConnection);
      expect(catalog).toBeDefined();
      expect(destinationSchemaKey(destination)).toEqual({
         catalog,
         schemaName: "main",
      });
      destination.ducklakeConnection!.destinationSchema = "Stored";
      expect(destinationSchemaKey(destination)).toEqual({
         catalog,
         schemaName: "stored",
      });
   });

   it("places a lake whose settings do not tell its catalog by schema alone", () => {
      expect(
         destinationSchemaKey(lake("dest", { databaseName: "cat" })),
      ).toEqual({ catalog: undefined, schemaName: "main" });
   });

   it("places no destination that is not a lake", () => {
      expect(
         destinationSchemaKey({ name: "dest", type: "postgres" }),
      ).toBeUndefined();
   });
});
