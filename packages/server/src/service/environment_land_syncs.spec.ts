// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { components } from "../api";
import { logger } from "../logger";
import { Environment } from "./environment/environment";
import * as storageAdmin from "./materialization/run/storage_admin";

type ApiConnection = components["schemas"]["Connection"];

const catalog = {
   catalog: {
      postgresConnection: { host: "pg.invalid", databaseName: "lake" },
      metadataSchema: "shared",
   },
   storage: { bucketUrl: "gs://bucket/lake" },
};

/** What landSyncs does with the network, asserted on a stubbed create: the connection mutex is free while it runs, and a failure leaves the connections as they are. */
describe("Environment.landSyncs", () => {
   let root: string;
   let env: Environment;

   beforeEach(async () => {
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "land-syncs-")),
      );
      env = await Environment.create(
         "env",
         root,
         [
            {
               name: "lake",
               type: "ducklake",
               managed: true,
               ducklakeConnection: { ...catalog, readableSchemas: ["shop"] },
            } as ApiConnection,
         ],
         [
            {
               name: "dest",
               type: "ducklake",
               ducklakeConnection: {
                  ...catalog,
                  destinationSchema: "materialized",
               },
            } as ApiConnection,
         ],
      );
   });

   // As the store does, before it lands a sync.
   beforeEach(() => env.setSyncs(["shop"]));

   afterEach(async () => {
      await env.closeAllConnections();
      fs.rmSync(root, { recursive: true, force: true });
   });

   it("holds the connection mutex for neither the create nor the wait on it, and re-opens the connections after", async () => {
      const gate = Promise.withResolvers<string[]>();
      const create = spyOn(
         storageAdmin,
         "createStorageSchemas",
      ).mockReturnValue(gate.promise);
      try {
         const before = env.getEnvironmentMalloyConfig();
         const landing = env.landSyncs(["shop"]);
         // The create is blocked on the gate; a connection edit takes the mutex meanwhile.
         await Promise.race([
            env.runConnectionUpdateExclusive(async () => "ran"),
            landing.then(() => {
               throw new Error("landSyncs ended before its create did");
            }),
         ]).then((ran) => expect(ran).toBe("ran"));
         expect(create).toHaveBeenCalledTimes(1);
         expect(env.getEnvironmentMalloyConfig()).toBe(before);

         gate.resolve(["shop"]);
         await landing;
         expect(env.getEnvironmentMalloyConfig()).not.toBe(before);
      } finally {
         create.mockRestore();
      }
   });

   it("leaves the connections as they are, and logs, when the create fails", async () => {
      const create = spyOn(
         storageAdmin,
         "createStorageSchemas",
      ).mockRejectedValue(new Error("permission denied"));
      const warn = spyOn(logger, "warn").mockImplementation(
         (() => logger) as never,
      );
      try {
         const before = env.getEnvironmentMalloyConfig();
         await env.landSyncs(["shop"], { reopen: true });
         expect(env.getEnvironmentMalloyConfig()).toBe(before);
         expect(
            warn.mock.calls.filter((args) =>
               String(args[0]).includes("could not be created"),
            ),
         ).toHaveLength(1);
      } finally {
         create.mockRestore();
         warn.mockRestore();
      }
   });

   it("re-opens only when a schema was made or the caller says a sync was added", async () => {
      const create = spyOn(
         storageAdmin,
         "createStorageSchemas",
      ).mockResolvedValue([]);
      try {
         const before = env.getEnvironmentMalloyConfig();
         await env.landSyncs(["shop"]);
         expect(env.getEnvironmentMalloyConfig()).toBe(before);
         await env.landSyncs(["shop"], { reopen: true });
         expect(env.getEnvironmentMalloyConfig()).not.toBe(before);
      } finally {
         create.mockRestore();
      }
   });

   it("opens nothing again for a pair it already landed, whatever pushed it", async () => {
      const create = spyOn(
         storageAdmin,
         "createStorageSchemas",
      ).mockResolvedValue(["shop"]);
      try {
         await env.landSyncs(["shop"], { reopen: true });
         expect(create).toHaveBeenCalledTimes(1);
         const reopened = env.getEnvironmentMalloyConfig();
         await env.landSyncs(["shop"]);
         await env.landSyncs(["shop"]);
         expect(create).toHaveBeenCalledTimes(1);
         expect(env.getEnvironmentMalloyConfig()).toBe(reopened);
      } finally {
         create.mockRestore();
      }
   });

   it("lands a schema again once its sync was dropped from a push and pushed back", async () => {
      const create = spyOn(
         storageAdmin,
         "createStorageSchemas",
      ).mockResolvedValue(["shop"]);
      try {
         env.setSyncs(["shop"]);
         await env.landSyncs(["shop"]);
         expect(create).toHaveBeenCalledTimes(1);
         // The schema is dropped while no sync names it, as an admin may.
         env.setSyncs([]);
         env.setSyncs(["shop"]);
         await env.landSyncs(["shop"]);
         expect(create).toHaveBeenCalledTimes(2);
      } finally {
         create.mockRestore();
      }
   });

   it("lands only the pairs it has not, and tries a pair whose create failed again", async () => {
      const create = spyOn(storageAdmin, "createStorageSchemas")
         .mockRejectedValueOnce(new Error("permission denied"))
         .mockResolvedValue([]);
      const warn = spyOn(logger, "warn").mockImplementation(
         (() => logger) as never,
      );
      try {
         await env.landSyncs(["shop"]);
         await env.landSyncs(["shop"]);
         await env.landSyncs(["shop"]);
         expect(create).toHaveBeenCalledTimes(2);
      } finally {
         create.mockRestore();
         warn.mockRestore();
      }
   });

   it("lands a destination's schemas again once the destination's configuration changes", async () => {
      const create = spyOn(
         storageAdmin,
         "createStorageSchemas",
      ).mockResolvedValue([]);
      try {
         await env.landSyncs(["shop"]);
         expect(create).toHaveBeenCalledTimes(1);
         await env.update({
            name: "env",
            storageDestinations: [
               {
                  name: "dest",
                  type: "ducklake",
                  ducklakeConnection: {
                     ...catalog,
                     destinationSchema: "extracts",
                  },
               },
            ],
         } as never);
         await env.landSyncs(["shop"]);
         expect(create).toHaveBeenCalledTimes(2);
      } finally {
         create.mockRestore();
      }
   });

   const managed = (readableSchemas: string[]) =>
      ({
         name: "lake",
         type: "ducklake",
         managed: true,
         ducklakeConnection: { ...catalog, readableSchemas },
      }) as ApiConnection;

   it("re-opens on the retry that finds a schema a failed attempt already made", async () => {
      const create = spyOn(storageAdmin, "createStorageSchemas")
         .mockRejectedValueOnce(new Error("lost the connection"))
         .mockResolvedValue([]);
      const warn = spyOn(logger, "warn").mockImplementation(
         (() => logger) as never,
      );
      try {
         const before = env.getEnvironmentMalloyConfig();
         await env.landSyncs(["shop"]);
         expect(env.getEnvironmentMalloyConfig()).toBe(before);
         // The schema exists now, so this create made nothing, but a connection attached before it cannot see it.
         await env.landSyncs(["shop"]);
         expect(env.getEnvironmentMalloyConfig()).not.toBe(before);
         // Settled: a further push opens nothing.
         const reopened = env.getEnvironmentMalloyConfig();
         await env.landSyncs(["shop"]);
         expect(env.getEnvironmentMalloyConfig()).toBe(reopened);
         expect(create).toHaveBeenCalledTimes(2);
      } finally {
         create.mockRestore();
         warn.mockRestore();
      }
   });

   it("does not remember a landing that finished after its sync was removed", async () => {
      const gate = Promise.withResolvers<string[]>();
      const create = spyOn(storageAdmin, "createStorageSchemas")
         .mockReturnValueOnce(gate.promise)
         .mockResolvedValue(["shop"]);
      try {
         const landing = env.landSyncs(["shop"]);
         env.setSyncs([]);
         // Already there, so nothing re-opens and the receipt is the only thing a stale landing could leave.
         gate.resolve([]);
         await landing;
         // Dropped while no sync named it, as an admin may; then the sync is back.
         env.setSyncs(["shop"]);
         await env.landSyncs(["shop"]);
         expect(create).toHaveBeenCalledTimes(2);
      } finally {
         create.mockRestore();
      }
   });

   it("lands a schema again once an admin drop that raced its landing has finished and forgotten it", async () => {
      const create = spyOn(
         storageAdmin,
         "createStorageSchemas",
      ).mockResolvedValue(["shop"]);
      try {
         await env.landSyncs(["shop"]);
         await env.landSyncs(["shop"]);
         expect(create).toHaveBeenCalledTimes(1);
         const lake = env.listApiConnections()[0];
         // Another catalog's drop leaves it alone.
         env.forgetLanded(
            {
               ...lake,
               ducklakeConnection: {
                  ...catalog,
                  catalog: { ...catalog.catalog, metadataSchema: "other" },
               },
            } as ApiConnection,
            "shop",
         );
         await env.landSyncs(["shop"]);
         expect(create).toHaveBeenCalledTimes(1);
         env.forgetLanded(lake, "Shop");
         await env.landSyncs(["shop"]);
         expect(create).toHaveBeenCalledTimes(2);
      } finally {
         create.mockRestore();
      }
   });

   it("keeps no receipt for a landing whose create ran while an admin drop was in flight and finished before it returned", async () => {
      const gate = Promise.withResolvers<string[]>();
      const issued = Promise.withResolvers<void>();
      const create = spyOn(storageAdmin, "createStorageSchemas")
         .mockImplementationOnce(() => {
            issued.resolve();
            return gate.promise;
         })
         .mockResolvedValue(["shop"]);
      try {
         const landing = env.landSyncs(["shop"]);
         await issued.promise;
         // The drop finishes after the create was issued and tells the environment to forget the schema.
         env.forgetLanded(env.listApiConnections()[0], "shop");
         // The create found the schema present (the drop was uncommitted), so it made nothing.
         gate.resolve([]);
         await landing;
         await env.landSyncs(["shop"]);
         expect(create).toHaveBeenCalledTimes(2);
      } finally {
         create.mockRestore();
      }
   });

   it("lands a schema again once its connection stops listing it and lists it again", async () => {
      const create = spyOn(
         storageAdmin,
         "createStorageSchemas",
      ).mockResolvedValue(["shop"]);
      try {
         await env.landSyncs(["shop"]);
         expect(create).toHaveBeenCalledTimes(1);
         // Unlisted, nothing protects the schema, so an admin may drop it.
         await env.update({ name: "env", connections: [managed([])] } as never);
         await env.landSyncs(["shop"]);
         await env.update({
            name: "env",
            connections: [managed(["shop"])],
         } as never);
         await env.landSyncs(["shop"]);
         expect(create).toHaveBeenCalledTimes(2);
      } finally {
         create.mockRestore();
      }
   });

   it("lands a schema again once its destination is removed and registered again", async () => {
      const create = spyOn(
         storageAdmin,
         "createStorageSchemas",
      ).mockResolvedValue(["shop"]);
      try {
         const destination = env.listStorageDestinations();
         await env.landSyncs(["shop"]);
         await env.update({ name: "env", storageDestinations: [] } as never);
         await env.update({
            name: "env",
            storageDestinations: destination,
         } as never);
         await env.landSyncs(["shop"]);
         expect(create).toHaveBeenCalledTimes(2);
      } finally {
         create.mockRestore();
      }
   });

   it("does nothing for a sync no managed connection lists", async () => {
      const create = spyOn(storageAdmin, "createStorageSchemas");
      try {
         await env.landSyncs(["unlisted"], { reopen: true });
         expect(create).not.toHaveBeenCalled();
      } finally {
         create.mockRestore();
      }
   });
});
