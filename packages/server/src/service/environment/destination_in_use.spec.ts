// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An environment update that would move a storage destination: refused, and
 * only for that destination, while a published version reads through it.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { DestinationInUseError, internalErrorToHttpError } from "../../errors";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { parseEnvironmentName } from "../core/identity";
import { EnvironmentStore } from "../server_root/environment_store";
import type { Environment } from "./environment";

const ENV = "lake_env";

type Entry = { destination?: string };
interface Internals {
   versionService: {
      registeredVersions(): Promise<unknown[]>;
      cache: { peek(packageName: string, versionId: string): unknown };
   };
   readRegisteredManifest(location: string): Promise<unknown>;
   runStoreBindingResolver?: (
      packageName: string,
      reader: { versionId?: string; owned?: string },
   ) => Promise<Record<string, Entry>>;
}

let root: string;
let store: EnvironmentStore;
let env: Environment;
let restoreSettings: () => void;

/** A storage destination whose catalog is never attached here. */
const lake = (
   name: string,
   {
      bucketUrl = "s3://lake/data",
      host = "catalog.test",
      password = "p",
      ...rest
   }: Record<string, string | undefined> = {},
) =>
   ({
      name,
      type: "ducklake",
      ducklakeConnection: {
         storage: {
            ...(bucketUrl ? { bucketUrl } : {}),
            s3Connection: {
               accessKeyId: "K",
               secretAccessKey: "s",
               ...(rest.endpoint ? { endpoint: rest.endpoint } : {}),
            },
         },
         catalog: {
            postgresConnection: {
               host,
               databaseName: rest.database ?? "lake",
               userName: "u",
               password,
            },
            ...(rest.metadataSchema
               ? { metadataSchema: rest.metadataSchema }
               : {}),
         },
         ...(rest.destinationSchema
            ? { destinationSchema: rest.destinationSchema }
            : {}),
      },
   }) as never;

beforeEach(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "destination-in-use-")),
   );
   fs.mkdirSync(path.join(root, "server"));
   restoreSettings = installSettings({
      cwd: path.join(root, "server"),
   }).restore;
   store = startedStore(new EnvironmentStore(path.join(root, "server")));
   await store.finishedInitialization;
   await store.addEnvironment({
      name: ENV,
      storageDestinations: [lake("a"), lake("b", { database: "other" })],
   });
   env = await store.getEnvironment(parseEnvironmentName(ENV));
});

afterEach(async () => {
   await env.closeAllConnections();
   await store.storageManager.close();
   restoreSettings();
   fs.rmSync(root, { recursive: true, force: true });
});

/** Registers `rows`; `manifests` are what their locations hold, an Error for one that cannot be read. */
function publish(
   rows: Record<string, unknown>[],
   manifests: Record<string, Entry[] | Error> = {},
) {
   const internals = env as unknown as Internals;
   spyOn(internals.versionService, "registeredVersions").mockResolvedValue(
      rows.map((row) => ({
         packageName: "sales",
         archived: false,
         hostOwned: false,
         manifestPath: null,
         ...row,
      })),
   );
   spyOn(internals, "readRegisteredManifest").mockImplementation(
      async (location) => {
         const held = manifests[location];
         if (held instanceof Error) throw held;
         return { tableNameManifest: {}, extractEntries: { ...held } };
      },
   );
}

async function refusalOf(update: Promise<unknown>) {
   const error = await update.then(
      () => undefined,
      (e: unknown) => e,
   );
   if (error === undefined) return undefined;
   expect(error).toBeInstanceOf(DestinationInUseError);
   return (error as DestinationInUseError).affectedVersions;
}

const patch = (...destinations: never[]) =>
   store.updateEnvironment(ENV, { storageDestinations: destinations });

const place = (name: string) => {
   const lakes = env.getStorageDestination(name).ducklakeConnection;
   return {
      bucketUrl: lakes?.storage?.bucketUrl,
      database: lakes?.catalog?.postgresConnection?.databaseName,
      password: lakes?.catalog?.postgresConnection?.password,
   };
};

const IN_A = { versionId: "1.0.0", manifestPath: "/m/a.json" };
const READS_A = { "/m/a.json": [{ destination: "a" }] };
const REFUSED = [{ packageName: "sales", versionId: "1.0.0" }];

describe("an update that moves a storage destination in use", () => {
   it("refuses that entry, and applies and stores the rest", async () => {
      publish([IN_A], READS_A);
      const refused = await refusalOf(
         store.updateEnvironment(ENV, {
            readme: "new",
            storageDestinations: [
               lake("a", { bucketUrl: "s3://moved", password: "rotated" }),
               lake("b", { database: "moved" }),
               lake("c", { database: "third" }),
            ],
         }),
      );
      expect(refused).toEqual(REFUSED);
      expect(place("a")).toEqual({
         bucketUrl: "s3://lake/data",
         database: "lake",
         password: "p",
      });
      expect(place("b").database).toBe("moved");
      expect(place("c").database).toBe("third");

      const repository = store.storageManager.getRepository();
      const row = await repository.getEnvironmentByName(ENV);
      expect(row?.description).toBe("new");
      const stored = await repository.listStorageDestinations(
         row?.id as string,
      );
      expect(stored.map((d) => d.name).sort()).toEqual(["a", "b", "c"]);
      expect(JSON.stringify(stored)).not.toContain("s3://moved");
   });

   it("answers 409 with the versions, for a create of the name too", async () => {
      publish([IN_A], READS_A);
      const moved = [lake("a", { database: "moved" })];
      for (const update of [
         () => patch(...moved),
         () => store.addEnvironment({ name: ENV, storageDestinations: moved }),
      ]) {
         const error = await update().then(
            () => undefined,
            (e: Error) => e,
         );
         const { status, json } = internalErrorToHttpError(error as Error);
         expect(status).toBe(409);
         expect(json).toMatchObject({
            reason: "DESTINATION_IN_USE",
            affectedVersions: REFUSED,
            retry: "none",
         });
      }
   });

   it("answers a dry run as the write, which then applies and stores nothing", async () => {
      publish([IN_A], READS_A);
      const body = {
         name: ENV,
         readme: "new",
         storageDestinations: [
            lake("a", { database: "moved" }),
            lake("c", { database: "third" }),
         ],
      };
      const stored = async () => {
         const repository = store.storageManager.getRepository();
         const row = await repository.getEnvironmentByName(ENV);
         return {
            row,
            destinations: await repository.listStorageDestinations(
               row?.id as string,
            ),
         };
      };
      const answerOf = (update: () => Promise<unknown>) =>
         update().then(
            () => undefined,
            (e: Error) => internalErrorToHttpError(e),
         );
      const before = await stored();
      const dry = [
         await answerOf(() => store.dryRunUpdateEnvironment(ENV, body)),
         await answerOf(() => store.dryRunAddEnvironment(body)),
      ];
      expect(await stored()).toEqual(before);
      expect(place("a").database).toBe("lake");
      expect(env.hasStorageDestination("c")).toBe(false);

      const written = await answerOf(() => store.updateEnvironment(ENV, body));
      expect(written?.status).toBe(409);
      expect(dry).toEqual([written, written]);
      // One text answers both, so it cannot say that this request applied anything.
      expect(JSON.stringify(written)).not.toContain("applied");
   });

   it("is a move by each part of the place", async () => {
      publish([IN_A], READS_A);
      for (const to of [
         { bucketUrl: "s3://moved" },
         { bucketUrl: "" },
         { endpoint: "minio.test:9000" },
         { database: "moved" },
         { metadataSchema: "moved" },
         { destinationSchema: "moved" },
      ]) {
         const refused = await refusalOf(patch(lake("a", to)));
         expect({ to, refused }).toEqual({ to, refused: REFUSED });
      }
   });

   it("takes a new password, a new server for the same files, and a removal", async () => {
      publish([IN_A], READS_A);
      expect(
         await refusalOf(
            patch(lake("a", { password: "rotated", host: "new.test" })),
         ),
      ).toBeUndefined();
      expect(place("a").password).toBe("rotated");
      expect(await refusalOf(patch())).toBeUndefined();
      expect(env.hasStorageDestination("a")).toBe(false);
   });

   it("refuses a new server where no files path is set", async () => {
      await patch(lake("a", { bucketUrl: "" }));
      publish([IN_A], READS_A);
      expect(
         await refusalOf(patch(lake("a", { bucketUrl: "", host: "new.test" }))),
      ).toEqual(REFUSED);
   });
});

describe("where a version's bound builds are", () => {
   const build = { address: "orders__x1", generation: 1, snapshot: 3 };
   /** What a package's extracts read of the environment now. */
   const now = () => {
      const extracts = env.extractEnvironment();
      const [destination] = extracts.destinationsOf!(
         extracts.destinationConfig(),
      );
      return {
         destination,
         places: extracts.placesOf!("sales", "1.0.0"),
      };
   };

   it("is kept from a bind that lands between the check of a move and the move", async () => {
      publish([]);
      const internals = env as unknown as Internals;
      spyOn(internals.versionService, "registeredVersions").mockImplementation(
         async () => {
            const { places, destination } = now();
            places.bound(build, destination);
            return [];
         },
      );
      expect(
         await refusalOf(patch(lake("a", { bucketUrl: "s3://moved" }))),
      ).toBeUndefined();
      const { places, destination } = now();
      expect(destination.ducklakeConnection?.storage?.bucketUrl).toBe(
         "s3://moved",
      );
      expect(places.elsewhere(build, destination)).toBe(true);
   });

   it("is compared with the settings a session was opened with, not the newest", async () => {
      const extracts = env.extractEnvironment();
      const before = extracts.destinationConfig();
      publish([]);
      await patch(lake("a", { bucketUrl: "s3://moved" }));
      const bucketOf = (config: typeof before) =>
         extracts.destinationsOf!(config)[0].ducklakeConnection?.storage
            ?.bucketUrl;
      expect(bucketOf(before)).toBe("s3://lake/data");
      expect(bucketOf(extracts.destinationConfig())).toBe("s3://moved");
   });

   it("is forgotten when the version is deleted", () => {
      const { places, destination } = now();
      places.bound(build, destination);
      expect(now().places.size).toBe(1);
      (
         env as unknown as {
            applyToSlot(name: string, id: string, event: object): void;
         }
      ).applyToSlot("sales", "1.0.0", { type: "delete" });
      expect(now().places.size).toBe(0);
   });
});

describe("the versions that read through a destination", () => {
   const move = () => refusalOf(patch(lake("a", { database: "moved" })));

   it("are not an archived one, nor one that reads another destination", async () => {
      publish(
         [
            { ...IN_A, archived: true },
            { versionId: "2.0.0", manifestPath: "/m/b.json" },
            { versionId: "3.0.0" },
         ],
         { ...READS_A, "/m/b.json": [{ destination: "b" }, {}] },
      );
      expect(await move()).toBeUndefined();
      expect(place("a").database).toBe("moved");
   });

   it("count one whose manifest cannot be read, and name each once", async () => {
      publish([IN_A, IN_A, { versionId: "2.0.0", manifestPath: "/m/x.json" }], {
         ...READS_A,
         "/m/x.json": new Error("timed out"),
      });
      expect(await move()).toEqual([
         ...REFUSED,
         { packageName: "sales", versionId: "2.0.0" },
      ]);
   });

   it("count one by the run this server's store serves it", async () => {
      publish([
         { versionId: "1.0.0" },
         { versionId: "2.0.0" },
         { versionId: "3.0.0", hostOwned: true },
      ]);
      (env as unknown as Internals).runStoreBindingResolver = async (
         _package,
         { owned },
      ): Promise<Record<string, Entry>> =>
         owned && owned !== "2.0.0" ? { x: { destination: "a" } } : {};
      expect(await move()).toEqual(REFUSED);
   });

   it("count a loaded one by what it is bound to", async () => {
      publish([{ versionId: "1.0.0", hostOwned: true }]);
      spyOn(
         (env as unknown as Internals).versionService.cache,
         "peek",
      ).mockReturnValue({
         materialization: () => ({
            boundTables: () => ({
               boundExtractEntries: () => [{ destination: "a" }],
            }),
         }),
      });
      expect(await move()).toEqual(REFUSED);
   });
});
