// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A host that names the manifest of a version's extracts again: with the same entries
 * nothing is bound again, and after an edit of their storage destination the version
 * answers as a bind in full has it. The stored tables' side is in
 * same_manifest_bind.component.spec.ts.
 *
 * Needs PUBLISHER_TEST_POSTGRES_URL, for the extracts' catalog.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { VersionRef } from "../../src/service/core/identity";
import { runStoreBindingResolverFor } from "../../src/service/materialization";
import type { ManifestEntry } from "../../src/service/materialization/domain/types";
import { withModel } from "../../src/service/package/load_package";
import type {
   VersionBindingStore,
   VersionContractStore,
} from "../../src/storage/DatabaseInterface";
import {
   type ExtractEnvironment,
   openExtractEnvironment,
} from "../../src/test_helpers/conformance/extract_runner";
import { answerTo } from "../../src/test_helpers/every_query";
import { runToSettled } from "../../src/test_helpers/materialization_service_harness";
import { writePackageFiles } from "../../src/test_helpers/temp_package";

const postgresUrl = process.env.PUBLISHER_TEST_POSTGRES_URL;
const PKG = "copies";
const V1 = "1.0.0";
const V2 = "1.1.0";
type Entries = Record<string, ManifestEntry>;

/** Both versions have `same`, and each an `own` of its own. */
const model = (where: string) => `#(extract) into="credible.same_copy"
query: same is pg.table('public.orders') -> { select: id, amount }
#(extract) into="credible.own_copy"
query: own is pg.table('public.orders') -> { where: ${where}; select: id, amount }
source: by_same is same extend { measure: total is amount.sum() }
source: by_own is own extend { measure: total is amount.sum() }
`;

describe.skipIf(!postgresUrl)("the manifest of a version's extracts", () => {
   let x: ExtractEnvironment;
   let built: Record<string, Entries>;
   const versions = () => x.environment.getVersionService()!;
   const copy = (version = V1) => versions().cache.peek(PKG, version)!;
   const fileOf = (version: string) =>
      path.join(x.dataPath, "..", `manifest-${version}.json`);

   /** Writes the version's manifest, and names it as a host does. */
   const put = (
      entries: Entries,
      { version = V1, builtAt = "2026-12-01" } = {},
   ) => {
      fs.writeFileSync(
         fileOf(version),
         JSON.stringify({ builtAt, strict: false, entries }),
      );
      return versions().setManifest(PKG, version, fileOf(version));
   };
   const ask = async (source: string, version = V1) =>
      withModel(
         (await versions().getLoaded(PKG, version))!.loaded,
         "m.malloy",
         (m) => answerTo(m!, `run: ${source} -> { aggregate: total }`),
      );
   const from = (total: string) => ({
      rows: [expect.stringContaining(total)],
      servedFrom: "extract",
   });

   /** A host's run: `generation` of each extract of the version. */
   const hostRun = async (version: string, generation: number) => {
      const run = await runToSettled(
         x.service,
         x.repository,
         "e1",
         PKG,
         120_000,
         {
            versionId: VersionRef.parse(version),
            buildInstructions: copy(version)
               .getExtractPlan()
               .map(({ address, destination }) => ({
                  sourceEntityId: address,
                  materializedTableId: `${address}-g${generation}`,
                  physicalTableName: `${address}__g${generation}`,
                  destination: destination!.name,
                  generation,
                  extract: {},
               })),
         } as never,
      );
      expect([run.status, run.manifest?.failures ?? {}]).toEqual([
         "MANIFEST_FILE_READY",
         {},
      ]);
      return run.manifest!.entries as unknown as Entries;
   };

   beforeAll(async () => {
      x = await openExtractEnvironment({
         postgresUrl: postgresUrl!,
         postgresOrigin: true,
      });
      await x.origin(
         "CREATE TABLE public.orders (id bigint, amount numeric(12,2))",
         "INSERT INTO public.orders VALUES (1, 10.00), (2, 20.00)",
      );
      const { environment, repository } = x;
      environment.setRunStoreBindingResolver(
         runStoreBindingResolverFor(repository, "env-1"),
      );
      environment.bindVersions(repository, "env-1", {
         downloaderFor: (_name, location) => async (staging) => {
            await fs.promises.cp(location, staging, { recursive: true });
         },
         contracts: repository as VersionContractStore,
         bindings: repository as VersionBindingStore,
      });
      built = {};
      // Both build `same`, whose generations are written once.
      for (const [version, where, generation] of [
         [V1, "id = 1", 1],
         [V2, "id = 2", 2],
      ] as const) {
         const source = path.join(x.dataPath, "..", `files-${version}`);
         writePackageFiles(
            source,
            { "m.malloy": model(where) },
            { manifest: { name: PKG, version } },
         );
         await versions().publish(
            PKG,
            (staging) => fs.promises.cp(source, staging, { recursive: true }),
            { sourceLocation: source, promotion: "on-publish" },
         );
         built[version] = await hostRun(version, generation);
         await put(built[version], { version });
      }
   }, 300_000);
   afterAll(() => x?.close());

   it("is not bound again with the same entries, in either version", async () => {
      for (const [version, own] of [
         [V1, "10"],
         [V2, "20"],
      ] as const) {
         const before = copy(version);
         expect(await put(built[version]!, { version })).toBe(before);
         expect(
            await put(built[version]!, { version, builtAt: "2026-12-02" }),
         ).toBe(before);
         const reversed = Object.fromEntries(
            Object.entries(built[version]!).reverse(),
         );
         expect(Object.keys(reversed)).not.toEqual(
            Object.keys(built[version]!),
         );
         expect(await put(reversed, { version })).toBe(before);
         expect(await ask("by_same", version)).toMatchObject(from("30"));
         expect(await ask("by_own", version)).toMatchObject(from(own));
      }
   }, 60_000);

   it("binds another generation in the version whose manifest has it, and in no other", async () => {
      const other = copy(V2);
      const before = copy(V1);
      await x.origin("INSERT INTO public.orders VALUES (3, 30.00)");
      const next = await hostRun(V1, 3);
      expect(await put(next)).not.toBe(before);
      expect(await ask("by_same")).toMatchObject(from("60"));
      expect(await ask("by_same", V2)).toMatchObject(from("30"));
      expect(await put(built[V2]!, { version: V2 })).toBe(other);
      expect(await ask("by_same", V2)).toMatchObject(from("30"));
      built[V1] = next;
   }, 120_000);

   it("answers as a bind in full does after an edit of the destination", async () => {
      const edit = (storageDestinations: unknown) =>
         x.environment.update({ name: "e1", storageDestinations } as never);
      const stored = structuredClone(
         (x.environment as unknown as { destinations: object[] }).destinations,
      );
      const before = copy();
      // Its host sends the same list again.
      await edit(stored);
      expect(await put(built[V1]!)).toBe(before);

      // Without the destination no copy is read, and the answer says what is missing.
      await edit([]);
      const without = await put(built[V1]!);
      expect(without).not.toBe(before);
      expect(await ask("by_same")).toMatchObject({
         refused: {
            message: expect.stringContaining(
               "extract-destination-unconfigured",
            ),
         },
      });

      await edit(stored);
      const again = await put(built[V1]!);
      expect(again).not.toBe(without);
      expect(await ask("by_same")).toMatchObject(from("60"));
      expect(await put(built[V1]!)).toBe(again);
   }, 120_000);
});
