// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Today's value of the hashes the hash primitives (service/address/digest.ts,
 * docs/design/hashing.md) carry that no golden pins, over fixed inputs; the
 * design note names the ones still unpinned. A hash that moves onto
 * the primitives keeps its value: a changed pin here is a changed value, and
 * a value that is persisted, sent or part of a name never changes in a
 * refactor.
 *
 * The literals were captured from the code before it moved.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { contentHashOf } from "./controller/report.controller";
import { fileTextDigests } from "./service/package/load/job_files";
import { schemaFingerprint } from "./retrieval/index/schema_index";
import { sourceSummaryInputHash } from "./retrieval/index/source_summaries";
import { sha256 as textSha256 } from "./retrieval/index/vectors";
import { sourceSummaryPromptHash } from "./retrieval/llm/prompts/source_summary";
import { readDefinitionOf } from "./retrieval/model/catalog";
import type { ResolvedRequest } from "./retrieval/model/types";
import { resultKey } from "./retrieval/search/pages";
import { localPackageFingerprint } from "./service/package/configured_publish_retry";
import {
   attachmentDigest,
   azureSecretName,
} from "./service/connections/connection";
import { setupIdentity } from "./service/duckdb/duckdb_lockdown";
import { computeSqlFingerprint } from "./service/entities/dim_index_entity_id";
import { manifestBindKey } from "./service/environment/environment";
import { extractTextDigest } from "./service/extracts/extract_scan";
import { generatedTableName } from "./service/extracts/storage_rewrite";
import { sameContractInputs } from "./service/inputs/contract";
import { loadFindingId } from "./service/inputs/binding_check";
import { contractDigest } from "./service/address/contract_digest";
import { parseContract } from "./service/materialization/domain/column_contract";
import { materializeTableName } from "./service/materialization/plan/materialize_plan";
import { rollupName } from "./service/materialization/plan/rollup_plan";
import { queryKey } from "./service/materialization/reads/stored_upstream";
import {
   boundedDeclaration,
   canonicalSha,
   computeSourceContentSha,
} from "./service/core/package_revision";
import { pgAttachSecretName } from "./service/connections/postgres_conninfo";
import { workloadShapeOf } from "./service/governance/workload_shape";
import { testFileURL } from "./test_helpers/test_file_url";
import type { ModelDef } from "@malloydata/malloy";

const request: ResolvedRequest = {
   givens: { region: "west", b: 2 } as unknown as ResolvedRequest["givens"],
   pureSourceListing: false,
   environmentName: "prod",
   packageName: "sales",
   modelPath: "m.malloy",
   kinds: new Set(["dimension"]),
   searches: [
      {
         targetIndex: 0,
         targetType: "dimension",
         text: "region",
      } as ResolvedRequest["searches"][number],
   ],
   valueSearches: [],
   filterParams: { z: ["1"], a: "2" },
   listingOnly: false,
   includeCode: false,
   unsupported: [],
   limit: 10,
   offset: 0,
   entityOffset: 0,
};

/** Each pinned hash: its name, how to compute it over a fixed input, and the value it had. */
const PINS: [string, () => unknown | Promise<unknown>, unknown][] = [
   [
      "report expectedHash",
      () => contentHashOf("source: a is b\n"),
      "71174654680780dcee4e05698dfdac33f8a76fb6ac95a3ea0ce8ac88cf14eec3",
   ],
   [
      "retrieval text sha256 (embedded rows, keyphrase inputs)",
      () => textSha256("prompt é"),
      "9693a36fb4a73755ce5cd8807b7fb9804ea668a887fb01480337fb1d0c31690a",
   ],
   [
      "source summary prompt hash",
      () => sourceSummaryPromptHash("Be brief."),
      "61290a829433c5a230dbe0590a5decee8ad85c99db8ff2f68b266d8fb8e1812e",
   ],
   [
      "source summary input hash",
      () =>
         sourceSummaryInputHash(
            { source: "s", modelPath: "m", hasDoc: true, prompt: "p" },
            { promptHash: "ph", modelId: "model" },
         ),
      "727709520479d94895de09333e5d864e1ed9e8cd98cfae230fe8690b6161ad37",
   ],
   [
      "get_context result key",
      () => resultKey(request),
      "ce99a7a8613a316a25443bec4ca070823f0196871d8965383e860c3c24b02ca4",
   ],
   [
      "schema fingerprint",
      () =>
         schemaFingerprint([
            {
               resource: "s.t",
               columns: [
                  { name: "a", type: "INT" },
                  { name: "b", type: undefined },
               ],
            },
            { resource: "s.a", columns: [] },
         ] as unknown as Parameters<typeof schemaFingerprint>[0]),
      "0ed5faafc429f835e38b9c2988958bf69fdce72d440040fa55da65d399719b32",
   ],
   [
      "value read definition",
      () =>
         readDefinitionOf(
            {
               contents: {
                  s: {
                     type: "table",
                     name: "s",
                     location: { url: testFileURL("x") },
                     fields: [
                        { name: "b", type: "string" },
                        { name: "a", type: "number" },
                     ],
                  },
               },
            } as unknown as ModelDef,
            "s",
         ),
      "8f263c9c1e2a30dc4bd7007f5fa855bb191e730bbcb25b499305ab1c4a83fafa",
   ],
   [
      "workload shape key",
      () =>
         workloadShapeOf({
            query: { pipeline: [{ type: "reduce", queryFields: [] }] },
            modelDef: undefined,
            source: "orders",
         })?.key,
      "fd3ff34fa00b5baf",
   ],
   [
      "source content sha",
      () =>
         computeSourceContentSha(
            new Map([
               ["b.malloy", "bb"],
               ["a.malloy", "aa"],
            ]),
            "extra",
         ),
      "057282b28827f4b7bf14a11f2e4a045cf233df36acc13394cac0e5a6c526cadc",
   ],
   [
      "canonical sha",
      () => canonicalSha({ b: [1, { d: 1, c: 2 }], a: "x" }),
      "9df6720e995f95a9e407bf04ed307e038c1f78fd563b0835d3f4671a60532ac3",
   ],
   [
      "manifest declaration sha",
      () =>
         boundedDeclaration({
            skillSets: [{ name: "s", skills: ["x"] }],
            workflows: { w: { instructions: "i.md" } },
         }).sha,
      "5d244d64875a9857d25d6c18fb4b1d26d555148c5431ae576f896f936557c9ee",
   ],
   [
      "postgres attach secret name",
      () => pgAttachSecretName("my-db.x"),
      "pg_attach_my_db_x_fee07130a856",
   ],
   [
      "manifest bind key",
      () =>
         manifestBindKey(
            "gs://b/m.json",
            "1.0.0",
            { z: { t: "a" }, a: 1 },
            { e: { table: "x", dataAsOf: "2026" } },
            { d: { kind: "gcs" } },
         ),
      '{"entries":"d5946728747a516895ffcf5e3bc3b0f07a1834c5b6eeec87bc7594c2039ac477","manifestLocation":"gs://b/m.json","versionId":"1.0.0"}',
   ],
   [
      "attachment digest",
      () => attachmentDigest({ b: 1, a: { d: [1, { y: 1, x: 2 }], c: null } }),
      "ec0d633a616b80f7bf18f6886920b78c181aba38613f7f2b6734754efec9e3c0",
   ],
   [
      "azure attachment secret name",
      () => azureSecretName({ environment: "envA", connection: "az" }, "p3"),
      "secret_azure_envA_az_p3_66c1c1d384ab",
   ],
   [
      "duckdb setup identity",
      () => setupIdentity({ b: 1, a: { d: [1, { y: 1, x: 2 }] } }),
      '{"a":{"d":[1,{"x":2,"y":1}]},"b":1}',
   ],
   [
      "index sql fingerprint",
      () => computeSqlFingerprint("SELECT 1"),
      "e004ebd5b5532a4b85984a62f8ad48a81aa3460c1ca07701f386135d72cdecf5",
   ],
   [
      "extract text digest",
      () => extractTextDigest("source: a is b"),
      "e972b661a2c1da5cfda85086472ddf9b3843742aceda53a91c63e7378921e543",
   ],
   [
      "file text digests",
      () =>
         Object.values(
            fileTextDigests({
               texts: new Map([
                  [new URL(testFileURL("p", "a.malloy")), "source: a is b"],
                  [new URL("internal://x"), "y"],
               ]),
            } as unknown as Parameters<typeof fileTextDigests>[0]),
         ),
      ["e972b661a2c1da5cfda85086472ddf9b3843742aceda53a91c63e7378921e543"],
   ],
   [
      "storage= generated table name",
      () => generatedTableName("dir/model.malloy", { name: "t", parent: "p" }),
      "model__p__t__435c",
   ],
   [
      "load finding id",
      () =>
         loadFindingId({
            environment: "prod",
            package: "sales",
            versionId: "1.0.0",
            scope: "input",
            code: "input-retyped",
            subject: "orders",
            location: { file: "m.malloy", line: 3, character: 4 },
            connection: "pg",
         }),
      "acc4ddcb9a70b6b6",
   ],
   [
      "contract digest",
      () =>
         contractDigest(
            parseContract({
               v: 1,
               dialect: "duckdb",
               columns: [
                  {
                     name: "n",
                     nativeType: "varchar",
                     collation: "binary",
                     compare: "exact",
                     gateExact: true,
                  },
                  { name: "m", nativeType: "INTEGER", compare: "none" },
               ],
            })!,
         ),
      "6ef263ea9be7a243402cc4a23cd78518",
   ],
   [
      "materialize table name",
      () => materializeTableName("my source"),
      "my_source_12c1bdb9",
   ],
   [
      "rollup name",
      () =>
         rollupName("orders", "orders@m.malloy", ["region", "dt"], {
            namespace: "ns",
         }),
      "orders__rollup__region_dt__3bc1b5bb",
   ],
   [
      "stored upstream query key",
      () => queryKey({ b: 1, a: [2] }),
      "cCmwMdAepl1sykiya1Cc1JErPz92vPIZNAcvjEHlxHM=",
   ],
   [
      "contract inputs compare",
      () =>
         sameContractInputs(
            { inputs: { b: 1, a: { d: 2, c: 3 } } } as never,
            { inputs: { a: { c: 3, d: 2 }, b: 1 } } as never,
         ),
      true,
   ],
   [
      "local package fingerprint",
      async () => {
         const root = fs.mkdtempSync(
            path.join(os.tmpdir(), "publisher-hash-pins-"),
         );
         try {
            fs.writeFileSync(path.join(root, "a.malloy"), "x");
            fs.mkdirSync(path.join(root, "d"));
            fs.writeFileSync(path.join(root, "d", "b.malloynb"), "yy");
            fs.writeFileSync(path.join(root, "c.txt"), "z");
            const at = new Date("2026-01-02T03:04:05Z");
            fs.utimesSync(path.join(root, "a.malloy"), at, at);
            fs.utimesSync(path.join(root, "d", "b.malloynb"), at, at);
            return await localPackageFingerprint(root);
         } finally {
            fs.rmSync(root, { recursive: true, force: true });
         }
      },
      // The path is `path.relative`'s, so its separator is the platform's.
      process.platform === "win32"
         ? "be2146848d3d23754c220dff808b6a7aeda8d7759c9a0441e343d60d0cce9c6d"
         : "c6759ef82e06709e9434e5959c7f468004d67c659af5e0380bb79bdf99da3399",
   ],
];

describe("hash values are pinned", () => {
   for (const [name, compute, value] of PINS) {
      it(name, async () => {
         expect(await compute()).toEqual(value);
      });
   }
});
