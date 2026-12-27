// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A SAS attachment's token is the server's credential. An Azure listing
 * answers the URL it read, as the REST table listing and the MCP
 * search_database_schema tool both pass it on, without that token.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { ContainerClient } from "@azure/storage-blob";
import type { Connection } from "@malloydata/malloy";
import type { components } from "../../api";
import { listTablesForSchema } from "./db_utils";

type ApiConnection = components["schemas"]["Connection"];

const TOKEN = "sv=2024-01-01&se=2030-01-01&sig=S3CRETSIG";
const CONTAINER = "https://acct.blob.core.windows.net/data";

const connection: ApiConnection = {
   name: "lake",
   type: "duckdb",
   duckdbConnection: {
      attachedDatabases: [
         {
            name: "azure_db",
            type: "azure",
            azureConnection: {
               authType: "sas_token",
               sasUrl: `${CONTAINER}/raw/*.parquet?${TOKEN}`,
            },
         },
      ],
   },
} as ApiConnection;

describe("an Azure listing that finds no data files", () => {
   let listing: { mockRestore(): void } | undefined;
   beforeEach(() => {
      listing = spyOn(
         ContainerClient.prototype,
         "listBlobsFlat",
      ).mockImplementation((() =>
         (async function* () {})()) as unknown as ContainerClient["listBlobsFlat"]);
   });
   afterEach(() => listing?.mockRestore());

   for (const [what, schemaName, shown] of [
      ["an attachment named", "azure_db", `${CONTAINER}/raw/*.parquet`],
      [
         "a URL inside the attachment, which the server signs",
         `${CONTAINER}/other/`,
         `${CONTAINER}/other/`,
      ],
   ] as const) {
      it(`answers ${what} without its SAS token`, async () => {
         const tables = await listTablesForSchema(
            connection,
            schemaName,
            {} as Connection,
         );
         expect(tables).toEqual([{ resource: shown, columns: [] }]);
         expect(JSON.stringify(tables)).not.toContain("sig=");
         expect(JSON.stringify(tables)).not.toContain("S3CRETSIG");
      });
   }
});
