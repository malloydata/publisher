// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Connection } from "@malloydata/malloy";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "fs";
import { Impersonated } from "google-auth-library";
import * as os from "os";
import * as path from "path";
import { installSettings } from "../../../test_helpers/settings_env";
import { getSchemasForConnection } from "../db_utils";
import { BIGQUERY, createBigQueryClient } from "./bigquery";
import type { ApiConnection, NamedConnection } from "./types";

/**
 * BigQuery schema discovery authenticates as the connection's queries do
 * (#1164). It used to fall back to Application Default Credentials only when
 * the connection block was empty, so a connection on ADC or workload identity
 * that named a project or a location ran queries and answered 500 on every
 * schema listing.
 *
 * No case reaches a network. GOOGLE_APPLICATION_CREDENTIALS names either a
 * file that does not exist, which google-auth refuses before any request, or
 * a service-account key nothing signs with.
 */

const saved = process.env.GOOGLE_APPLICATION_CREDENTIALS;
let dir: string;
let restoreSettings: () => void;

beforeAll(() => {
   restoreSettings = installSettings().restore;
   dir = mkdtempSync(path.join(os.tmpdir(), "bigquery-discovery-spec-"));
});

afterEach(() => {
   if (saved === undefined) delete process.env.GOOGLE_APPLICATION_CREDENTIALS;
   else process.env.GOOGLE_APPLICATION_CREDENTIALS = saved;
});

afterAll(() => {
   restoreSettings();
   rmSync(dir, { recursive: true, force: true });
});

const bigquery = (
   settings: NonNullable<ApiConnection["bigqueryConnection"]>,
): NamedConnection => ({
   name: "probe",
   type: "bigquery",
   bigqueryConnection: settings,
});

/** A Malloy connection discovery never reaches before its client fails. */
const unused = {
   dialectName: "standardsql",
   name: "probe",
} as unknown as Connection;

async function messageOf(promise: Promise<unknown>): Promise<string> {
   try {
      await promise;
   } catch (error) {
      return error instanceof Error ? error.message : String(error);
   }
   return "(resolved)";
}

describe("BigQuery schema discovery without a key", () => {
   const settings = { defaultProjectId: "data-project", location: "US" };

   it("runs queries on ambient credentials: no key, no auth client", () => {
      const entry = BIGQUERY.coreEntry(bigquery(settings), "/unused");
      expect(entry).toMatchObject({
         is: "bigquery",
         projectId: "data-project",
         location: "US",
      });
      expect(entry.serviceAccountKey).toBeUndefined();
      expect(entry.authClient).toBeUndefined();
   });

   it("lists schemas on the same ambient credentials, in the connection's project", async () => {
      const client = await createBigQueryClient(bigquery(settings));
      expect(client.projectId).toBe("data-project");
      const auth = (
         client as unknown as {
            authClient: { cachedCredential: unknown; jsonContent: unknown };
         }
      ).authClient;
      expect(auth.cachedCredential).toBeNull();
      expect(auth.jsonContent).toBeNull();
   });

   it("reaches Application Default Credentials, not a refusal of its own", async () => {
      const absent = path.join(dir, "absent.json");
      process.env.GOOGLE_APPLICATION_CREDENTIALS = absent;
      const message = await messageOf(
         getSchemasForConnection(bigquery(settings), unused),
      );
      expect(message).toStartWith(
         "Failed to get schemas for BigQuery connection probe: ",
      );
      expect(message).not.toContain("BigQuery connection is required");
      // google-auth's own words for the ADC file it tried to read.
      expect(message).toContain(absent);
   });

   it("lists the billing project when the connection names no other", async () => {
      const client = await createBigQueryClient(
         bigquery({ billingProjectId: "billing-project" }),
      );
      expect(client.projectId).toBe("billing-project");
   });
});

describe("BigQuery schema discovery under impersonation", () => {
   const target = "viewer@tenant-project.iam.gserviceaccount.com";
   const settings = {
      impersonateServiceAccount: target,
      billingProjectId: "billing-project",
      defaultProjectId: "data-project",
   };

   it("runs as the impersonated account, never the ambient credential beside it", async () => {
      // A usable ambient credential is present, so a fallback would succeed:
      // the client must still carry the impersonated identity.
      const keyFile = path.join(dir, "ambient.json");
      writeFileSync(
         keyFile,
         JSON.stringify({
            type: "service_account",
            project_id: "ambient-project",
            client_email: "publisher@ambient-project.iam.gserviceaccount.com",
            private_key:
               "-----BEGIN PRIVATE KEY-----\nunused\n-----END PRIVATE KEY-----\n",
         }),
      );
      process.env.GOOGLE_APPLICATION_CREDENTIALS = keyFile;

      const client = await createBigQueryClient(bigquery(settings));
      const credential = (
         client as unknown as { authClient: { cachedCredential: unknown } }
      ).authClient.cachedCredential;
      expect(credential).toBeInstanceOf(Impersonated);
      expect(
         (credential as unknown as { targetPrincipal: string }).targetPrincipal,
      ).toBe(target);
      expect(client.projectId).toBe("data-project");
   });

   it("refuses a key beside impersonation before any client, as the query path does", async () => {
      const message = await messageOf(
         createBigQueryClient(
            bigquery({ ...settings, serviceAccountKeyJson: "{}" }),
         ),
      );
      expect(message).toContain(
         "sets impersonateServiceAccount and serviceAccountKeyJson",
      );
   });
});
