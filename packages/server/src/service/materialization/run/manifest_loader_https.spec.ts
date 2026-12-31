// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import * as path from "path";
import {
   classifyFetchFailure,
   HttpFetchError,
} from "../../package_sources/https_fetch";
import { logger } from "../../../logger";
import { restoredSpies } from "../../../test_helpers/restored_spies";
import {
   SIGNATURE,
   SIGNED_ORIGIN,
   startSignedArchiveServer,
   type SignedArchiveServer,
} from "../../../test_helpers/signed_archive_server";
import {
   fetchManifestEntries,
   ManifestFetchTimeoutError,
   ManifestUnusableError,
   MANIFEST_HTTPS_FOR_TESTS,
} from "./manifest_loader";

/**
 * A build manifest read from a signed https URL: the credential reaches the
 * network and nothing else. The fetch is the real one against a local server.
 */

const spied = restoredSpies();

const FIXTURE_ZIP = path.join(
   __dirname,
   "../../../../tests/fixtures/publish-locations/zips/sales-1.0.0.zip",
);
const SIGNED = `${SIGNED_ORIGIN}/manifest.json?sig=${SIGNATURE}&exp=9#frag`;
const NAMED = `${SIGNED_ORIGIN}/manifest.json`;

let server: SignedArchiveServer;
const originalFetch = MANIFEST_HTTPS_FOR_TESTS.fetch;

beforeAll(() => {
   server = startSignedArchiveServer(FIXTURE_ZIP);
   MANIFEST_HTTPS_FOR_TESTS.fetch = server.fetch;
});

afterAll(() => {
   MANIFEST_HTTPS_FOR_TESTS.fetch = originalFetch;
   server.stop();
});

afterEach(() => {
   server.requested.length = 0;
});

function capturedLogs(): () => string {
   const calls: unknown[][] = [];
   for (const level of ["debug", "info", "warn", "error"] as const) {
      spied(logger, level).mockImplementation(((...args: unknown[]) => {
         calls.push(args);
         return logger;
      }) as never);
   }
   return () => JSON.stringify(calls);
}

async function failure(promise: Promise<unknown>): Promise<Error> {
   const error = await promise.then(
      () => undefined,
      (err: unknown) => err,
   );
   expect(error).toBeInstanceOf(Error);
   return error as Error;
}

describe("fetchManifestEntries over https", () => {
   it("reads a signed URL, and names and logs it without its credential", async () => {
      const logs = capturedLogs();

      const fetched = await fetchManifestEntries(SIGNED);

      expect(fetched.digest).toMatch(/^[0-9a-f]{64}$/);
      expect(server.requested).toEqual([
         `/manifest.json?sig=${SIGNATURE}&exp=9`,
      ]);
      expect(JSON.stringify(fetched)).not.toContain(SIGNATURE);
      expect(logs()).not.toContain(SIGNATURE);
   });

   it("reads an Azure SAS link as a signed https URL, through the guarded fetch and never the Azure identity, naming and logging it without the SAS", async () => {
      const logs = capturedLogs();
      const sas = `https://acct.blob.core.windows.net/manifest.json?sv=2024&sig=${SIGNATURE}`;

      const fetched = await fetchManifestEntries(sas);

      expect(fetched.digest).toMatch(/^[0-9a-f]{64}$/);
      expect(server.requested).toEqual([
         `/manifest.json?sv=2024&sig=${SIGNATURE}`,
      ]);
      const denied = await failure(
         fetchManifestEntries(sas.replace(SIGNATURE, "wrong")),
      );
      expect(denied.message).toContain(
         "https://acct.blob.core.windows.net/manifest.json",
      );
      expect(
         JSON.stringify([denied.message, denied.cause, logs()]),
      ).not.toMatch(/sig=|sv=/);
   });

   it("keeps a refusal's status for the bind to classify, a 404 alone being nothing there", async () => {
      // An expired signature answers 403: the bind's classifier answers it 400, as it does a 404.
      const refused = await failure(
         fetchManifestEntries(`${SIGNED_ORIGIN}/denied.zip?sig=${SIGNATURE}`),
      );
      expect(refused).not.toBeInstanceOf(ManifestUnusableError);
      expect(refused).toBeInstanceOf(HttpFetchError);
      expect(refused).toMatchObject({ status: 403 });
      expect(classifyFetchFailure(refused)).toBe("refused");
      const absent = await failure(
         fetchManifestEntries(`${SIGNED_ORIGIN}/absent.json?sig=${SIGNATURE}`),
      );
      expect(absent).toBeInstanceOf(ManifestUnusableError);
      expect((absent as ManifestUnusableError).problem).toBe("not_found");
      for (const error of [refused, absent]) {
         expect(JSON.stringify([error.message, error.cause])).not.toContain(
            SIGNATURE,
         );
      }
      expect(refused.message).toContain(`${SIGNED_ORIGIN}/denied.zip`);
   });

   it("fails a transport error as a plain error naming the location without its query, which a bind answers MANIFEST_UNAVAILABLE", async () => {
      for (const code of ["ERR_ADDRESS_FORBIDDEN", "ENOTFOUND", "ETIMEDOUT"]) {
         MANIFEST_HTTPS_FOR_TESTS.fetch = async () => {
            throw Object.assign(new TypeError("fetch failed"), {
               cause: Object.assign(new Error(`${code} ${SIGNED}`), { code }),
            });
         };
         try {
            const error = await failure(fetchManifestEntries(SIGNED));
            expect(error).not.toBeInstanceOf(ManifestUnusableError);
            expect(error.message).toBe(
               `Could not download the build manifest from ${NAMED}: ${code}`,
            );
         } finally {
            MANIFEST_HTTPS_FOR_TESTS.fetch = server.fetch;
         }
      }
   });

   it("fails a redirect to a non-https location and a redirect loop as plain errors naming the location without its query", async () => {
      for (const [file, text] of [
         ["to-http", "non-https"],
         ["loop", "too many redirects"],
      ]) {
         const error = await failure(
            fetchManifestEntries(
               `${SIGNED_ORIGIN}/${file}.zip?sig=${SIGNATURE}`,
            ),
         );
         expect(error).not.toBeInstanceOf(ManifestUnusableError);
         expect(error.message).toContain(`${SIGNED_ORIGIN}/${file}.zip`);
         expect(error.message).toContain(text);
         expect(error.message).not.toContain(SIGNATURE);
      }
   });

   it("refuses a manifest over its size limit as not a manifest, naming no credential", async () => {
      const limit = MANIFEST_HTTPS_FOR_TESTS.maxBytes;
      MANIFEST_HTTPS_FOR_TESTS.maxBytes = 5;
      try {
         const error = await failure(fetchManifestEntries(SIGNED));
         expect(error).toBeInstanceOf(ManifestUnusableError);
         expect((error as ManifestUnusableError).problem).toBe("invalid");
         expect(error.message).toContain(`${NAMED} is over the 5-byte limit`);
         expect(error.message).not.toContain(SIGNATURE);
      } finally {
         MANIFEST_HTTPS_FOR_TESTS.maxBytes = limit;
      }
   });

   it("is a not-found manifest on a 404, naming no credential", async () => {
      const error = await failure(
         fetchManifestEntries(`${SIGNED_ORIGIN}/absent.json?sig=${SIGNATURE}`),
      );
      expect(error).toBeInstanceOf(ManifestUnusableError);
      expect((error as ManifestUnusableError).problem).toBe("not_found");
      expect(error.message).toBe(
         `No build manifest at ${SIGNED_ORIGIN}/absent.json (HTTP 404)`,
      );
      expect(JSON.stringify([error.message, error.cause])).not.toContain(
         SIGNATURE,
      );
   });

   it("reads a success with no content as not a manifest, a terminal answer rather than an unreachable host", async () => {
      const error = await failure(
         fetchManifestEntries(
            `${SIGNED_ORIGIN}/no-content.zip?sig=${SIGNATURE}`,
         ),
      );
      expect(error).toBeInstanceOf(ManifestUnusableError);
      expect((error as ManifestUnusableError).problem).toBe("invalid");
      expect(error.message).toContain(`${SIGNED_ORIGIN}/no-content.zip`);
      expect(JSON.stringify([error.message, error.cause])).not.toContain(
         SIGNATURE,
      );
   });

   it("names a body that is not a manifest without the credential", async () => {
      const error = await failure(
         fetchManifestEntries(`${SIGNED_ORIGIN}/page.zip?sig=${SIGNATURE}`),
      );
      expect(error).toBeInstanceOf(ManifestUnusableError);
      expect(error.message).toContain(`${SIGNED_ORIGIN}/page.zip`);
      expect(JSON.stringify([error.message, error.cause])).not.toContain(
         SIGNATURE,
      );
   });

   it("gives an unsigned reference to a path nothing it was not given: the credential is the caller's alone", async () => {
      await fetchManifestEntries(SIGNED);
      server.requested.length = 0;

      const error = await failure(fetchManifestEntries(NAMED));

      // The unsigned location is refused: its status stays for the bind to classify.
      expect(error).toMatchObject({ status: 403 });
      expect(error.message).toContain(NAMED);
      expect(server.requested).toEqual(["/manifest.json"]);
   });

   it("names a body cut off mid-read by its code, without the credential", async () => {
      const original = MANIFEST_HTTPS_FOR_TESTS.fetch;
      MANIFEST_HTTPS_FOR_TESTS.fetch = async (url) =>
         new Response(
            new ReadableStream({
               start(controller) {
                  controller.error(
                     Object.assign(new Error(`aborted ${url}`), {
                        code: "ECONNRESET",
                     }),
                  );
               },
            }),
         );
      try {
         const error = await failure(fetchManifestEntries(SIGNED));
         expect(error.message).toBe(
            `Could not download the build manifest from ${NAMED}: ECONNRESET`,
         );
         expect(JSON.stringify([error.message, error.cause])).not.toContain(
            SIGNATURE,
         );
      } finally {
         MANIFEST_HTTPS_FOR_TESTS.fetch = original;
      }
   });

   it("gives up a read that never answers: a timeout error that names no signature and classifies as unreachable", async () => {
      const seen: (AbortSignal | null | undefined)[] = [];
      const original = MANIFEST_HTTPS_FOR_TESTS.fetch;
      MANIFEST_HTTPS_FOR_TESTS.fetch = (_url, init) => {
         seen.push(init?.signal);
         return new Promise<Response>((_resolve, reject) =>
            init?.signal?.addEventListener("abort", () =>
               reject(
                  Object.assign(new Error("aborted"), { code: "ABORT_ERR" }),
               ),
            ),
         );
      };
      try {
         const error = await failure(
            fetchManifestEntries(SIGNED, { timeoutMs: 50 }),
         );
         expect(error).toBeInstanceOf(ManifestFetchTimeoutError);
         expect(error.message).toBe(
            `Timed out after 50ms fetching manifest ${NAMED}`,
         );
         expect(JSON.stringify([error.message, error.cause])).not.toContain(
            SIGNATURE,
         );
         expect((error as ManifestFetchTimeoutError).code).toBe("ETIMEDOUT");
         expect(classifyFetchFailure(error)).toBe("unreachable");
         // The deadline aborts the request, so its socket is released.
         expect(seen[0]?.aborted).toBe(true);
      } finally {
         MANIFEST_HTTPS_FOR_TESTS.fetch = original;
      }
   });
});

describe("a manifest read that fails at the transport", () => {
   it("is unreachable, though its code is none the classifier names (malformed HTTP)", async () => {
      const fetch = MANIFEST_HTTPS_FOR_TESTS.fetch;
      MANIFEST_HTTPS_FOR_TESTS.fetch = () =>
         Promise.reject(
            Object.assign(new Error("Invalid header token"), {
               code: "HPE_INVALID_HEADER_TOKEN",
            }),
         );
      try {
         const error = await failure(fetchManifestEntries(NAMED));
         expect(classifyFetchFailure(error)).toBe("unreachable");
      } finally {
         MANIFEST_HTTPS_FOR_TESTS.fetch = fetch;
      }
   });
});
