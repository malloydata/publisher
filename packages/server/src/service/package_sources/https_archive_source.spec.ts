// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import { execFileSync } from "child_process";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { simpleGit } from "simple-git";
import {
   BadRequestError,
   internalErrorToHttpError,
   PackageArchiveInvalidError,
   PackageFetchFailedError,
   PackageVersionError,
   PayloadTooLargeError,
} from "../../errors";
import { logger } from "../../logger";
import { redactLocation } from "../../redaction";
import { slashed } from "../../test_helpers/link_text";
import { storedZip } from "../../test_helpers/stored_zip";
import { restoredSpies } from "../../test_helpers/restored_spies";
import {
   SIGNATURE,
   SIGNED_ORIGIN,
   startSignedArchiveServer,
   type SignedArchiveServer,
} from "../../test_helpers/signed_archive_server";
import {
   HttpsArchivePackageSource,
   isHttpsArchiveURL,
} from "./https_archive_source";
import { createGuardedFetch } from "./https_fetch";
import { PackageSources } from "./index";
import { downloadAndUnzip } from "./zip";

/**
 * A signed https `.zip` location installs as a `gs://` `.zip` does. The URL's
 * query is a bearer credential: it reaches the network and nothing else. The
 * fetch is the real one, pointed at a local HTTP server (the injected wrapper
 * only maps the signed host onto it), so redirects, statuses and body
 * streaming are the platform's own.
 */

const spied = restoredSpies();

const FIXTURE_ZIP = path.join(
   __dirname,
   "../../../tests/fixtures/publish-locations/zips/sales-1.0.0.zip",
);
const ORIGIN = SIGNED_ORIGIN;
const SECRET = SIGNATURE;
const SIGNED = `${ORIGIN}/sales.zip?sig=${SECRET}&exp=999#frag`;
const NAMED = `${ORIGIN}/sales.zip`;

let server: SignedArchiveServer;
/** What the server was asked for, by path and query, in order. */
let requested: string[];
let root: string;

beforeAll(() => {
   server = startSignedArchiveServer(FIXTURE_ZIP);
   requested = server.requested;
});

afterAll(() => server.stop());

beforeEach(() => {
   requested.length = 0;
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "https-archive-")),
   );
});

afterEach(() => fs.rmSync(root, { recursive: true, force: true }));

/** Every argument of every log call from here on, as one string. */
function capturedLogs(): () => string {
   const calls: unknown[][] = [];
   for (const level of ["debug", "info", "warn", "error"] as const) {
      spied(logger, level).mockImplementation(((...args: unknown[]) => {
         calls.push(args);
         return logger;
      }) as never);
   }
   return () =>
      JSON.stringify(calls, (_key, value) =>
         value instanceof Error
            ? { message: value.message, stack: value.stack, cause: value.cause }
            : value,
      );
}

function sources(git?: typeof simpleGit): PackageSources {
   return new PackageSources(
      { fetch: server.fetch, simpleGit: git },
      (location) => location,
   );
}

function tree(dir: string): Record<string, string> {
   const files: Record<string, string> = {};
   const walk = (current: string) => {
      for (const entry of fs.readdirSync(current, { withFileTypes: true })) {
         const full = path.join(current, entry.name);
         if (entry.isDirectory()) walk(full);
         else
            files[slashed(path.relative(dir, full))] = fs.readFileSync(
               full,
               "utf-8",
            );
      }
   };
   walk(dir);
   return files;
}

/** The error a fetch rejects with. */
async function failure(promise: Promise<unknown>): Promise<Error> {
   const error = await promise.then(
      () => undefined,
      (err: unknown) => err,
   );
   expect(error).toBeInstanceOf(Error);
   return error as Error;
}

describe("redactLocation", () => {
   it.each([
      ["https://h.test/a/b.zip?sig=x&y=z", "https://h.test/a/b.zip"],
      ["https://h.test/a/b.zip#frag", "https://h.test/a/b.zip"],
      ["https://h.test/a/b.zip?sig=x#frag", "https://h.test/a/b.zip"],
      ["https://user:pw@h.test/a/b.zip", "https://h.test/a/b.zip"],
      ["https://tok@h.test:8443/a.zip?q=@y", "https://h.test:8443/a.zip"],
      ["https://u@h.test?q=1", "https://h.test/"],
      ["HTTPS://U:P@h.test/a.zip", "https://h.test/a.zip"],
      [
         "https://github.com/o/r/tree/main/pkg",
         "https://github.com/o/r/tree/main/pkg",
      ],
      ["gs://bucket/pkg.zip", "gs://bucket/pkg.zip"],
      ["s3://bucket/pkg?x=1", "s3://bucket/pkg?x=1"],
      ["git@github.com:o/r.git", "git@github.com:o/r.git"],
      ["/abs/path/pkg.zip", "/abs/path/pkg.zip"],
   ])("%s -> %s", (location, redacted) => {
      expect(redactLocation(location)).toBe(redacted);
   });

   it("is idempotent", () => {
      const once = redactLocation(SIGNED);
      expect(redactLocation(once)).toBe(once);
   });
});

describe("an https .zip location", () => {
   it("extracts exactly as a gs:// .zip does, and leaves no archive behind", async () => {
      const viaHttps = path.join(root, "https", "pkg");
      await sources().fetchForPublish("env", "sales", SIGNED, viaHttps);

      const reference = path.join(root, "gcs", "pkg.zip");
      fs.mkdirSync(path.dirname(reference), { recursive: true });
      await downloadAndUnzip(reference, async () =>
         fs.copyFileSync(FIXTURE_ZIP, reference),
      );

      expect(tree(viaHttps)).toEqual(tree(path.join(root, "gcs", "pkg")));
      expect(Object.keys(tree(viaHttps)).sort()).toEqual([
         "model.malloy",
         "models/more.malloy",
         "publisher.json",
      ]);
      expect(fs.readdirSync(path.dirname(viaHttps))).toEqual(["pkg"]);
      expect(requested).toEqual([`/sales.zip?sig=${SECRET}&exp=999`]);
   });

   it("is a configured package's archive source, shown without its query", () => {
      const s = sources();
      const selected = s.forConfiguredLocation(SIGNED, "/target");
      expect(selected?.source).toBe(s.httpsArchive);
      expect(selected?.location).toBe(SIGNED);
      expect(selected?.subject).toBe(NAMED);
      expect(selected?.starting).toContain(NAMED);
      expect(`${selected?.subject} ${selected?.starting}`).not.toContain(
         SECRET,
      );
   });

   it("leaves a GitHub https URL on the clone path, for a publish and a configured package", async () => {
      const cloned: string[] = [];
      const git = (() => ({
         clone: (
            url: string,
            dir: string,
            _opts: unknown,
            cb: (err: Error | null) => void,
         ) => {
            cloned.push(url);
            fs.writeFileSync(path.join(dir, "publisher.json"), "{}");
            cb(null);
         },
      })) as unknown as typeof simpleGit;
      const github = "https://github.com/owner/repo.zip";
      const s = sources(git);

      await s.fetchForPublish("env", "p", github, path.join(root, "gh"));
      expect(cloned).toHaveLength(1);
      expect(requested).toEqual([]);

      expect(s.forConfiguredLocation(github, "/t")?.source).toBe(s.git);
   });

   it("names a GitHub location without its userinfo in every log line and error, as a configured package and as a publish", async () => {
      const userinfo = `https://x-access-token:${SECRET}@github.com/owner/repo`;
      const logs = capturedLogs();
      // A git that, like the real one, echoes the URL it was asked to clone.
      const git = (() => ({
         clone: (
            url: string,
            _dir: string,
            _opts: unknown,
            cb: (err: Error | null) => void,
         ) => cb(new Error(`fatal: repository '${url}/' not found`)),
      })) as unknown as typeof simpleGit;
      const s = sources(git);

      // Not a configured GitHub location (the prefix differs), so it is refused by name only.
      expect(s.forConfiguredLocation(userinfo, "/target")).toBeUndefined();
      const error = await failure(
         s.fetchForPublish("env", "p", userinfo, path.join(root, "gh")),
      );
      expect(error).toBeInstanceOf(PackageFetchFailedError);
      expect(error.message).toContain("the location did not serve it");
      expect(error.message).not.toContain(SECRET);
      expect(String(error.stack)).not.toContain(SECRET);
      expect(logs()).not.toContain(SECRET);
   });

   it("refuses a GitHub location with a query at a publish, naming it without the query, and never reaches git", async () => {
      const logs = capturedLogs();
      let cloned = 0;
      const git = (() => ({
         clone: (
            _url: string,
            _dir: string,
            _opts: unknown,
            cb: (err: Error | null) => void,
         ) => {
            cloned++;
            cb(new Error("git was reached"));
         },
      })) as unknown as typeof simpleGit;
      const s = sources(git);
      for (const location of [
         `https://github.com/owner/repo?access_token=${SECRET}`,
         `https://github.com/owner/repo/tree/main/pkg?access_token=${SECRET}#frag`,
         `https://x-access-token:${SECRET}@github.com/owner/repo?ref=v1.2`,
      ]) {
         const error = await failure(
            s.fetchForPublish("env", "p", location, path.join(root, "gh")),
         );
         expect(error).toBeInstanceOf(BadRequestError);
         expect(error.message).toContain("takes no query");
         expect(error.message).toContain("tree/<ref>");
         expect(error.message).toContain("https://github.com/owner/repo");
         expect(error.message).not.toContain(SECRET);
         expect(error.message).not.toContain("ref=v1.2");
      }
      expect(cloned).toBe(0);
      expect(logs()).not.toContain(SECRET);
   });

   it("words the refusal of a location no source claims as the wire carries it, with no storage path rewritten into it", async () => {
      const error = await failure(
         sources().fetchForPublish(
            "env",
            "p",
            "https://example.test/pkg",
            path.join(root, "unclaimed"),
         ),
      );
      const wire = internalErrorToHttpError(error, { log: false }).json.message;
      expect(wire).toContain(
         "use an absolute path, a GitHub, GCS, S3 or Azure Blob Storage URL, or an https URL of a .zip.",
      );
      expect(wire).toBe(error.message);
   });

   it("answers the unsupported-location 400 for a non-GitHub host with a query, before git and naming no secret", async () => {
      const logs = capturedLogs();
      let cloned = 0;
      const git = (() => ({
         clone: (
            _url: string,
            _dir: string,
            _opts: unknown,
            cb: (err: Error | null) => void,
         ) => {
            cloned++;
            cb(new Error("git was reached"));
         },
      })) as unknown as typeof simpleGit;
      const s = sources(git);
      for (const location of [
         `https://notgithub.com/owner/repo?x=${SECRET}`,
         `https://mirror.example.test/github.com/owner/repo?x=${SECRET}`,
         `https://user:${SECRET}@notgithub.com/owner/repo?ref=v1`,
      ]) {
         const error = await failure(
            s.fetchForPublish("env", "p", location, path.join(root, "gh")),
         );
         expect(error).toBeInstanceOf(BadRequestError);
         expect(error.message).toContain("Unsupported package location");
         expect(error.message).not.toContain(SECRET);
         expect(String(error.stack)).not.toContain(SECRET);
      }
      expect(cloned).toBe(0);
      expect(logs()).not.toContain(SECRET);
   });

   it("still installs a signed https .zip, whose location always has a query", async () => {
      const target = path.join(root, "signed", "pkg");
      await sources().fetchForPublish("env", "p", SIGNED, target);
      expect(fs.existsSync(path.join(target, "publisher.json"))).toBe(true);
      expect(requested).toEqual([`/sales.zip?sig=${SECRET}&exp=999`]);
   });

   it("names a configured GitHub location without its query", () => {
      const selected = sources().forConfiguredLocation(
         `https://github.com/owner/repo/tree/main/pkg?access_token=${SECRET}#frag`,
         "/target",
      );
      expect(selected?.subject).toBe(
         "https://github.com/owner/repo/tree/main/pkg",
      );
      expect(`${selected?.subject} ${selected?.starting}`).not.toContain(
         SECRET,
      );
   });

   it("leaves another https location, whose path is no .zip, on the clone path, naming it without its query", async () => {
      const logs = capturedLogs();
      const location = `https://host.example.test/pkg.tar.gz?sig=${SECRET}`;
      const error = await failure(
         sources().fetchForPublish("env", "p", location, path.join(root, "x")),
      );
      expect(error.message).toContain("https://host.example.test/pkg.tar.gz");
      expect(error.message).not.toContain(SECRET);
      expect(logs()).not.toContain(SECRET);
      expect(sources().forConfiguredLocation(location, "/t")).toBeUndefined();
   });

   it("refuses an https .zip location the parser rejects as an archive download, never as a GitHub one", async () => {
      const logs = capturedLogs();
      const location = `https://${SECRET}@[bad/pkg.zip?sig=${SECRET}`;
      expect(isHttpsArchiveURL(location)).toBe(true);
      const guarded = new PackageSources(
         { fetch: createGuardedFetch() },
         (location) => location,
      );
      const error = await failure(
         guarded.fetchForPublish("env", "p", location, path.join(root, "bad")),
      );
      expect(error).toBeInstanceOf(PackageVersionError);
      expect(internalErrorToHttpError(error, { log: false })).toMatchObject({
         status: 400,
         json: { reason: "INVALID_REQUEST" },
      });
      expect(error.message).toBe(
         "The package location https://<unparsed> is not a valid URL.",
      );
      // The body a client reads keeps the placeholder whole.
      expect(internalErrorToHttpError(error, { log: false }).json.message).toBe(
         "The package location https://<unparsed> is not a valid URL.",
      );
      expect(error.message).not.toContain("GitHub");
      expect(error.message).not.toContain(SECRET);
      expect(logs()).not.toContain(SECRET);
   });

   it("follows a redirect to another https location", async () => {
      const target = path.join(root, "redirected", "pkg");
      await sources().fetchForPublish(
         "env",
         "sales",
         `${ORIGIN}/to-https.zip?sig=${SECRET}`,
         target,
      );
      expect(fs.existsSync(path.join(target, "publisher.json"))).toBe(true);
   });

   it("fails on a 403 naming the location without its query", async () => {
      const logs = capturedLogs();
      const error = await failure(
         sources().fetchForPublish(
            "env",
            "sales",
            `${ORIGIN}/denied.zip?sig=${SECRET}`,
            path.join(root, "denied", "pkg"),
         ),
      );
      expect(error.message).toContain(`${ORIGIN}/denied.zip`);
      expect(error.message).not.toContain("403");
      expect(error.message).not.toContain(SECRET);
      expect(error.message).not.toContain("?");
      expect(logs()).not.toContain(SECRET);
      expect(fs.readdirSync(path.join(root, "denied"))).toEqual([]);
   });

   it("fails on a body that is not a zip, naming the location without its query", async () => {
      const logs = capturedLogs();
      const error = await failure(
         sources().fetchForPublish(
            "env",
            "sales",
            `${ORIGIN}/page.zip?sig=${SECRET}`,
            path.join(root, "page", "pkg"),
         ),
      );
      expect(error.message).toContain(`${ORIGIN}/page.zip`);
      expect(error.message).not.toContain(SECRET);
      expect(logs()).not.toContain(SECRET);
      expect(fs.readdirSync(path.join(root, "page"))).toEqual([]);
   });

   it("refuses a redirect to a non-https location, without following or naming it", async () => {
      const error = await failure(
         sources().fetchForPublish(
            "env",
            "sales",
            `${ORIGIN}/to-http.zip?sig=${SECRET}`,
            path.join(root, "http", "pkg"),
         ),
      );
      expect(error.message).toContain(`${ORIGIN}/to-http.zip`);
      expect(error).toBeInstanceOf(PackageFetchFailedError);
      expect(error.message).not.toContain(SECRET);
      expect(error.message).not.toContain("insecure.example.test");
      expect(requested).toEqual([`/to-http.zip?sig=${SECRET}`]);
   });

   it("stops a redirect loop", async () => {
      const error = await failure(
         sources().fetchForPublish(
            "env",
            "sales",
            `${ORIGIN}/loop.zip?sig=${SECRET}`,
            path.join(root, "loop", "pkg"),
         ),
      );
      expect(error).toBeInstanceOf(PackageFetchFailedError);
      expect(error.message).not.toContain(SECRET);
      expect(requested.length).toBeLessThan(10);
   });

   it("keeps a transport error's own text, which can carry the URL, out of the message and the logs", async () => {
      const logs = capturedLogs();
      const failing = new PackageSources(
         {
            fetch: async (input: string) => {
               const reset = new Error(`connect ECONNRESET ${String(input)}`);
               throw Object.assign(new TypeError("fetch failed"), {
                  cause: Object.assign(reset, { code: "ECONNRESET" }),
               });
            },
         },
         (location) => location,
      );
      const error = await failure(
         failing.fetchForPublish(
            "env",
            "sales",
            SIGNED,
            path.join(root, "r", "pkg"),
         ),
      );
      expect(error.message).toContain(NAMED);
      expect(error.message).not.toContain("ECONNRESET");
      expect(
         JSON.stringify([error.message, error.cause, error.stack]),
      ).not.toContain(SECRET);
      expect(logs()).not.toContain(SECRET);
   });

   const failingWith = (error: Error) =>
      new PackageSources(
         {
            fetch: async () => {
               throw Object.assign(new TypeError("fetch failed"), {
                  cause: error,
               });
            },
         },
         (location) => location,
      );
   const code = (name: string) =>
      Object.assign(new Error(`${name} ${SIGNED}`), { code: name });
   const publishFrom = (
      sources: PackageSources,
      location: string,
      at: string,
   ) =>
      failure(
         sources.fetchForPublish(
            "env",
            "sales",
            location,
            path.join(root, at, "pkg"),
         ),
      );

   const answering = (status: number) =>
      new PackageSources(
         { fetch: async () => new Response("x", { status }) },
         (location) => location,
      );

   /** What a client is answered for a failed fetch: status, reason, and the error. */
   async function answered(pending: Promise<Error>) {
      const error = await pending;
      const { status, json } = internalErrorToHttpError(error, { log: false });
      return { error, status, reason: (json as { reason?: string }).reason };
   }

   it("answers a location that says no as 424 PACKAGE_FETCH_FAILED with the redacted message, naming no status: a forbidden address, an unresolvable host, a 4xx, a 400 ExpiredToken, a refused redirect", async () => {
      const cases: [string, Promise<Error>][] = [
         [
            "a forbidden address",
            publishFrom(
               failingWith(code("ERR_ADDRESS_FORBIDDEN")),
               SIGNED,
               "a",
            ),
         ],
         [
            "an unresolvable host",
            publishFrom(failingWith(code("ENOTFOUND")), SIGNED, "b"),
         ],
         [
            "a 403",
            publishFrom(sources(), `${ORIGIN}/denied.zip?sig=${SECRET}`, "c"),
         ],
         [
            "a redirect to http",
            publishFrom(sources(), `${ORIGIN}/to-http.zip?sig=${SECRET}`, "d"),
         ],
         [
            "a redirect loop",
            publishFrom(sources(), `${ORIGIN}/loop.zip?sig=${SECRET}`, "e"),
         ],
         ["a 404", publishFrom(answering(404), SIGNED, "f404")],
         [
            "a 400, GCS's ExpiredToken",
            publishFrom(answering(400), SIGNED, "f400"),
         ],
      ];
      for (const [label, pending] of cases) {
         const { error, status, reason } = await answered(pending);
         expect(error, label).toBeInstanceOf(PackageFetchFailedError);
         expect({ status, reason }, label).toEqual({
            status: 424,
            reason: "PACKAGE_FETCH_FAILED",
         });
         expect(error.message, label).not.toContain(SECRET);
         expect(error.message, label).not.toMatch(/\b[45]\d\d\b|ENOTFOUND/);
         expect(error.message, label).toContain(ORIGIN);
      }
   });

   it("answers what is the server's or the network's as 502 PACKAGE_FETCH_FAILED: a 408, a 429, a 5xx, a reset, a timeout, a TLS certificate error", async () => {
      for (const [label, pending] of [
         ["a 408", publishFrom(answering(408), SIGNED, "g408")],
         [
            "a 429",
            publishFrom(sources(), `${ORIGIN}/limited.zip?sig=${SECRET}`, "f"),
         ],
         ["a 500", publishFrom(answering(500), SIGNED, "g500")],
         ["a 503", publishFrom(answering(503), SIGNED, "g503")],
         ["a reset", publishFrom(failingWith(code("ECONNRESET")), SIGNED, "g")],
         [
            "an idle timeout",
            publishFrom(failingWith(code("ETIMEDOUT")), SIGNED, "h"),
         ],
         [
            "an expired certificate",
            publishFrom(failingWith(code("CERT_HAS_EXPIRED")), SIGNED, "i"),
         ],
      ] as const) {
         const { error, status, reason } = await answered(pending);
         expect(error, label).toBeInstanceOf(PackageFetchFailedError);
         expect({ status, reason }, label).toEqual({
            status: 502,
            reason: "PACKAGE_FETCH_FAILED",
         });
         expect(error.message, label).toContain(ORIGIN);
         expect(error.message, label).not.toContain(SECRET);
         expect(error.message, label).not.toMatch(
            /\b[45]\d\d\b|ECONN|ETIMEDOUT|CERT_/,
         );
      }
   });

   it("answers a body that is no zip as 400 PACKAGE_ARCHIVE_INVALID", async () => {
      const { error, status, reason } = await answered(
         publishFrom(sources(), `${ORIGIN}/page.zip?sig=${SECRET}`, "page400"),
      );
      expect(error).toBeInstanceOf(PackageArchiveInvalidError);
      expect({ status, reason }).toEqual({
         status: 400,
         reason: "PACKAGE_ARCHIVE_INVALID",
      });
   });

   it("answers a success with no content as 400 PACKAGE_ARCHIVE_INVALID, not a retryable 502", async () => {
      const { error, status, reason } = await answered(
         publishFrom(sources(), `${ORIGIN}/no-content.zip?sig=${SECRET}`, "nc"),
      );
      expect(error).toBeInstanceOf(PackageArchiveInvalidError);
      expect({ status, reason }).toEqual({
         status: 400,
         reason: "PACKAGE_ARCHIVE_INVALID",
      });
      expect(error.message).not.toContain(SECRET);
   });

   it("leaves this disk's own failure as it is: a full disk is no package not found", async () => {
      const full = Object.assign(
         new Error(`ENOSPC: no space left on device, write '${root}/x.zip'`),
         { code: "ENOSPC", syscall: "write" },
      );
      const open = spyOn(fs.promises, "open").mockRejectedValueOnce(full);
      try {
         const error = await publishFrom(
            sources(),
            `${ORIGIN}/sales.zip?sig=${SECRET}`,
            "full",
         );
         expect(error).not.toBeInstanceOf(PackageFetchFailedError);
         // The code survives; the server's own path does not reach the answer.
         expect((error as { code?: string }).code).toBe("ENOSPC");
         expect(error.message).toContain(NAMED);
         expect(error.message).not.toContain(root);
      } finally {
         open.mockRestore();
      }
   });

   it("stops a download the load abandons, and leaves no archive or tree behind", async () => {
      const controller = new AbortController();
      const target = path.join(root, "drip", "pkg");
      const pending = failure(
         sources().fetchForPublish(
            "env",
            "sales",
            `${ORIGIN}/drip.zip?sig=${SECRET}`,
            target,
            controller.signal,
         ),
      );
      await server.dripStarted;
      controller.abort(new Error("load abandoned"));
      const error = await pending;
      expect(error.message).toBe("load abandoned");
      // The server saw the client let go of the body.
      await server.dripCancelled;
      expect(fs.existsSync(target)).toBe(false);
      expect(fs.existsSync(`${target}.zip`)).toBe(false);
   });

   it("stops an extract the load abandons, and leaves no archive or tree behind", async () => {
      const controller = new AbortController();
      const target = path.join(root, "extracting", "pkg");
      const create = fs.createWriteStream;
      // Only the extract writes through createWriteStream: the download writes through fs.promises.
      const spy = spyOn(fs, "createWriteStream").mockImplementation(((
         ...args: Parameters<typeof fs.createWriteStream>
      ) => {
         controller.abort(new Error("load abandoned"));
         return create(...args);
      }) as never);
      try {
         const error = await failure(
            sources().fetchForPublish(
               "env",
               "sales",
               `${ORIGIN}/sales.zip?sig=${SECRET}`,
               target,
               controller.signal,
            ),
         );
         expect(error.message).toBe("load abandoned");
      } finally {
         spy.mockRestore();
      }
      expect(fs.existsSync(target)).toBe(false);
      expect(fs.existsSync(`${target}.zip`)).toBe(false);
   });

   it("refuses an archive over its size limit with a 413, and leaves nothing behind", async () => {
      const small = new PackageSources(
         { fetch: server.fetch },
         (location) => location,
      );
      // Reach the source the sources hold, with a limit the fixture passes.
      const limited = new HttpsArchivePackageSource(server.fetch, 100);
      const target = path.join(root, "big", "pkg");
      const error = await failure(
         limited.fetch(`${ORIGIN}/sales.zip?sig=${SECRET}`, target),
      );
      expect(error).toBeInstanceOf(PayloadTooLargeError);
      expect(error.message).toContain(`${ORIGIN}/sales.zip`);
      expect(error.message).not.toContain(SECRET);
      expect(fs.existsSync(target)).toBe(false);
      expect(fs.existsSync(`${target}.zip`)).toBe(false);
      // The default limit passes the fixture.
      await small.fetchForPublish(
         "env",
         "sales",
         `${ORIGIN}/sales.zip?sig=${SECRET}`,
         path.join(root, "ok", "pkg"),
      );
   });

   it("classifies a location by its parsed host: a github.com one is GitHub's unless it names a user, whose .zip is a signed archive", () => {
      for (const location of [
         "https://github.com/o/r/archive/main.zip",
         "https://GITHUB.com/o/r/archive/main.zip",
         "https://github.com:443/o/r.zip",
         // Azure Blob Storage with no query is the server's Azure identity's, and has its own source.
         "https://acct.blob.core.windows.net/packages/pkg.zip",
         "https://acct.blob.core.windows.net:443/packages/pkg.zip",
         "https://acct.blob.core.windows.net./packages/pkg.zip",
         "HTTPS://acct.blob.core.windows.net/packages/pkg.zip",
      ]) {
         expect(isHttpsArchiveURL(location), location).toBe(false);
      }
      for (const location of [
         "https://tok@github.com/o/r/archive/main.zip",
         "https://h.example.test/p.zip",
         // A SAS link is a signed https archive, whatever the host's spelling.
         "https://acct.blob.core.windows.net/packages/pkg.zip?sv=2024&sig=x",
         "https://acct.blob.core.windows.net:443/packages/pkg.zip?sig=x",
         "https://acct.blob.core.windows.net./packages/pkg.zip?sig=x",
         // The scheme is case-insensitive, as the manifest path reads it.
         "HTTPS://acct.blob.core.windows.net/packages/pkg.zip?sig=x",
         "HTTPS://h.example.test/p.zip",
         "https://h.example.test/p.ZIP",
      ]) {
         expect(isHttpsArchiveURL(location), location).toBe(true);
      }
      const s = sources();
      expect(
         s.forConfiguredLocation("https://GITHUB.com/o/r", "/t")?.source,
      ).toBe(s.git);
      // A configured user-named github.com .zip downloads as an archive.
      expect(
         s.forConfiguredLocation(
            "https://tok@github.com/o/r/archive/main.zip",
            "/t",
         )?.source,
      ).toBe(s.httpsArchive);
   });

   it("is not fetched over plain http", async () => {
      const calls: string[] = [];
      const s = new PackageSources(
         {
            fetch: async (input: string) => {
               calls.push(String(input));
               return new Response("x");
            },
         },
         (location) => location,
      );
      const plain = `http://h.example.test/p.zip?sig=${SECRET}`;
      expect(s.forConfiguredLocation(plain, "/t")).toBeUndefined();
      const error = await failure(
         s.fetchForPublish("env", "sales", plain, path.join(root, "p")),
      );
      // Refused by name, never fetched, and never left to fail as a bare ENOENT.
      expect(error).toBeInstanceOf(BadRequestError);
      expect(error.message).toContain("http://h.example.test/p.zip");
      expect(error.message).not.toContain(SECRET);
      expect(calls).toEqual([]);
   });

   it.each([
      "https://notgithub.com/o/r",
      "https://notgithub.com:443/o/r/tree/v1",
      "https://github.com.evil.test/o/r",
      "git@gitlab.com:o/r",
   ])(
      "answers the unsupported-location 400 for %s, cloning nothing",
      async (location) => {
         const cloned: string[] = [];
         const git = (() => ({
            clone: (
               url: string,
               _dir: string,
               _options: unknown,
               cb: (e: null) => void,
            ) => {
               cloned.push(url);
               cb(null);
            },
         })) as unknown as typeof simpleGit;
         const error = await failure(
            sources(git).fetchForPublish(
               "env",
               "sales",
               location,
               path.join(root, "p"),
            ),
         );
         expect(error).toBeInstanceOf(BadRequestError);
         expect(error.message).toContain("Unsupported package location");
         expect(cloned).toEqual([]);
      },
   );

   it("clones a GitHub location whatever the case of its host or its ssh form", async () => {
      const cloned: string[] = [];
      const git = (() => ({
         clone: (
            url: string,
            _dir: string,
            _options: unknown,
            cb: (e: null) => void,
         ) => {
            cloned.push(url);
            cb(null);
         },
      })) as unknown as typeof simpleGit;
      for (const location of [
         "https://GitHub.com/o/r",
         "https://github.com:443/o/r",
         "https://www.github.com/o/r",
         "git@GitHub.com:o/r",
      ]) {
         await sources(git).fetchForPublish(
            "env",
            "sales",
            location,
            path.join(root, "p"),
         );
      }
      expect(cloned).toEqual(Array(4).fill("https://github.com/o/r"));
   });

   it("logs the location without its query across a successful install", async () => {
      const logs = capturedLogs();
      await sources().fetchForPublish(
         "env",
         "sales",
         SIGNED,
         path.join(root, "ok", "pkg"),
      );
      const text = logs();
      expect(text).toContain(NAMED);
      expect(text).not.toContain(SECRET);
      expect(text).not.toContain("sig=");
   });
});

describe("a signed Azure blob link (SAS)", () => {
   const SAS = `https://acct.blob.core.windows.net/packages/sales.zip?sv=2024-11-04&sig=${SECRET}`;
   const NAMED_AZURE = "https://acct.blob.core.windows.net/packages/sales.zip";
   const identityUsed: string[] = [];
   const azureSources = (git?: typeof simpleGit) =>
      new PackageSources(
         {
            // The local server serves /sales.zip: the account's container is dropped on the way.
            fetch: (url, init) =>
               server.fetch(url.replace("/packages/", "/"), init),
            azureBlobService: ((accountUrl: string) => {
               identityUsed.push(accountUrl);
               throw new Error("the Azure identity route was used");
            }) as never,
            simpleGit: git,
         },
         (location) => location,
      );

   beforeEach(() => {
      identityUsed.length = 0;
   });

   it("installs through the signed https route for a publish and for a configured package, never the Azure identity or a clone", async () => {
      const s = azureSources((() => {
         throw new Error("a clone was started");
      }) as never);
      const published = path.join(root, "published", "pkg");
      await s.fetchForPublish("env", "sales", SAS, published);
      expect(Object.keys(tree(published)).sort()).toEqual([
         "model.malloy",
         "models/more.malloy",
         "publisher.json",
      ]);
      expect(requested).toEqual([`/sales.zip?sv=2024-11-04&sig=${SECRET}`]);
      expect(identityUsed).toEqual([]);

      const selected = s.forConfiguredLocation(SAS, "/target");
      expect(selected?.source).toBe(s.httpsArchive);
      expect(selected?.subject).toBe(NAMED_AZURE);
      expect(`${selected?.subject} ${selected?.starting}`).not.toContain(
         SECRET,
      );
      const configured = path.join(root, "configured", "pkg");
      await s.httpsArchive.fetch(selected!.location, configured);
      expect(tree(configured)).toEqual(tree(published));
   });

   it("leaves the SAS query out of every log line and error, and the recorded location carries none", async () => {
      const logs = capturedLogs();
      const s = azureSources();
      await s.fetchForPublish(
         "env",
         "sales",
         SAS,
         path.join(root, "ok", "pkg"),
      );
      const denied = await failure(
         s.fetchForPublish(
            "env",
            "sales",
            SAS.replace(SECRET, "wrong"),
            path.join(root, "denied", "pkg"),
         ),
      );
      expect(denied).toBeInstanceOf(PackageFetchFailedError);
      expect(denied.message).toContain(NAMED_AZURE);
      expect(JSON.stringify([denied.message, denied.cause])).not.toContain(
         "sig=",
      );
      expect(logs()).not.toContain(SECRET);
      expect(logs()).not.toContain("sv=");
      expect(redactLocation(SAS)).toBe(NAMED_AZURE);
   });
});

describe("a package fetched from a remote location may not name an https manifest", () => {
   const publisherJson = (manifestLocation: string) =>
      JSON.stringify({ name: "sales", manifestLocation });
   let zipServer: SignedArchiveServer;
   let zipFile: string;

   const withManifest = (manifestLocation: string) => {
      zipServer?.stop();
      zipFile = path.join(root, "pkg.zip");
      fs.writeFileSync(
         zipFile,
         storedZip([
            {
               name: "publisher.json",
               content: publisherJson(manifestLocation),
            },
         ]),
      );
      zipServer = startSignedArchiveServer(zipFile);
      return new PackageSources(
         { fetch: zipServer.fetch },
         (location) => location,
      );
   };
   afterEach(() => zipServer?.stop());

   it("refuses a mounted tree whose publisher.json names one, with a 400 and no request to it, upper case included", async () => {
      for (const manifestLocation of [
         "https://10.0.0.5/x.json",
         "HTTPS://10.0.0.5/x.json",
      ]) {
         const target = path.join(root, `mounted-${manifestLocation.length}`);
         const sources = withManifest(manifestLocation);
         await sources.fetchForPublish("env", "sales", SIGNED, target);
         const error = await failure(
            sources.assertNamesNoHttpsManifest(target),
         );
         expect(error).toBeInstanceOf(BadRequestError);
         expect(error.message).toContain("manifestLocation");
      }
      // The one request was the archive's own, twice.
      expect(zipServer.requested).toEqual([`/sales.zip?sig=${SECRET}&exp=999`]);
   });

   it("installs a tree whose publisher.json names one when a version or a reload places it, since neither binds that field", async () => {
      const target = path.join(root, "published");
      await withManifest("https://10.0.0.5/x.json").fetchForPublish(
         "env",
         "sales",
         SIGNED,
         target,
      );
      expect(fs.existsSync(path.join(target, "publisher.json"))).toBe(true);
      expect(zipServer.requested).toEqual([`/sales.zip?sig=${SECRET}&exp=999`]);
   });

   it("installs one that names a gs:// manifest, or none", async () => {
      const target = path.join(root, "staged");
      await withManifest("gs://b/m.json").fetchForPublish(
         "env",
         "sales",
         SIGNED,
         target,
      );
      expect(fs.existsSync(path.join(target, "publisher.json"))).toBe(true);
   });

   it("reads publisher.json inside the tree only: a link out to a device, a FIFO or a file is left to the load, and none is read", async () => {
      const outside = path.join(root, "outside.json");
      fs.writeFileSync(outside, publisherJson("https://10.0.0.5/x.json"));
      const fifo = path.join(root, "fifo");
      execFileSync("mkfifo", [fifo]);
      for (const link of ["/dev/zero", fifo, outside]) {
         const tree = fs.mkdtempSync(path.join(root, "linked-"));
         fs.symlinkSync(link, path.join(tree, "publisher.json"));
         // Bounded: a read through the link would fill memory or never settle.
         await Promise.race([
            withManifest("gs://b/m.json").assertNamesNoHttpsManifest(tree),
            new Promise((_, reject) =>
               setTimeout(() => reject(new Error(`read ${link}`)), 3000),
            ),
         ]);
      }
   });

   it("refuses a bare https manifest in package content, but not the Azure blob URL the server reads as its own identity, as it does a gs:// one", async () => {
      const tree = (manifestLocation: string) => {
         const dir = fs.mkdtempSync(path.join(root, "tree-"));
         fs.writeFileSync(
            path.join(dir, "publisher.json"),
            publisherJson(manifestLocation),
         );
         return dir;
      };
      const check = (manifestLocation: string) =>
         withManifest("gs://b/m.json").assertNamesNoHttpsManifest(
            tree(manifestLocation),
         );
      await check("https://acct.blob.core.windows.net/c/m.json");
      await check("HTTPS://ACCT.blob.core.windows.net:443/c/m.json");
      await check("gs://b/m.json");
      // A SAS link is a signed https location, whoever the host.
      expect(
         await failure(
            check("https://acct.blob.core.windows.net/c/m.json?sv=1&sig=x"),
         ),
      ).toBeInstanceOf(BadRequestError);
   });

   it("leaves a local directory, which the operator owns, to name one", async () => {
      const local = path.join(root, "local");
      fs.mkdirSync(local);
      fs.writeFileSync(
         path.join(local, "publisher.json"),
         publisherJson("https://10.0.0.5/x.json"),
      );
      const target = path.join(root, "staged");
      await withManifest("gs://b/m.json").fetchForPublish(
         "env",
         "sales",
         local,
         target,
      );
      expect(fs.existsSync(path.join(target, "publisher.json"))).toBe(true);
   });
});

describe("an Azure SAS link to something other than a .zip", () => {
   it("is refused with the reason a SAS link to a package must be a .zip, not that it carries a query", async () => {
      const error = await failure(
         sources().fetchForPublish(
            "env",
            "p",
            "https://acct.blob.core.windows.net/c/folder/blob?sv=1&sig=x",
            path.join(root, "t"),
         ),
      );
      expect(error).toBeInstanceOf(BadRequestError);
      expect(error.message).toContain(".zip");
      expect(error.message).not.toContain("sig=x");
   });
});
