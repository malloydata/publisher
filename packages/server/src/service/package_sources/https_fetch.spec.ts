// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterAll,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import * as fs from "fs";
import * as net from "net";
import * as os from "os";
import * as path from "path";
import * as tls from "tls";
import { PackageFetchFailedError } from "../../errors";
import { asFetchFailure } from "./types";
import { HttpsArchivePackageSource } from "./https_archive_source";
import {
   classifyFetchFailure,
   createGuardedFetch,
   HttpFetchError,
   httpsGet,
   isForbiddenAddress,
} from "./https_fetch";

/**
 * The https fetch refuses link-local and metadata targets where the host is
 * resolved, on the first request and on every redirect hop, and connects to
 * the address it checked. A real TLS server on loopback stands in for the
 * remote; a resolver maps test host names onto it or onto a forbidden address.
 */

// Looked up first: spawning an absent executable throws, which would fail the file's collection.
const hasOpenssl =
   process.platform !== "win32" &&
   Bun.which("openssl") !== null &&
   Bun.spawnSync(["openssl", "version"]).exitCode === 0;

const SECRET = "s3cr3t-signature-value";
const GOOD = "signed.example.test";
const METADATA = "metadata-alias.example.test";
const MIXED = "mixed.example.test";

describe("isForbiddenAddress", () => {
   it.each([
      "169.254.169.254",
      "169.254.0.1",
      "fe80::1",
      "febf::1",
      "FE80::abcd%eth0",
      "fd00:ec2::254",
      "fd00:0ec2:0:0:0:0:0:0254",
      "::ffff:169.254.169.254",
      "::ffff:a9fe:a9fe",
      "0:0:0:0:0:ffff:a9fe:1",
      "64:ff9b::a9fe:a9fe",
      // IPv4-compatible, and SIIT, judged by the IPv4 address they carry.
      "::169.254.169.254",
      "::a9fe:a9fe",
      "::ffff:0:a9fe:a9fe",
      "::ffff:0:169.254.0.7",
      // EKS Pod Identity, and Alibaba's metadata in each form.
      "fd00:ec2::23",
      "fd00:0ec2:0:0:0:0:0:0023",
      "100.100.100.200",
      "::ffff:100.100.100.200",
      "::ffff:0:6464:64c8",
      "::6464:64c8",
      "64:ff9b::6464:64c8",
      // 6to4 carries its IPv4 address in the second and third groups.
      "2002:a9fe:a9fe::",
      "2002:a9fe:a9fe:1:2:3:4:5",
      // Azure's WireServer and Oracle's metadata address.
      "168.63.129.16",
      "192.0.0.192",
      "::ffff:192.0.0.192",
      "::ffff:168.63.129.16",
      // The whole local-use NAT64 prefix: RFC 6052 has four embedding layouts in it, so none is decoded.
      "64:ff9b:1::a9fe:a9fe",
      "64:ff9b:1::6464:64c8",
      "64:ff9b:1:a9fe:a9:fe00::",
      "64:ff9b:1:6464:64:c800::",
      "64:ff9b:1:a9:fea9:fe00::",
      "64:ff9b:1:a00:0:500::",
      "64:ff9b:1:c0a8:1:100::",
      // Loopback is allowed, but not behind that prefix.
      "64:ff9b:1:7f00:0:100::",
   ])("refuses %s", (address) => {
      expect(isForbiddenAddress(address)).toBe(true);
   });

   it.each([
      "127.0.0.1",
      "10.0.0.5",
      "192.168.1.1",
      "169.253.1.1",
      "170.254.1.1",
      "::1",
      "fec0::1",
      "fd00:ec3::254",
      "fd00:ec2::255",
      "fd00:ec2::24",
      "100.100.100.201",
      "100.100.101.200",
      "168.63.129.17",
      "192.0.0.193",
      "64:ff9b:2::1",
      "::2",
      "::ffff:0:a00:1",
      "::ffff:0:7f00:1",
      "::ffff:10.0.0.1",
      "::ffff:127.0.0.1",
      "2001:db8::1",
      // 6to4 carrying an ordinary IPv4 address: only the forbidden ones are refused, not the prefix.
      "2002:a00:1::",
      "93.184.216.34",
      "not an address",
   ])("allows %s", (address) => {
      expect(isForbiddenAddress(address)).toBe(false);
   });
});

describe.skipIf(!hasOpenssl)("the guarded https fetch", () => {
   let dir: string;
   let cert: string;
   let server: ReturnType<typeof Bun.serve>;
   let oddStatus: tls.Server;
   let requests: string[];
   let resolved: string[];

   const resolve = async (hostname: string) => {
      resolved.push(hostname);
      if (hostname === GOOD) return [{ address: "127.0.0.1", family: 4 }];
      if (hostname === METADATA) {
         return [{ address: "169.254.169.254", family: 4 }];
      }
      if (hostname === MIXED) {
         return [
            { address: "127.0.0.1", family: 4 },
            { address: "::ffff:169.254.169.254", family: 6 },
         ];
      }
      throw Object.assign(new Error("no such host"), { code: "ENOTFOUND" });
   };
   const guarded = () => createGuardedFetch({ resolve, ca: cert });
   const url = (host: string, pathAndQuery: string) =>
      `https://${host}:${server.port}${pathAndQuery}`;

   beforeAll(() => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "https-fetch-"));
      const key = path.join(dir, "key.pem");
      const crt = path.join(dir, "cert.pem");
      const made = Bun.spawnSync([
         "openssl",
         "req",
         "-x509",
         "-newkey",
         "rsa:2048",
         "-nodes",
         "-keyout",
         key,
         "-out",
         crt,
         "-days",
         "2",
         "-subj",
         `/CN=${GOOD}`,
         "-addext",
         `subjectAltName=DNS:${GOOD},DNS:${METADATA},DNS:${MIXED}`,
      ]);
      expect(made.exitCode).toBe(0);
      cert = fs.readFileSync(crt, "utf8");
      // A hand-written status line: `Response` cannot be built with one, and Bun.serve cannot send it.
      oddStatus = tls.createServer(
         { key: fs.readFileSync(key, "utf8"), cert },
         (socket) => {
            socket.on("error", () => undefined);
            socket.once("data", (request: Buffer) =>
               socket.end(
                  request.toString().startsWith("GET /upgrade")
                     ? "HTTP/1.1 101 Switching Protocols\r\nconnection: upgrade\r\nupgrade: websocket\r\n\r\n"
                     : "HTTP/1.1 600 Odd\r\ncontent-length: 2\r\nconnection: close\r\n\r\nhi",
               ),
            );
         },
      );
      oddStatus.listen(0, "127.0.0.1");
      server = Bun.serve({
         port: 0,
         tls: { key: fs.readFileSync(key, "utf8"), cert },
         fetch(req) {
            const { pathname, search } = new URL(req.url);
            requests.push(`${pathname}${search}`);
            if (pathname === "/ok") return new Response("fine");
            if (pathname === "/trickle") {
               // A few bytes every 20 ms, forever: no idle bound ever trips.
               let timer: ReturnType<typeof setInterval>;
               return new Response(
                  new ReadableStream({
                     start(controller) {
                        timer = setInterval(
                           () => controller.enqueue(new Uint8Array(16)),
                           20,
                        );
                     },
                     cancel: () => clearInterval(timer),
                  }),
               );
            }
            if (pathname === "/denied") {
               return new Response("secret body text", { status: 403 });
            }
            if (pathname === "/hop") {
               return new Response(null, {
                  status: 302,
                  headers: {
                     location: url(METADATA, `/ok?sig=${SECRET}`),
                  },
               });
            }
            if (pathname === "/no-location") {
               return new Response(null, { status: 302 });
            }
            if (pathname === "/slow-hop") {
               // Each hop answers after 200 ms and sends the caller on again.
               const hops = Number(new URL(req.url).searchParams.get("n") ?? 0);
               return new Promise<Response>((resolve) =>
                  setTimeout(
                     () =>
                        resolve(
                           hops >= 3
                              ? new Response("fine")
                              : new Response(null, {
                                   status: 302,
                                   headers: {
                                      location: url(
                                         GOOD,
                                         `/slow-hop?n=${hops + 1}`,
                                      ),
                                   },
                                }),
                        ),
                     200,
                  ),
               );
            }
            if (pathname === "/hop-ok") {
               return new Response(null, {
                  status: 302,
                  headers: { location: url(GOOD, "/ok") },
               });
            }
            return new Response("nope", { status: 404 });
         },
      });
   });

   afterAll(() => {
      server.stop(true);
      oddStatus.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   beforeEach(() => {
      requests = [];
      resolved = [];
   });

   it("connects to a loopback host, which is not link-local", async () => {
      const response = await httpsGet(
         url(GOOD, "/ok"),
         "the package",
         guarded(),
      );
      expect(await response.text()).toBe("fine");
      expect(resolved).toEqual([GOOD]);
   });

   it("checks the certificate when the process is set to skip the check", async () => {
      const before = process.env.NODE_TLS_REJECT_UNAUTHORIZED;
      process.env.NODE_TLS_REJECT_UNAUTHORIZED = "0";
      try {
         // No `ca`: the test server's self-signed certificate is not trusted.
         const error = await httpsGet(
            url(GOOD, "/ok"),
            "the package",
            createGuardedFetch({ resolve }),
         ).catch((err: unknown) => err as Error);
         expect(error).toBeInstanceOf(HttpFetchError);
         expect((error as HttpFetchError).code).toMatch(
            /SELF_SIGNED|UNABLE_TO_VERIFY|CERT_/,
         );
         expect(requests).toEqual([]);
      } finally {
         if (before === undefined) {
            delete process.env.NODE_TLS_REJECT_UNAUTHORIZED;
         } else process.env.NODE_TLS_REJECT_UNAUTHORIZED = before;
      }
   });

   it("follows a redirect to another allowed host, resolving each hop", async () => {
      const response = await httpsGet(
         url(GOOD, "/hop-ok"),
         "the package",
         guarded(),
      );
      expect(await response.text()).toBe("fine");
      expect(resolved).toEqual([GOOD, GOOD]);
   });

   it("refuses a host that resolves to the metadata address, before connecting", async () => {
      const error = await httpsGet(
         url(METADATA, `/ok?sig=${SECRET}`),
         "the package",
         guarded(),
      ).catch((err: unknown) => err as Error);
      expect((error as Error).message).toBe(
         `Could not download the package from ${url(METADATA, "/ok")}: ERR_ADDRESS_FORBIDDEN`,
      );
      expect((error as Error).message).not.toContain(SECRET);
      expect(requests).toEqual([]);
   });

   it("refuses an answer that mixes an allowed address with a link-local one", async () => {
      const error = await httpsGet(
         url(MIXED, "/ok"),
         "the package",
         guarded(),
      ).catch((err: unknown) => err as Error);
      expect((error as Error).message).toContain("ERR_ADDRESS_FORBIDDEN");
      expect(requests).toEqual([]);
   });

   it("refuses a redirect hop that resolves to a link-local address", async () => {
      const error = await httpsGet(
         url(GOOD, `/hop?sig=${SECRET}`),
         "the package",
         guarded(),
      ).catch((err: unknown) => err as Error);
      expect((error as Error).message).toContain("ERR_ADDRESS_FORBIDDEN");
      expect((error as Error).message).not.toContain(SECRET);
      expect(requests).toEqual([`/hop?sig=${SECRET}`]);
      expect(resolved).toEqual([GOOD, METADATA]);
   });

   it.each([
      "https://169.254.169.254/latest/meta-data",
      "https://[fe80::1]/x.zip",
      "https://[::ffff:169.254.169.254]/x.zip",
      "https://[fd00:ec2::254]/x.zip",
      "https://2852039166/x.zip",
      "https://metadata.google.internal/computeMetadata/v1/",
      "https://metadata.google.internal./computeMetadata/v1/",
   ])("refuses %s without resolving it", async (target) => {
      const error = await httpsGet(
         `${target}?sig=${SECRET}`,
         "the package",
         guarded(),
      ).catch((err: unknown) => err as Error);
      expect((error as Error).message).toContain("ERR_ADDRESS_FORBIDDEN");
      expect((error as Error).message).not.toContain(SECRET);
      expect(resolved).toEqual([]);
   });

   it("names a refusal with its status and never its body", async () => {
      const error = await httpsGet(
         url(GOOD, `/denied?sig=${SECRET}`),
         "the package",
         guarded(),
      ).catch((err: unknown) => err as Error);
      expect((error as Error).message).toBe(
         `Could not download the package from ${url(GOOD, "/denied")}: HTTP 403`,
      );
   });

   it("names a refused download without the userinfo the parser reads, after extra slashes", async () => {
      const error = await httpsGet(
         `https:///u:${SECRET}@${GOOD}:${server.port}/denied?sig=${SECRET}`,
         "the package",
         guarded(),
      ).catch((err: unknown) => err as Error);
      expect((error as Error).message).toBe(
         `Could not download the package from ${url(GOOD, "/denied")}: HTTP 403`,
      );
   });

   it("fails a download whose status is outside 200-599 instead of crashing or hanging", async () => {
      if (!oddStatus.listening) {
         await new Promise((ready) => oddStatus.once("listening", ready));
      }
      const { port } = oddStatus.address() as net.AddressInfo;
      const error = await httpsGet(
         `https://${GOOD}:${port}/x.zip?sig=${SECRET}`,
         "the package",
         guarded(),
      ).catch((err: unknown) => err as Error);
      expect((error as Error).message).toBe(
         `Could not download the package from https://${GOOD}:${port}/x.zip: HTTP 600`,
      );
   });

   it("fails a 101 upgrade response instead of hanging", async () => {
      if (!oddStatus.listening) {
         await new Promise((ready) => oddStatus.once("listening", ready));
      }
      const { port } = oddStatus.address() as net.AddressInfo;
      const error = await Promise.race([
         httpsGet(
            `https://${GOOD}:${port}/upgrade.zip?sig=${SECRET}`,
            "the package",
            guarded(),
         ).catch((err: unknown) => err as Error),
         new Promise<string>((done) => setTimeout(() => done("hung"), 3000)),
      ]);
      expect((error as Error).message).toBe(
         `Could not download the package from https://${GOOD}:${port}/upgrade.zip: HTTP 101`,
      );
   });

   it("fails a download that trickles bytes past the total deadline with ETIMEDOUT, though no idle bound trips", async () => {
      const response = await httpsGet(
         url(GOOD, "/trickle"),
         "the package",
         createGuardedFetch({
            resolve,
            ca: cert,
            idleTimeoutMs: 60_000,
            totalTimeoutMs: 300,
         }),
      );
      const error = await response.arrayBuffer().then(
         () => undefined,
         (err: unknown) => err,
      );
      expect(classifyFetchFailure(error)).toBe("unreachable");
      expect(JSON.stringify([(error as Error).message])).toMatch(
         /ETIMEDOUT|aborted|terminated|ECONNRESET/,
      );
   });

   it("refuses a redirect that names no target, as the location's own refusal and not a retryable 502", async () => {
      const error = await httpsGet(
         url(GOOD, "/no-location"),
         "the package",
         guarded(),
      ).catch((err: unknown) => err as HttpFetchError);
      expect((error as HttpFetchError).code).toBe("REDIRECT");
      expect(classifyFetchFailure(error)).toBe("refused");
   });

   it("holds a chain of redirects to one total deadline, not one per hop", async () => {
      const error = await httpsGet(
         url(GOOD, "/slow-hop?n=0"),
         "the package",
         createGuardedFetch({ resolve, ca: cert, totalTimeoutMs: 500 }),
      ).catch((err: unknown) => err as HttpFetchError);
      // Four hops of 200 ms each fit in no 500 ms, though each hop alone does:
      // a deadline counted anew for a hop would let the chain end in a 200.
      expect(error).toBeInstanceOf(HttpFetchError);
      expect((error as HttpFetchError).code).toBe("ETIMEDOUT");
      // The last hop starts after 600 ms at the earliest, so the deadline came first.
      expect(requests).not.toContain("/slow-hop?n=3");
   });

   it("answers an archive that trickles past the total deadline as 502 PACKAGE_FETCH_FAILED, leaving nothing behind", async () => {
      const root = fs.mkdtempSync(path.join(os.tmpdir(), "https-total-"));
      try {
         const source = new HttpsArchivePackageSource(
            createGuardedFetch({
               resolve,
               ca: cert,
               idleTimeoutMs: 60_000,
               totalTimeoutMs: 300,
            }),
         );
         const target = path.join(root, "pkg");
         const error = await source
            .fetch(url(GOOD, `/trickle?sig=${SECRET}`), target)
            .catch((err: unknown) => err as Error);
         expect(error).toBeInstanceOf(PackageFetchFailedError);
         expect((error as PackageFetchFailedError).failure).toBe("unreachable");
         expect((error as Error).message).not.toContain(SECRET);
         expect(fs.readdirSync(root)).toEqual([]);
      } finally {
         fs.rmSync(root, { recursive: true, force: true });
      }
   });

   it("is https only", async () => {
      const error = await guarded()("http://signed.example.test/x.zip").catch(
         (err: unknown) => err as { code?: string },
      );
      expect((error as { code?: string }).code).toBe("ERR_NOT_HTTPS");
   });
});

describe.skipIf(!hasOpenssl)("an unresponsive https host", () => {
   let silent: net.Server;
   let port: number;
   let accepted: net.Socket[];
   let closed: Promise<void>[];
   /** Resolvers waiting for the next connection the server accepts. */
   let waiting: (() => void)[];

   beforeAll(async () => {
      accepted = [];
      closed = [];
      waiting = [];
      silent = net.createServer((socket) => {
         accepted.push(socket);
         waiting.shift()?.();
         // Read, so a close from the client is seen.
         socket.resume();
         closed.push(new Promise((resolve) => socket.on("close", resolve)));
         socket.on("error", () => undefined);
      });
      await new Promise<void>((resolve) =>
         silent.listen(0, "127.0.0.1", resolve),
      );
      port = (silent.address() as net.AddressInfo).port;
   });

   afterAll(() => {
      for (const socket of accepted) socket.destroy();
      silent.close();
   });

   const loopback = async () => [{ address: "127.0.0.1", family: 4 }];
   const target = () =>
      `https://hung.example.test:${port}/pkg.zip?sig=${SECRET}`;

   it("fails with ETIMEDOUT once the connection has been idle past the bound, and releases its socket", async () => {
      const before = closed.length;
      const error = await httpsGet(
         target(),
         "the package",
         createGuardedFetch({ resolve: loopback, idleTimeoutMs: 150 }),
      ).catch((err: unknown) => err as Error);
      expect((error as Error).message).toBe(
         `Could not download the package from https://hung.example.test:${port}/pkg.zip: ETIMEDOUT`,
      );
      expect(closed.length).toBe(before + 1);
      await closed[before];
   });

   it("releases its socket when the caller's signal aborts", async () => {
      const before = closed.length;
      const controller = new AbortController();
      const connected = new Promise<void>((resolve) => waiting.push(resolve));
      const pending = httpsGet(
         target(),
         "the package",
         createGuardedFetch({ resolve: loopback, idleTimeoutMs: 60_000 }),
         controller.signal,
      ).catch((err: unknown) => err as Error);
      await connected;
      controller.abort();
      const error = await pending;
      expect((error as Error).message).toContain(
         `https://hung.example.test:${port}/pkg.zip`,
      );
      expect((error as Error).message).not.toContain(SECRET);
      await closed[before];
   });
});

describe("a refusal that is this server's own", () => {
   const answer = (code: string) =>
      (() => {
         try {
            asFetchFailure(
               "https://h.test/a.zip",
               undefined,
            )(new HttpFetchError("x", undefined, code));
         } catch (error) {
            return error as PackageFetchFailedError;
         }
         throw new Error("not thrown");
      })();

   it.each(["ERR_ADDRESS_FORBIDDEN", "REDIRECT"])(
      "says so for %s, not that the signature was refused",
      (code) => {
         const error = answer(code);
         expect(error.failure).toBe("refused");
         expect(error.message).toContain("this server will not fetch it");
         expect(error.message).not.toContain("credential was refused");
      },
   );

   it("keeps the location's wording for an unresolvable host", () => {
      expect(answer("ENOTFOUND").message).toContain("credential was refused");
   });
});

describe("classifyFetchFailure", () => {
   const http = (status: number) => new HttpFetchError("x", status);
   const coded = (code: string) => new HttpFetchError("x", undefined, code);

   it.each([
      ["a 404", http(404)],
      ["a 403", http(403)],
      ["a 401", http(401)],
      ["a 410", http(410)],
      // GCS answers an expired signed URL with a 400 (ExpiredToken).
      ["a 400, GCS's ExpiredToken", http(400)],
      ["a refused redirect", coded("REDIRECT")],
      ["a forbidden address", coded("ERR_ADDRESS_FORBIDDEN")],
      ["an unresolvable host", coded("ENOTFOUND")],
      ["an S3 SDK error with a 403", { $metadata: { httpStatusCode: 403 } }],
      ["a GCS ApiError with the numeric code 404", { code: 404 }],
      ["a gaxios 403", { response: { status: 403 } }],
   ])("reads %s as refused", (_label, error) => {
      expect(classifyFetchFailure(error)).toBe("refused");
   });

   it.each([
      ["a 408", http(408)],
      ["a 429", http(429)],
      ["a 500", http(500)],
      ["a 503", http(503)],
      ["a connection reset", coded("ECONNRESET")],
      ["a timeout", coded("ETIMEDOUT")],
      ["an expired TLS certificate", coded("CERT_HAS_EXPIRED")],
      [
         "an unverifiable TLS certificate",
         coded("UNABLE_TO_VERIFY_LEAF_SIGNATURE"),
      ],
      ["a self-signed TLS certificate", coded("DEPTH_ZERO_SELF_SIGNED_CERT")],
      ["a TLS host mismatch", coded("ERR_TLS_CERT_ALTNAME_INVALID")],
      [
         "an HttpFetchError with no status or known code",
         coded("the transfer failed"),
      ],
      ["a wrapped reset", new Error("x", { cause: { code: "ECONNRESET" } })],
      ["a gaxios 502", { response: { status: 502 } }],
      ["an S3 SlowDown with no status", { name: "SlowDown" }],
      [
         "an Azure download cut short past its five retries (a plain Error)",
         new Error(
            "Data corruption failure: received less data than required and reached maxRetires limitation. Received data offset: 5, data needed offset: 10, retries: 5, max retries: 5",
         ),
      ],
      ["an SDK error marked retryable", { $retryable: { throttling: true } }],
      [
         "an S3 RequestTimeout, answered 400",
         { name: "RequestTimeout", $metadata: { httpStatusCode: 400 } },
      ],
      [
         "a ThrottlingException, answered 400",
         { name: "ThrottlingException", $metadata: { httpStatusCode: 400 } },
      ],
      [
         "an SDK error marked retryable, answered 400",
         {
            $retryable: { throttling: true },
            $metadata: { httpStatusCode: 400 },
         },
      ],
   ])("reads %s as unreachable", (_label, error) => {
      expect(classifyFetchFailure(error)).toBe("unreachable");
   });

   it.each([
      ["a local EACCES", Object.assign(new Error("x"), { code: "EACCES" })],
      ["a local EIO", Object.assign(new Error("x"), { code: "EIO" })],
      ["an empty S3 body", new Error("Empty S3 response")],
      ["a TypeError", new TypeError("x is not a function")],
      // Its numeric `code` (20) is a legacy error number, never an HTTP status.
      ["an AbortError", new DOMException("aborted", "AbortError")],
      ["a non-error", "the transfer failed"],
   ])("reads %s as no transport failure", (_label, error) => {
      expect(classifyFetchFailure(error)).toBeUndefined();
   });

   it.each([
      [
         "an SDK error marked retryable, answered 404",
         { $retryable: {}, $metadata: { httpStatusCode: 404 } },
      ],
      ["a NoSuchKey marked retryable", { name: "NoSuchKey", $retryable: {} }],
      [
         "a NoSuchBucket marked retryable",
         { name: "NoSuchBucket", $retryable: {} },
      ],
   ])(
      "reads %s as refused: nothing at the location is checked before a retry mark",
      (_label, error) => {
         expect(classifyFetchFailure(error)).toBe("refused");
      },
   );

   it("leaves a TypeError raised inside the guarded fetch to be this server's 500, as it leaves any other", async () => {
      const bug = new TypeError("headers.get is not a function");
      const error = await httpsGet(
         "https://h.example.test/x.zip",
         "the package",
         () => Promise.reject(bug),
      ).catch((err: unknown) => err);
      expect(error).toBe(bug);
      expect(classifyFetchFailure(error)).toBeUndefined();
      // The undici shape, a TypeError whose cause names the network failure, is still the location's.
      const reset = await httpsGet(
         "https://h.example.test/x.zip",
         "the package",
         () =>
            Promise.reject(
               new TypeError("fetch failed", { cause: { code: "ECONNRESET" } }),
            ),
      ).catch((err: unknown) => err);
      expect(classifyFetchFailure(reset)).toBe("unreachable");
   });

   it("leaves a TypeError whose code is no network code to be this server's 500, as one with none", async () => {
      for (const code of [
         "ERR_INVALID_ARG_TYPE",
         "ERR_UNKNOWN_BUILTIN_MODULE",
      ]) {
         const bug = Object.assign(new TypeError("bad argument"), { code });
         const error = await httpsGet(
            "https://h.example.test/x.zip",
            "the package",
            () => Promise.reject(bug),
         ).catch((err: unknown) => err);
         expect(error, code).toBe(bug);
      }
      // A code the classifier places, behind undici's "fetch failed", is still the location's.
      for (const code of ["ENOTFOUND", "ERR_ADDRESS_FORBIDDEN", "ETIMEDOUT"]) {
         const error = await httpsGet(
            "https://h.example.test/x.zip",
            "the package",
            () =>
               Promise.reject(
                  new TypeError("fetch failed", { cause: { code } }),
               ),
         ).catch((err: unknown) => err);
         expect(error, code).toBeInstanceOf(HttpFetchError);
      }
   });

   it("reads a wrapped 404 as refused", () => {
      expect(classifyFetchFailure(new Error("x", { cause: http(404) }))).toBe(
         "refused",
      );
   });
});
