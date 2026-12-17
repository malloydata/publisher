// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import * as dns from "node:dns";
import * as https from "node:https";
import * as net from "node:net";
import { pipeline, Readable, Transform } from "node:stream";
import { redactLocation } from "../../redaction";
import { isAzureBlobObject } from "../azure_blob";

/** The platform's `fetch`, as far as a download by location uses it. `startedAt` is when the whole download began, which a redirect's hop counts its deadline from. */
export type HttpsFetch = (
   url: string,
   init?: RequestInit & { startedAt?: number },
) => Promise<Response>;

/**
 * Whether a build manifest at `location` is read through the guarded https
 * fetch: any https URL but a blob the server's own Azure identity reads. That
 * is a well-formed Blob URL in its plain spelling, with no query, userinfo or
 * fragment; a signed link, and any other spelling of that host (a port, a
 * trailing dot), is guarded, so what cannot be told apart fails closed.
 */
export function isGuardedHttpsManifest(location: string): boolean {
   const text = location.trim();
   return (
      /^https:/i.test(text) &&
      !(
         isAzureBlobObject(text) &&
         /^https:\/\/[^/?#:@]+\.blob\.core\.windows\.net\//i.test(text)
      )
   );
}

/**
 * The build manifest `location`, named by a package with version `versionId`,
 * that this server may read: null when there is none, or when a package with
 * no versions names a guarded https one in its own content, which a request
 * alone may name (to a version). The one place a package's manifest location
 * becomes something to bind or fetch.
 */
export function readableManifestLocation(
   versionId: string | undefined,
   location: string | null | undefined,
): string | null {
   if (!location) return null;
   return versionId === undefined && isGuardedHttpsManifest(location)
      ? null
      : location;
}

const MAX_REDIRECTS = 5;
/** The host names a download never reaches, beside the addresses {@link isForbiddenAddress} refuses. */
const METADATA_HOSTS = new Set(["metadata.google.internal"]);

/**
 * A failed download: its message names the location redacted, `status` is the
 * HTTP status when there was one, and `code` what failed otherwise: a network
 * error's code (`ENOTFOUND`, `ECONNRESET`), or `REDIRECT` for a redirect the
 * download refuses.
 */
export class HttpFetchError extends Error {
   constructor(
      message: string,
      readonly status?: number,
      readonly code?: string,
   ) {
      super(message);
      this.name = "HttpFetchError";
   }
}

/** Why a location failed: it `refused` (it answered no, which a retry does not change) or was `unreachable` (the server's or the network's, which may clear). */
export type FetchFailureClass = "refused" | "unreachable";

/** S3 error names for a condition that passes, which can arrive with no status. */
const TRANSIENT_S3_NAMES = new Set([
   "ServiceUnavailable",
   "SlowDown",
   "InternalError",
   "RequestTimeout",
   "ThrottlingException",
   "TimeoutError",
]);

/** Network and TLS failures a read can end in: a retry may clear them. */
const TRANSPORT_CODE =
   /^(?:ECONN[A-Z]+|ETIMEDOUT|ESOCKETTIMEDOUT|EPIPE|EHOSTUNREACH|ENETUNREACH|ENETDOWN|EAI_AGAIN|EPROTO|UND_ERR_[A-Z_]+|ERR_SOCKET_[A-Z_]+|REQUEST_SEND_ERROR|ERR_STREAM_PREMATURE_CLOSE|ERR_SSL_[A-Z0-9_]+|ERR_TLS_[A-Z_]+|CERT_[A-Z_]+|UNABLE_TO_[A-Z_]+|DEPTH_ZERO_SELF_SIGNED_CERT|SELF_SIGNED_CERT_IN_CHAIN|HOSTNAME_MISMATCH)$/;

/** The HTTP status an error carries, in any of the shapes the stores' clients give it. */
function statusOf(error: Record<string, unknown>): number | undefined {
   return [
      error.status,
      (error.response as { status?: unknown } | undefined)?.status,
      (error.$metadata as { httpStatusCode?: unknown } | undefined)
         ?.httpStatusCode,
      // @azure/storage-blob's RestError
      error.statusCode,
      // A gaxios or GCS numeric `code` is a status; a DOMException's (an AbortError's 20) is a legacy error number.
      typeof error.code === "number" && error.code >= 100
         ? error.code
         : undefined,
   ].find((value) => typeof value === "number") as number | undefined;
}

/**
 * Whether a read failed because nothing is at the location: a missing file, an
 * object store's missing key or bucket, or a 404 in any client's shape. The
 * one answer for a build manifest and an input contract.
 */
export function isNotFoundRead(error: unknown): boolean {
   if (typeof error !== "object" || error === null) return false;
   const e = error as Record<string, unknown>;
   return (
      e.code === "ENOENT" ||
      e.code === "ENOTDIR" ||
      e.name === "NoSuchKey" ||
      e.name === "NoSuchBucket" ||
      statusOf(e) === 404
   );
}

/**
 * The one classifier of a failed location read, for an https download, an
 * object store's SDK error and a manifest alike. Refused: any 4xx but 408 and
 * 429 (a 400 included, which is GCS's ExpiredToken), a refused redirect, a
 * forbidden address and a host that does not resolve. Unreachable: a 408, a
 * 429, a 5xx, a reset, a timeout, a TLS certificate error. The status is read
 * off the error or its cause chain: `status`, an SDK's
 * `$metadata.httpStatusCode` or `statusCode`, a gaxios `response.status` or a numeric `code`.
 * An SDK error marked `$retryable` or carrying a throttling or timeout S3 name
 * is unreachable whatever status it answers (S3 answers a `RequestTimeout` with
 * a 400). An {@link HttpFetchError} is a transport failure whatever it carries. Anything else with neither a
 * status nor a known network or TLS code (a local EACCES or EIO, an empty S3
 * body, a TypeError) is not a transport failure: undefined, which stays the
 * server's own 500.
 */
export function classifyFetchFailure(
   error: unknown,
): FetchFailureClass | undefined {
   for (
      let current = error as Record<string, unknown> | null | undefined,
         depth = 0;
      current && typeof current === "object" && depth < 4;
      current = current.cause as Record<string, unknown> | undefined, depth++
   ) {
      // Before the retry marks: nothing at the location is refused, however an SDK marks it.
      if (
         statusOf(current) === 404 ||
         current.name === "NoSuchKey" ||
         current.name === "NoSuchBucket"
      ) {
         return "refused";
      }
      // Before the status: an SDK marks a throttle or a timeout retryable, or
      // names it, while answering it 400.
      if (
         current.$retryable ||
         (typeof current.name === "string" &&
            TRANSIENT_S3_NAMES.has(current.name)) ||
         // @azure/storage-blob's body stream, after its five retries of a cut transfer: a plain Error with no code.
         (typeof current.message === "string" &&
            current.message.startsWith("Data corruption failure"))
      ) {
         return "unreachable";
      }
      const status = statusOf(current);
      if (status !== undefined) {
         return status >= 400 &&
            status < 500 &&
            status !== 408 &&
            status !== 429
            ? "refused"
            : "unreachable";
      }
      const code = typeof current.code === "string" ? current.code : undefined;
      if (code !== undefined) {
         if (
            ["REDIRECT", "ERR_ADDRESS_FORBIDDEN", "ENOTFOUND"].includes(code)
         ) {
            return "refused";
         }
         if (TRANSPORT_CODE.test(code)) return "unreachable";
      }
      if (current instanceof HttpFetchError) return "unreachable";
   }
   return undefined;
}

/** A response whose status `Response` cannot carry (outside 200-599); {@link httpsGet} names it like any other status. */
class UnrepresentableStatusError extends Error {
   constructor(readonly status: number) {
      super("status out of range");
   }
}

function noAddressError(): Error {
   return Object.assign(new Error("no address"), { code: "ENOTFOUND" });
}

function forbiddenAddressError(): Error {
   return Object.assign(new Error("address not allowed"), {
      code: "ERR_ADDRESS_FORBIDDEN",
   });
}

/** The eight 16-bit groups of an IPv6 address. */
function hextets(address: string): number[] | undefined {
   let normalized: string;
   try {
      normalized = new URL(`http://[${address.split("%")[0]}]/`).hostname.slice(
         1,
         -1,
      );
   } catch {
      return undefined;
   }
   const [head, tail] = normalized.split("::");
   const parse = (part: string | undefined) =>
      part ? part.split(":").map((group) => parseInt(group, 16)) : [];
   const front = parse(head);
   const back = parse(tail);
   if (tail === undefined) return front;
   return [...front, ...Array(8 - front.length - back.length).fill(0), ...back];
}

/**
 * The addresses a download never reaches: link-local (169.254/16 holds the AWS,
 * GCP, Azure and EKS Pod Identity endpoints, fe80::/10 its IPv6 form), Alibaba's
 * metadata, the EC2 and GCP IPv6 metadata addresses, Azure's WireServer, Oracle's metadata address and the
 * local-use NAT64 prefix, whole (64:ff9b:1::/48: RFC 6052 embeds an IPv4 address four ways in it, and any can carry a metadata address).
 */
const METADATA_RANGES = [
   "169.254.0.0/16",
   "100.100.100.200/32",
   "fe80::/10",
   "fd00:ec2::254/128",
   "fd00:ec2::23/128",
   "fd20:ce::254/128",
   "168.63.129.16/32",
   "192.0.0.192/32",
   "64:ff9b:1::/48",
] as const;

/** An address as its integer value, or undefined when it is neither an IPv4 nor an IPv6 address. */
function addressValue(
   address: string,
): { v6: boolean; value: bigint } | undefined {
   if (net.isIPv4(address)) {
      const octets = address.split(".").map(BigInt);
      return {
         v6: false,
         value: octets.reduce((total, octet) => (total << 8n) + octet, 0n),
      };
   }
   if (!net.isIPv6(address.split("%")[0])) return undefined;
   const h = hextets(address);
   if (!h || h.length !== 8) return undefined;
   return {
      v6: true,
      value: h.reduce((total, group) => (total << 16n) + BigInt(group), 0n),
   };
}

const FORBIDDEN = METADATA_RANGES.map((range) => {
   const [base, bits] = range.split("/");
   const { v6, value } = addressValue(base)!;
   return { v6, base: value, bits: BigInt(bits) };
});

function inForbiddenRange(v6: boolean, value: bigint): boolean {
   const width = v6 ? 128n : 32n;
   return FORBIDDEN.some(
      (range) =>
         range.v6 === v6 &&
         value >> (width - range.bits) === range.base >> (width - range.bits),
   );
}

/**
 * Whether `address` is in {@link METADATA_RANGES}, or an IPv6 form that carries
 * an IPv4 address in them (mapped, SIIT, compatible, NAT64, 6to4). Private and
 * loopback ranges are allowed, as packages are hosted on internal servers, except
 * behind the local-use NAT64 prefix, which is refused whole.
 */
export function isForbiddenAddress(address: string): boolean {
   const ip = address.toLowerCase();
   const parsed = addressValue(ip);
   if (!parsed) return false;
   if (inForbiddenRange(parsed.v6, parsed.value)) return true;
   if (!parsed.v6) return false;
   const h = hextets(ip)!;
   const zeros = (from: number, to: number) =>
      h.slice(from, to).every((g) => g === 0);
   const carriesIPv4 =
      (zeros(0, 5) && h[5] === 0xffff) || // ::ffff:a.b.c.d
      (zeros(0, 4) && h[4] === 0xffff && h[5] === 0) || // SIIT ::ffff:0:a.b.c.d
      zeros(0, 6) || // IPv4-compatible ::a.b.c.d
      (h[0] === 0x64 && h[1] === 0xff9b && zeros(2, 6)); // NAT64
   if (carriesIPv4) {
      return inForbiddenRange(false, (BigInt(h[6]) << 16n) + BigInt(h[7]));
   }
   // 6to4 2002:a.b.c.d::/48 carries its IPv4 address in the second and third groups.
   return (
      h[0] === 0x2002 &&
      inForbiddenRange(false, (BigInt(h[1]) << 16n) + BigInt(h[2]))
   );
}

function isForbiddenHost(hostname: string): boolean {
   const host = hostname
      .toLowerCase()
      .replace(/^\[|\]$/g, "")
      .replace(/\.$/, "");
   return METADATA_HOSTS.has(host) || isForbiddenAddress(host);
}

export interface GuardedFetchOptions {
   /** Resolves a host name to its addresses; the system resolver by default. */
   resolve?: (hostname: string) => Promise<dns.LookupAddress[]>;
   /** Extra trusted CA certificates, for a test server's own. */
   ca?: string;
   /** How long a connection may sit without traffic before the request fails with ETIMEDOUT. */
   idleTimeoutMs?: number;
   /** How long one request, its body read to the end included, may take before it fails with ETIMEDOUT. */
   totalTimeoutMs?: number;
}

/** Parity with fetch's undici idle default; it resets on every byte, so a slow live transfer never trips it. */
const IDLE_TIMEOUT_MS = 300_000;

/** An hour: 2 GiB (the archive cap) at about 0.6 MiB/s, so only an origin that trickles bytes, which the idle timer never trips on, is cut off. */
const TOTAL_TIMEOUT_MS = 3_600_000;

/** An https-only fetch that connects to the address its own `lookup` checked, and never follows a redirect ({@link httpsGet} does, hop by hop). */
export function createGuardedFetch(
   options: GuardedFetchOptions = {},
): HttpsFetch {
   const resolve =
      options.resolve ??
      ((hostname: string) => dns.promises.lookup(hostname, { all: true }));
   const lookup = (
      hostname: string,
      lookupOptions: dns.LookupOptions,
      callback: (...args: unknown[]) => void,
   ) => {
      if (isForbiddenHost(hostname)) return callback(forbiddenAddressError());
      resolve(hostname).then(
         (addresses) => {
            if (addresses.some(({ address }) => isForbiddenAddress(address))) {
               return callback(forbiddenAddressError());
            }
            if (addresses.length === 0) return callback(noAddressError());
            if (lookupOptions.all) return callback(null, addresses);
            callback(null, addresses[0].address, addresses[0].family);
         },
         (error: unknown) => callback(error),
      );
   };
   return (url, init) =>
      new Promise<Response>((resolveResponse, reject) => {
         const target = new URL(url);
         if (target.protocol !== "https:") {
            return reject(
               Object.assign(new Error("not https"), { code: "ERR_NOT_HTTPS" }),
            );
         }
         // An address literal never reaches `lookup`.
         if (isForbiddenHost(target.hostname)) {
            return reject(forbiddenAddressError());
         }
         // Bun's sockets never fire `timeout`, so the bound is this timer, re-armed on every chunk.
         let idle: ReturnType<typeof setTimeout> | undefined;
         const timeout = (why: string) =>
            request.destroy(
               Object.assign(new Error(why), { code: "ETIMEDOUT" }),
            );
         const arm = () => {
            clearTimeout(idle);
            idle = setTimeout(
               () => timeout("idle"),
               options.idleTimeoutMs ?? IDLE_TIMEOUT_MS,
            );
         };
         const request = https.request(
            target,
            {
               // A fresh connection per request: every one resolves, and is checked, itself.
               agent: false,
               lookup: lookup as never,
               ca: options.ca,
               // Explicit: NODE_TLS_REJECT_UNAUTHORIZED=0, set for anything else, must not unlock this path.
               rejectUnauthorized: true,
               signal: init?.signal ?? undefined,
            },
            (res) => {
               const headers = new Headers();
               for (const [name, value] of Object.entries(res.headers)) {
                  for (const one of [value ?? []].flat())
                     headers.append(name, one);
               }
               const status = res.statusCode ?? 0;
               // `new Response` throws on any other status, uncaught here: Node exits and Bun never settles.
               if (status < 200 || status > 599) {
                  res.destroy();
                  return reject(new UnrepresentableStatusError(status));
               }
               const empty = [204, 205, 304].includes(status);
               if (empty) res.resume();
               const body = empty
                  ? null
                  : pipeline(
                       res,
                       new Transform({
                          transform(chunk, _encoding, done) {
                             arm();
                             done(null, chunk);
                          },
                       }),
                       () => undefined,
                    );
               arm();
               resolveResponse(
                  new Response(
                     body
                        ? (Readable.toWeb(body) as unknown as ReadableStream)
                        : null,
                     { status, headers },
                  ),
               );
            },
         );
         arm();
         // Never re-armed: the idle timer alone lets a trickle hold the request to the size cap.
         // One deadline for the download, redirects included: a hop spends what the hops before it left.
         const total = setTimeout(
            () => timeout("deadline"),
            Math.max(
               0,
               (options.totalTimeoutMs ?? TOTAL_TIMEOUT_MS) -
                  (init?.startedAt === undefined
                     ? 0
                     : Date.now() - init.startedAt),
            ),
         );
         // Unhandled, Node closes the socket of a 101 and settles nothing.
         request.on("upgrade", (res, socket) => {
            clearTimeout(idle);
            clearTimeout(total);
            socket.destroy();
            reject(new UnrepresentableStatusError(res.statusCode ?? 101));
         });
         request.on("close", () => {
            clearTimeout(idle);
            clearTimeout(total);
         });
         request.on("error", reject);
         request.end();
      });
}

/** The fetch a download by location uses unless a test injects another. */
export const guardedFetch: HttpsFetch = createGuardedFetch();

/** The code a network error carries, on its cause or itself. */
function codeOf(error: unknown): string | undefined {
   const { code, cause } = error as {
      code?: unknown;
      cause?: { code?: unknown };
   };
   const found = cause?.code ?? code;
   return typeof found === "string" ? found : undefined;
}

/** Whether the error carries a network or TLS code, or the invalid-URL one the fetch raises for a location it cannot parse: not a bug's, such as `ERR_INVALID_ARG_TYPE`. */
function namesTransportCode(error: unknown): boolean {
   const code = codeOf(error);
   return (
      code !== undefined &&
      (code === "ERR_INVALID_URL" ||
         classifyFetchFailure({ code }) !== undefined)
   );
}

/** A network error's code (`ECONNRESET`): its message can carry the URL. */
export function transportCode(error: unknown): string {
   return codeOf(error) ?? "the transfer failed";
}

/** `redirect` resolved against `from`, or undefined when it is not https. */
function httpsRedirectTarget(
   redirect: string,
   from: string,
): string | undefined {
   try {
      const url = new URL(redirect, from);
      return url.protocol === "https:" ? url.toString() : undefined;
   } catch {
      return undefined;
   }
}

/**
 * GET `location`, following at most five redirects and only to https URLs,
 * each hop through `fetchImpl`. One attempt. Resolves a 2xx response with its
 * body unread (null for a 204, which the caller reads as no content); any
 * other outcome throws an error naming `what` and the location redacted, with
 * a status or code and never a response body.
 */
export async function httpsGet(
   location: string,
   what: string,
   fetchImpl: HttpsFetch,
   /** Aborting it releases the request's socket. */
   signal?: AbortSignal,
): Promise<Response> {
   const failed = (why: string, status?: number, code?: string) => {
      const message = `Could not download ${what} from ${redactLocation(location)}: ${why}`;
      return new HttpFetchError(message, status, code);
   };
   let target = location;
   const startedAt = Date.now();
   for (let redirects = 0; ; redirects++) {
      const response = await fetchImpl(target, {
         redirect: "manual",
         signal,
         startedAt,
      }).catch((error: unknown) => {
         if (error instanceof UnrepresentableStatusError) {
            throw failed(`HTTP ${error.status}`, error.status);
         }
         // A TypeError with no network code is this server's own fault (a Node `ERR_INVALID_ARG_TYPE` included); one with a network or TLS code answers as the transport's.
         if (error instanceof TypeError && !namesTransportCode(error)) {
            throw error;
         }
         throw failed(transportCode(error), undefined, transportCode(error));
      });
      const next = response.headers.get("location");
      if (response.status >= 300 && response.status < 400 && next) {
         await response.body?.cancel();
         if (redirects >= MAX_REDIRECTS) {
            throw failed("too many redirects", undefined, "REDIRECT");
         }
         const redirected = httpsRedirectTarget(next, target);
         if (!redirected) {
            throw failed(
               "it redirected to a non-https location",
               undefined,
               "REDIRECT",
            );
         }
         target = redirected;
         continue;
      }
      // A 3xx with no Location (or a 304) names nothing to fetch: the location's own refusal.
      if (response.status >= 300 && response.status < 400) {
         await response.body?.cancel();
         throw failed("it redirected to no location", undefined, "REDIRECT");
      }
      if (!response.ok) {
         await response.body?.cancel();
         throw failed(`HTTP ${response.status}`, response.status);
      }
      return response;
   }
}
