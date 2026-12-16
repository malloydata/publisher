// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import * as fs from "fs";
import type { HttpsFetch } from "../service/package_sources/https_fetch";

/** The query value a signed URL of {@link startSignedArchiveServer} carries. */
export const SIGNATURE = "s3cr3t-signature-value";
/** The https host a test's signed URLs name; `fetch` maps it onto the server. */
export const SIGNED_ORIGIN = "https://signed.example.test";

export interface SignedArchiveServer {
   /** The real fetch, with {@link SIGNED_ORIGIN} mapped onto the local server. */
   fetch: HttpsFetch;
   /** What the server was asked for, as path and query, in order. */
   requested: string[];
   /** Settles when `/drip.zip` has sent its first bytes, and when its stream is cancelled (the client let go). */
   dripStarted: Promise<void>;
   dripCancelled: Promise<void>;
   stop(): void;
}

/**
 * A local HTTP server standing in for a storage service that hands out signed
 * https URLs of one archive. `/sales.zip` serves `zipPath` only with
 * `?sig=SIGNATURE`, as `/manifest.json` serves an empty build manifest (and
 * `/plain-manifest.json` one with no signature, that differs on every read); the
 * other paths answer a 403, a 429, a 204, a body that is no zip, and redirects to an
 * https URL, a plain-http URL and itself.
 */
export function startSignedArchiveServer(zipPath: string): SignedArchiveServer {
   const zip = fs.readFileSync(zipPath);
   const requested: string[] = [];
   let started!: () => void;
   let cancelled!: () => void;
   const dripStarted = new Promise<void>((resolve) => (started = resolve));
   const dripCancelled = new Promise<void>((resolve) => (cancelled = resolve));
   const redirect = (location: string) =>
      new Response(null, { status: 302, headers: { location } });
   const server = Bun.serve({
      port: 0,
      fetch(req) {
         const url = new URL(req.url);
         requested.push(`${url.pathname}${url.search}`);
         switch (url.pathname) {
            case "/sales.zip":
               return url.searchParams.get("sig") === SIGNATURE
                  ? new Response(zip)
                  : new Response("denied", { status: 403 });
            case "/manifest.json":
               return url.searchParams.get("sig") === SIGNATURE
                  ? Response.json({ entries: {} })
                  : new Response("denied", { status: 403 });
            case "/no-content.zip":
               return new Response(null, { status: 204 });
            case "/plain-manifest.json":
               // Rewritten in place on every read: each answer has its own digest.
               return Response.json({ entries: {}, read: requested.length });
            case "/drip.zip": {
               // A body that never ends: a chunk every 20 ms until the client lets go.
               let timer: ReturnType<typeof setInterval>;
               return new Response(
                  new ReadableStream({
                     start(controller) {
                        controller.enqueue(new Uint8Array(16));
                        started();
                        timer = setInterval(
                           () => controller.enqueue(new Uint8Array(16)),
                           20,
                        );
                     },
                     cancel() {
                        clearInterval(timer);
                        cancelled();
                     },
                  }),
               );
            }
            case "/limited.zip":
               return new Response("slow down", { status: 429 });
            case "/denied.zip":
               return new Response("denied", { status: 403 });
            case "/page.zip":
               return new Response("<html>sign in</html>");
            case "/to-https.zip":
               return redirect(`${SIGNED_ORIGIN}/sales.zip?sig=${SIGNATURE}`);
            case "/to-http.zip":
               return redirect(
                  `http://insecure.example.test/x.zip?sig=${SIGNATURE}`,
               );
            case "/loop.zip":
               return redirect(`${SIGNED_ORIGIN}/loop.zip?sig=${SIGNATURE}`);
            default:
               return new Response("not found", { status: 404 });
         }
      },
   });
   return {
      requested,
      dripStarted,
      dripCancelled,
      stop: () => void server.stop(true),
      fetch: (input, init) => {
         const url = new URL(input);
         if (url.protocol !== "https:") {
            throw new Error(`the test server maps https only: ${url.protocol}`);
         }
         return fetch(
            `http://127.0.0.1:${server.port}${url.pathname}${url.search}`,
            init,
         );
      },
   };
}
