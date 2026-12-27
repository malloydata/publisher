// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test helper: an S3-compatible endpoint on 127.0.0.1 that answers each path
 * with a fixed status, for specs that probe how DuckDB's httpfs treats a
 * present, a missing, a forbidden, a failing and a stalled object without a
 * real bucket. A Buffer is an object with that content, read whole or by range.
 *
 * Point an S3 secret at `endpoint` with `USE_SSL false` (unless `tls` is given)
 * and `URL_STYLE 'path'`; `s3://bucket/key` is then the path `/bucket/key`. A
 * path not listed is 404.
 */

import * as http from "http";
import * as https from "https";
import * as net from "net";

export interface StubS3 {
   /** `host:port`, the form an S3 secret's ENDPOINT takes. */
   endpoint: string;
   /** Every request received, as `<METHOD> <path>`, in arrival order. */
   requests: string[];
   close: () => Promise<void>;
}

const BODY = Buffer.from("stub object body");

export async function startStubS3(
   objects: Record<string, Buffer | 200 | 403 | 404 | 500 | "hang">,
   tls?: { key: string; cert: string },
): Promise<StubS3> {
   const requests: string[] = [];
   const answer: http.RequestListener = (req, res) => {
      const path = decodeURIComponent((req.url ?? "").split("?")[0]);
      requests.push(`${req.method} ${path}`);
      const status = objects[path] ?? 404;
      const head = req.method === "HEAD";
      // Never answered; the connection is closed with the server.
      if (status === "hang") return;
      if (status === 200 || Buffer.isBuffer(status)) {
         const content = status === 200 ? BODY : status;
         const range = /^bytes=(\d+)-(\d*)$/.exec(req.headers.range ?? "");
         const from = range ? Number(range[1]) : 0;
         const part = content.subarray(
            from,
            range?.[2] ? Number(range[2]) + 1 : undefined,
         );
         res.writeHead(range ? 206 : 200, {
            "content-length": part.length,
            ...(range && {
               "content-range": `bytes ${from}-${from + part.length - 1}/${content.length}`,
            }),
            "last-modified": "Mon, 01 Jan 2026 00:00:00 GMT",
            etag: '"stub"',
         });
         res.end(head ? undefined : part);
         return;
      }
      res.writeHead(status, { "content-type": "application/xml" });
      // S3 sends no body on a HEAD, and an XML error on a GET.
      res.end(
         head
            ? undefined
            : `<?xml version="1.0"?><Error><Code>${{ 403: "AccessDenied", 404: "NoSuchKey", 500: "InternalError" }[status]}</Code></Error>`,
      );
   };
   const server = tls
      ? https.createServer(tls, answer)
      : http.createServer(answer);
   await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(0, "127.0.0.1", () => resolve());
   });
   const { address, port } = server.address() as net.AddressInfo;
   return {
      endpoint: `${address}:${port}`,
      requests,
      close: () =>
         new Promise<void>((resolve, reject) => {
            server.closeAllConnections();
            server.close((err) => (err ? reject(err) : resolve()));
         }),
   };
}
