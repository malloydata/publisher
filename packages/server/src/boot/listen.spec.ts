// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, it, spyOn } from "bun:test";
import * as http from "http";
import { logListening, longTimeouts, querySocketTimeoutMs } from "./listen";
import { logger } from "../logger";

it("logs the address and port really bound, an IPv6 host bracketed", () => {
   const info = spyOn(logger, "info").mockImplementation(() => logger);
   try {
      const at = (address: unknown) => ({ address: () => address }) as never;
      expect(
         logListening("X", at({ address: "::1", port: 51234 }), "h", 0),
      ).toBe(51234);
      expect(logListening("X", at(null), "127.0.0.1", 4000)).toBe(4000);
      expect(info.mock.calls.map((c) => String(c[0]))).toEqual([
         "X listening at http://[::1]:51234",
         "X listening at http://127.0.0.1:4000",
      ]);
   } finally {
      info.mockRestore();
   }
});

it("gives a listener ten-minute request, header and keep-alive timeouts", () => {
   const server = longTimeouts(http.createServer());
   expect([
      server.timeout,
      server.keepAliveTimeout,
      server.headersTimeout,
   ]).toEqual([600_000, 600_000, 600_000]);
});

it("gives a listener the timeout it is passed instead", () => {
   const server = longTimeouts(http.createServer(), 3_600_000);
   expect([
      server.timeout,
      server.keepAliveTimeout,
      server.headersTimeout,
   ]).toEqual([3_600_000, 3_600_000, 3_600_000]);
});

it("keeps a query listener's socket open past ten minutes for query.maxTimeoutMs, with a margin", () => {
   expect(querySocketTimeoutMs(300_000)).toBe(600_000);
   expect(querySocketTimeoutMs(1_200_000)).toBe(1_230_000);
   expect(querySocketTimeoutMs(3_000_000)).toBe(3_030_000);
   // No cap: a request may ask for any timeout, so the socket sets none.
   expect(querySocketTimeoutMs(0)).toBe(0);
   const server = longTimeouts(http.createServer(), undefined, {
      requestTimeoutMs: querySocketTimeoutMs(1_200_000),
   });
   // Only the socket's timeout follows; headers and keep-alive stay ten minutes.
   expect([
      server.timeout,
      server.keepAliveTimeout,
      server.headersTimeout,
   ]).toEqual([1_230_000, 600_000, 600_000]);
});

it("does not cut a request that runs past the base timeout but within query.maxTimeoutMs", async () => {
   // Scaled down: a base of 100 ms, a cap of 300 ms and a margin of 50 ms.
   const answerAfter = 250;
   const serve = (requestTimeoutMs: number) =>
      longTimeouts(
         http.createServer((_req, res) => {
            setTimeout(() => res.end("ok"), answerAfter);
         }),
         100,
         { requestTimeoutMs },
      );
   const ask = async (server: http.Server) => {
      await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
      const { port } = server.address() as { port: number };
      try {
         return await fetch(`http://127.0.0.1:${port}/`).then(
            (r) => r.text(),
            () => "cut",
         );
      } finally {
         server.close();
      }
   };
   // At the base timeout alone the socket is cut, under Bun as under Node.
   expect(await ask(serve(100))).toBe("cut");
   // Following the cap, the request is answered.
   expect(await ask(serve(querySocketTimeoutMs(300, 100, 50)))).toBe("ok");
});
