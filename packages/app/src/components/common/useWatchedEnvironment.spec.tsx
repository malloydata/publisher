// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Code view's watch status: asked only while the view is open, and asked
 * again each time it opens, so a watch started or stopped since the last
 * answer is never decided on the old one.
 */
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, mock } from "bun:test";
import type { ReactNode } from "react";

/** The `GET /status` body: `watchedEnvironment` only. */
let status: { watchedEnvironment?: string };
let requests: number;

const sdk = await import("@malloy-publisher/sdk");
mock.module("@malloy-publisher/sdk", () => ({
   ...sdk,
   useServer: () => ({
      server: "http://server",
      apiClients: {
         publisher: {
            getStatus: async () => {
               requests++;
               return { data: { ...status } };
            },
         },
         // The v0 route 0.27.0 removed: a read of it fails the spec.
         watchMode: {
            getWatchStatus: async () => {
               throw new Error("read GET /api/v0/watch-mode/status");
            },
         },
      },
   }),
}));

const { useWatchedEnvironment } = await import("./useWatchedEnvironment");

const render = (enabled: boolean) => {
   const client = new QueryClient();
   const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
   );
   return renderHook(
      ({ on }: { on: boolean }) => useWatchedEnvironment("env", on),
      { wrapper, initialProps: { on: enabled } },
   );
};

beforeEach(() => {
   status = { watchedEnvironment: "env" };
   requests = 0;
});

describe("useWatchedEnvironment", () => {
   it("asks nothing while the Code view is closed", async () => {
      const { result } = render(false);
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(requests).toBe(0);
      expect(result.current).toBeUndefined();
   });

   it("answers whether the environment is the watched one once the view opens", async () => {
      const { result } = render(true);
      await waitFor(() => expect(result.current).toBe(true));
      expect(requests).toBe(1);
   });

   it("asks again when the view opens again, and never answers from the earlier read", async () => {
      const { result, rerender } = render(true);
      await waitFor(() => expect(result.current).toBe(true));

      rerender({ on: false });
      status = {};
      const seen: (boolean | undefined)[] = [];
      rerender({ on: true });
      seen.push(result.current);
      await waitFor(() => {
         seen.push(result.current);
         expect(result.current).toBe(false);
      });
      expect(requests).toBe(2);
      expect(seen).not.toContain(true);
   });
});

describe("useWatchedEnvironment against another watched environment", () => {
   it("answers false when /status names another environment", async () => {
      status = { watchedEnvironment: "other" };
      const { result } = render(true);
      await waitFor(() => expect(result.current).toBe(false));
   });
});
