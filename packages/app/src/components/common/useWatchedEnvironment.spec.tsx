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

let status: { enabled: boolean; environmentName?: string };
let requests: number;

const sdk = await import("@malloy-publisher/sdk");
mock.module("@malloy-publisher/sdk", () => ({
   ...sdk,
   useServer: () => ({
      server: "http://server",
      apiClients: {
         watchMode: {
            getWatchStatus: async () => {
               requests++;
               return { data: { ...status } };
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
   status = { enabled: true, environmentName: "env" };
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
      status = { enabled: false };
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
