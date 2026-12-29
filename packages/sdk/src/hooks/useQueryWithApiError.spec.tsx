// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { renderHook, waitFor } from "@testing-library/react";
import { beforeEach, expect, it } from "bun:test";
import {
   clearCache,
   mockServerProvider,
   serverWrapper,
} from "../../test/serverProvider";

mockServerProvider({});

const { useQueryWithApiError } = await import("./useQueryWithApiError");

beforeEach(clearCache);

/** The hook over a server that refuses once with `reason`, and then answers. */
function refusedOnce(reason: string) {
   const calls: number[] = [];
   const { result } = renderHook(
      () =>
         useQueryWithApiError({
            queryKey: ["refused once", reason],
            queryFn: async () => {
               calls.push(Date.now());
               if (calls.length > 1) return "answer";
               throw {
                  message: "503",
                  response: {
                     status: 503,
                     data: { code: 503, message: "Not now.", reason },
                  },
               };
            },
         }),
      { wrapper: serverWrapper },
   );
   return { result, calls };
}

it("waits while the server is starting, and then answers by itself", async () => {
   const { result, calls } = refusedOnce("SERVER_STARTING");
   await waitFor(() => expect(result.current.failureCount).toBe(1));
   expect(result.current.isPending).toBe(true);
   await waitFor(() => expect(result.current.data).toBe("answer"), {
      timeout: 8_000,
   });
   expect(calls[1]! - calls[0]!).toBeGreaterThan(4_000);
}, 12_000);

it("shows any other refusal at once", async () => {
   const { result, calls } = refusedOnce("INPUT_CHECK_PENDING");
   await waitFor(() => expect(result.current.isError).toBe(true));
   expect(result.current.error).toMatchObject({ status: 503 });
   expect(calls).toHaveLength(1);
});
