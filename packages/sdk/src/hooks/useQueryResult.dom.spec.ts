// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which earlier answer `useQueryResult` shows while a new request runs, as the
 * hook actually compares keys: the cached key carries the server the wrapper
 * appended, and the new one has to be compared with it appended too.
 *
 * Separate from `useQueryResult.placeholder.spec.ts` because `mock.module` has
 * to run before the hook is imported.
 */
import { beforeEach, expect, it, mock } from "bun:test";
import { renderHook, waitFor } from "@testing-library/react";
import {
   clearCache,
   mockServerProvider,
   pending,
   serverWrapper,
} from "../../test/serverProvider";

const answered = { data: { result: "[]" } };
const executeQueryModel = mock((): Promise<unknown> => pending());
mockServerProvider({ models: { executeQueryModel } });

const { useQueryResult } = await import("./useQueryResult");

const spec = {
   environmentName: "env",
   packageName: "pkg",
   modelPath: "index.malloy",
   queryName: "by_region",
};

beforeEach(() => {
   clearCache();
   executeQueryModel.mockReset();
   executeQueryModel.mockImplementation(() => pending());
});

const renderResult = () =>
   renderHook(
      (props: { hidden: boolean; region: string }) =>
         useQueryResult({
            ...spec,
            givens: { REGION: props.region },
            includeHiddenFilesAndSources: props.hidden,
         }),
      { wrapper: serverWrapper, initialProps: { hidden: true, region: "W" } },
   );

it("shows no hidden file's answer while the same request runs plainly", async () => {
   executeQueryModel.mockImplementationOnce(() => Promise.resolve(answered));
   const { result, rerender } = renderResult();
   await waitFor(() => expect(result.current.data as unknown).toBe(answered));

   rerender({ hidden: false, region: "W" });

   // The plain request is still running: nothing to show, not the hidden rows.
   expect(result.current.isPlaceholderData).toBe(false);
   expect(result.current.data).toBeUndefined();
});

it("keeps the last answer while only the givens change", async () => {
   executeQueryModel.mockImplementationOnce(() => Promise.resolve(answered));
   const { result, rerender } = renderResult();
   await waitFor(() => expect(result.current.data as unknown).toBe(answered));

   rerender({ hidden: true, region: "E" });

   expect(result.current.isPlaceholderData).toBe(true);
   expect(result.current.data as unknown).toBe(answered);
});
