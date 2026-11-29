// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A tile whose refetch fails keeps its last result on screen (`ResultPanel`),
 * so it must not tell the host its query failed, and a refetch's 403 must not
 * swap that result for the restricted notice. A tile that never loaded still
 * reports its failure and, in text-source mode, the notice.
 *
 * Isolated: it replaces `useQueryResult` for the whole process, which every
 * other query surface's spec needs real.
 */
import { afterEach, describe, expect, it, mock } from "bun:test";
import { cleanup, render, screen } from "@testing-library/react";
import type { ReactNode } from "react";
import type { QueryResultState } from "../../hooks/useQueryResult";
import { ReportEventsContext, type ReportEventBody } from "../Report/telemetry";

let state = {} as QueryResultState;
mock.module("../../hooks/useQueryResult", () => ({
   useQueryResult: () => state,
}));

const { DashboardTile } = await import("./DashboardTile");
const { RESTRICTED_NOTICE } = await import("./textSource");

// As the query hook hands a refused request on: an ApiError with its status.
const forbidden = Object.assign(new Error("forbidden"), { status: 403 });
const loaded = { data: { result: "{}" } };

function tileUnder(emit: (body: ReportEventBody) => void): ReactNode {
   return (
      <ReportEventsContext.Provider value={{ emit, listening: true }}>
         <DashboardTile
            environmentName="env"
            packageName="pkg"
            modelPath="ops.malloy"
            tile="sales_by_month"
            givens={new Map()}
            declaredTypes={new Map()}
            height={400}
            preamble="source: s is orders"
            index={0}
         />
      </ReportEventsContext.Provider>
   );
}

afterEach(cleanup);

describe("a tile whose refetch fails", () => {
   it("keeps its result and reports no failed query", () => {
      state = {
         isError: true,
         isRefetchError: true,
         isLoadingError: false,
         error: new Error("Network Error"),
         data: loaded,
      } as unknown as QueryResultState;
      const emit = mock((_body: ReportEventBody) => {});
      render(tileUnder(emit));
      expect(emit).not.toHaveBeenCalled();
      expect(screen.queryByText("Network Error")).toBeNull();
   });

   it("keeps its result on a 403, rather than the restricted notice", () => {
      state = {
         isError: true,
         isRefetchError: true,
         isLoadingError: false,
         error: forbidden,
         data: loaded,
      } as unknown as QueryResultState;
      render(tileUnder(() => {}));
      expect(screen.queryByText(RESTRICTED_NOTICE)).toBeNull();
   });
});

describe("a tile that never loaded", () => {
   it("reports its failed query, and a 403 shows the restricted notice", () => {
      state = {
         isError: true,
         isRefetchError: false,
         isLoadingError: true,
         error: forbidden,
      } as unknown as QueryResultState;
      const emit = mock((_body: ReportEventBody) => {});
      render(tileUnder(emit));
      expect(emit).toHaveBeenCalledTimes(1);
      expect(emit.mock.calls[0][0]).toMatchObject({
         type: "report.query_failed",
         tile: 0,
      });
      expect(screen.getByText(RESTRICTED_NOTICE)).toBeDefined();
   });
});
