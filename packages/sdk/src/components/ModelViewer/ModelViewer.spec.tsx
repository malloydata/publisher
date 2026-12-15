// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   act,
   fireEvent,
   render,
   screen,
   waitFor,
} from "@testing-library/react";
import { beforeEach, describe, expect, it, mock } from "bun:test";
import {
   cacheKeys,
   clearCache,
   mockServerProvider,
   serverWrapper,
} from "../../../test/serverProvider";
import { globalQueryClient } from "../../utils/queryClient";

const string = { kind: "string_type" };
const number = { kind: "number_type" };
const items = {
   name: "items",
   schema: {
      fields: [
         {
            kind: "dimension",
            name: "name",
            type: string,
            annotations: [{ value: "#(index)\n" }],
         },
         { kind: "measure", name: "item_count", type: number },
         { kind: "calculate", name: "running_total", type: number },
         { kind: "view", name: "by_name", schema: { fields: [] } },
      ],
   },
};
const other = {
   name: "other",
   schema: { fields: [{ kind: "dimension", name: "code", type: string }] },
};
const sourceText = `source: items is duckdb.table('items.parquet') extend {
  dimension: name is upper(raw_name)
  measure: item_count is count()
  view: by_name is { group_by: name }
}
source: other is duckdb.table('other.parquet')
query: all_names is items -> by_name
`;
const model = {
   data: {
      sourceInfos: [JSON.stringify(items), JSON.stringify(other)],
      queries: [{ name: "all_names", sourceName: "items" }],
      sourceText,
   },
};
const result = JSON.stringify({
   schema: { fields: [{ kind: "dimension", name: "name", type: string }] },
   data: {
      kind: "array_cell",
      array_value: [
         {
            kind: "record_cell",
            record_value: [
               { kind: "string_cell", string_value: `27" Monitor` },
            ],
         },
      ],
   },
});

const getModel = mock(
   (..._args: unknown[]): Promise<{ data: unknown }> => Promise.resolve(model),
);
const executeQueryModel = mock((..._args: unknown[]) =>
   Promise.resolve({ data: { result } }),
);
// An older server has no entities route: the page reads code from the text.
const notFound = () =>
   Promise.reject(
      Object.assign(new Error("Not Found"), { response: { status: 404 } }),
   );
const getPackageEntities = mock(
   (..._args: unknown[]): Promise<{ data: unknown }> => notFound(),
);
mockServerProvider({
   models: { getModel, executeQueryModel },
   packages: { getPackageEntities },
});

const { ModelViewer } = await import("./ModelViewer");

const URI = "publisher://environments/env/packages/pkg/models/shop.malloy";
const sentQueries = () =>
   executeQueryModel.mock.calls.map(
      (call) => (call[3] as { query: string }).query,
   );

beforeEach(() => {
   clearCache();
   getModel.mockClear();
   executeQueryModel.mockClear();
   getPackageEntities.mockClear();
   getPackageEntities.mockImplementation(notFound);
});

describe("ModelViewer", () => {
   it("opens on the source with views, its sections in reading order", async () => {
      render(<ModelViewer resourceUri={URI} />, { wrapper: serverWrapper });
      expect(
         await screen.findByRole("heading", { name: "items", level: 1 }),
      ).toBeTruthy();
      const sections = screen
         .getAllByRole("region")
         .map((r) => r.getAttribute("aria-label"));
      expect(sections).toEqual([
         "Views",
         "Queries",
         "Measures",
         "Calculations",
         "Dimensions",
      ]);
      // Browsing costs nothing: no row runs until it is opened.
      expect(executeQueryModel).not.toHaveBeenCalled();
   });

   it("runs an opened view by name, with no value in the text", async () => {
      render(<ModelViewer resourceUri={URI} />, { wrapper: serverWrapper });
      fireEvent.click(await screen.findByRole("button", { name: /by_name/ }));
      await waitFor(() => expect(executeQueryModel).toHaveBeenCalled());
      expect(sentQueries()).toEqual(["run: `items` -> `by_name`"]);
   });

   it("runs a named query by name", async () => {
      render(<ModelViewer resourceUri={URI} />, { wrapper: serverWrapper });
      fireEvent.click(await screen.findByRole("button", { name: /all_names/ }));
      await waitFor(() => expect(executeQueryModel).toHaveBeenCalled());
      expect(sentQueries()).toEqual(["run: `all_names`"]);
   });

   it("lists a tagged dimension's values from one quoted query", async () => {
      render(<ModelViewer resourceUri={URI} />, { wrapper: serverWrapper });
      fireEvent.click(await screen.findByRole("button", { name: /^name/ }));
      expect(await screen.findByText(`27" Monitor`)).toBeTruthy();
      const [query] = sentQueries();
      expect(query).toContain("group_by: `name`");
      expect(query).not.toContain("Monitor");
   });

   it("shows the source a host names, and says so when the model has none by that name", async () => {
      const { rerender } = render(
         <ModelViewer resourceUri={URI} sourceName="other" />,
         { wrapper: serverWrapper },
      );
      expect(
         await screen.findByRole("heading", { name: "other", level: 1 }),
      ).toBeTruthy();
      rerender(<ModelViewer resourceUri={URI} sourceName="nope" />);
      expect(
         await screen.findByText("This model has no source named nope."),
      ).toBeTruthy();
      expect(screen.getByRole("button", { name: "items" })).toBeTruthy();
   });

   it("hands a picked source to its host", async () => {
      const onSourceChange = mock((_name: string) => {});
      render(
         <ModelViewer
            resourceUri={URI}
            sourceName="items"
            onSourceChange={onSourceChange}
         />,
         { wrapper: serverWrapper },
      );
      fireEvent.click(await screen.findByRole("button", { name: /2 sources/ }));
      fireEvent.click(
         await screen.findByRole("button", { name: /Open source other/ }),
      );
      expect(onSourceChange.mock.calls).toEqual([["other"]]);
   });

   it("keeps a loaded model when a refetch fails", async () => {
      // The model stays in the cache when a background refetch fails, and the
      // reader was looking at it: an error card in its place threw it away
      // over a request the reader never made.
      render(<ModelViewer resourceUri={URI} />, { wrapper: serverWrapper });
      expect(
         await screen.findByRole("heading", { name: "items", level: 1 }),
      ).toBeTruthy();

      getModel.mockImplementation(() =>
         Promise.reject(new Error("Network Error")),
      );
      try {
         await act(async () => {
            await globalQueryClient.refetchQueries();
            // Let the failed refetch's state reach the render.
            await new Promise((resolve) => setTimeout(resolve, 0));
         });
         expect(getModel).toHaveBeenCalledTimes(2);
         console.log(
            "DBG",
            globalQueryClient
               .getQueryCache()
               .getAll()
               .map((q) => JSON.stringify(q.queryKey) + ":" + q.state.status),
            document.body.textContent?.slice(0, 300),
         );
         expect(
            screen.getByRole("heading", { name: "items", level: 1 }),
         ).toBeTruthy();
         expect(screen.queryByText(/Failed to load model/)).toBeNull();
      } finally {
         getModel.mockImplementation(() => Promise.resolve(model));
      }
   });

   it("says what the server said when the model isn't there", async () => {
      getModel.mockImplementationOnce(() =>
         Promise.reject({
            response: {
               status: 404,
               data: { message: "gone.malloy does not exist" },
            },
         }),
      );
      render(
         <ModelViewer resourceUri="publisher://environments/env/packages/pkg/models/gone.malloy" />,
         { wrapper: serverWrapper },
      );
      expect(
         await screen.findByText("gone.malloy does not exist"),
      ).toBeTruthy();
      expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
   });

   it("draws a host's additions on a field's line", async () => {
      render(
         <ModelViewer
            resourceUri={URI}
            extensions={{
               renderFieldStatus: ({ field }) =>
                  field.name === "item_count" ? <span>Rolled up</span> : null,
            }}
         />,
         { wrapper: serverWrapper },
      );
      expect(await screen.findByText("Rolled up")).toBeTruthy();
   });
});

// A model whose `items` reads a given with no default, and a named query the
// model gives no source, over `other`, which reads none.
const gatedText = `source: items is duckdb.table('items.parquet') extend {
  where: name = $REGION
  dimension: name is upper(raw_name)
  view: by_name is { group_by: name }
}
source: other is duckdb.table('other.parquet')
query: other_codes is other -> { group_by: code }
`;
const gatedModel = (given: Record<string, unknown> = {}) => ({
   data: {
      sourceInfos: [JSON.stringify(items), JSON.stringify(other)],
      queries: [{ name: "other_codes" }],
      sourceText: gatedText,
      givens: [{ name: "REGION", type: "string", ...given }],
   },
});
const sentBodies = () =>
   executeQueryModel.mock.calls.map(
      (call) =>
         call[3] as {
            query: string;
            givens?: Record<string, unknown>;
            queryMetadata?: Record<string, string>;
         },
   );

describe("ModelViewer givens", () => {
   it("sends a host's given values as the request's givens, never in the text", async () => {
      getModel.mockImplementation(() => Promise.resolve(gatedModel()));
      try {
         render(
            <ModelViewer
               resourceUri={URI}
               // `source` is the host's own parameter, not a given.
               givens={{ REGION: `x" or "a" = "a`, source: "items" }}
            />,
            { wrapper: serverWrapper },
         );
         fireEvent.click(
            await screen.findByRole("button", { name: /by_name/ }),
         );
         await waitFor(() => expect(executeQueryModel).toHaveBeenCalled());
         const [body] = sentBodies();
         expect(body.query).toBe("run: `items` -> `by_name`");
         expect(body.givens).toEqual({ REGION: `x" or "a" = "a` });
      } finally {
         getModel.mockImplementation(() => Promise.resolve(model));
      }
   });

   it("reports applied values to its host, with every name it manages", async () => {
      getModel.mockImplementation(() => Promise.resolve(gatedModel()));
      const onGivensChange = mock(
         (_givens: Record<string, string>, _managed: readonly string[]) => {},
      );
      try {
         render(
            <ModelViewer
               resourceUri={URI}
               givens={{ REGION: "West" }}
               onGivensChange={onGivensChange}
            />,
            { wrapper: serverWrapper },
         );
         fireEvent.click(await screen.findByRole("button", { name: "Reset" }));
         await waitFor(() =>
            expect(onGivensChange.mock.calls.at(-1)).toEqual([{}, ["REGION"]]),
         );
      } finally {
         getModel.mockImplementation(() => Promise.resolve(model));
      }
   });

   it("holds a run, and a dimension's values, that need a given with no value", async () => {
      getModel.mockImplementation(() => Promise.resolve(gatedModel()));
      try {
         render(<ModelViewer resourceUri={URI} />, { wrapper: serverWrapper });
         fireEvent.click(
            await screen.findByRole("button", { name: /by_name/ }),
         );
         expect(
            await screen.findByText(/This needs a value for the given REGION/),
         ).toBeTruthy();
         fireEvent.click(screen.getByRole("button", { name: /^name/ }));
         expect(
            (await screen.findByTestId("model-viewer-values-unavailable"))
               .textContent,
         ).toContain("REGION");
         expect(executeQueryModel).not.toHaveBeenCalled();
      } finally {
         getModel.mockImplementation(() => Promise.resolve(model));
      }
   });

   it("runs a named query with no source on the givens its text reads, not the model's every one", async () => {
      getModel.mockImplementation(() => Promise.resolve(gatedModel()));
      try {
         render(<ModelViewer resourceUri={URI} />, { wrapper: serverWrapper });
         fireEvent.click(
            await screen.findByRole("button", { name: /other_codes/ }),
         );
         await waitFor(() => expect(executeQueryModel).toHaveBeenCalled());
         expect(sentQueries()).toEqual(["run: `other_codes`"]);
      } finally {
         getModel.mockImplementation(() => Promise.resolve(model));
      }
   });

   it("leaves a given the host fills out of the section and the gate", async () => {
      getModel.mockImplementation(() => Promise.resolve(gatedModel()));
      try {
         render(<ModelViewer resourceUri={URI} hostGivenNames={["REGION"]} />, {
            wrapper: serverWrapper,
         });
         fireEvent.click(
            await screen.findByRole("button", { name: /by_name/ }),
         );
         await waitFor(() => expect(executeQueryModel).toHaveBeenCalled());
         expect(screen.queryByTestId("model-givens-section")).toBeNull();
      } finally {
         getModel.mockImplementation(() => Promise.resolve(model));
      }
   });

   it("reads a picker's options when it is opened, never on render", async () => {
      getModel.mockImplementation(() =>
         Promise.resolve(
            gatedModel({
               default: "West",
               control: "select",
               suggest: { source: "items", dimension: "name" },
            }),
         ),
      );
      try {
         render(<ModelViewer resourceUri={URI} />, { wrapper: serverWrapper });
         const picker = await screen.findByRole("button", { name: /^REGION/ });
         await new Promise((resolve) => setTimeout(resolve, 50));
         expect(executeQueryModel).not.toHaveBeenCalled();
         fireEvent.click(picker);
         await waitFor(() => expect(executeQueryModel).toHaveBeenCalled());
         expect(sentQueries()[0]).toContain("group_by: `name`");
      } finally {
         getModel.mockImplementation(() => Promise.resolve(model));
      }
   });
});

describe("ModelViewer host props", () => {
   it("reads a hidden file, and keeps it apart from the curated read", async () => {
      const { unmount } = render(<ModelViewer resourceUri={URI} />, {
         wrapper: serverWrapper,
      });
      await screen.findByRole("heading", { name: "items", level: 1 });
      unmount();
      render(<ModelViewer resourceUri={URI} includeHiddenFilesAndSources />, {
         wrapper: serverWrapper,
      });
      await screen.findByRole("heading", { name: "items", level: 1 });
      expect(getModel.mock.calls.map((call) => call[4])).toEqual([false, true]);
      // Two entries: the curated read's answer is never served for the hidden
      // read, nor the hidden file's text to a reader who can't edit it.
      const keys = cacheKeys("model-viewer-sources");
      expect(keys).toHaveLength(2);
      expect(keys.filter((key) => key.includes("off-surface"))).toHaveLength(1);
   });

   it("says a field's code couldn't be read when a host's entities failed", async () => {
      // `running_total` has no declaration in the file's text, so its code is
      // the host's to give; a failed read says so rather than spinning.
      render(<ModelViewer resourceUri={URI} entities={[]} entitiesError />, {
         wrapper: serverWrapper,
      });
      fireEvent.click(
         await screen.findByRole("button", { name: /^running_total/ }),
      );
      expect(
         await screen.findByText("Couldn't load this model's code right now."),
      ).toBeTruthy();
   });

   it("shows a view the model imports with its code from the server's entities", async () => {
      // `imported_view` is declared in a file this model imports, so this
      // file's text doesn't hold it; the server's entities carry it.
      const withImported = {
         ...items,
         schema: {
            fields: [
               ...items.schema.fields,
               { kind: "view", name: "imported_view", schema: { fields: [] } },
            ],
         },
      };
      getModel.mockImplementation(() =>
         Promise.resolve({
            data: {
               ...model.data,
               sourceInfos: [JSON.stringify(withImported)],
            },
         }),
      );
      getPackageEntities.mockImplementation(() =>
         Promise.resolve({
            data: [
               {
                  modelPath: "shop.malloy",
                  fields: [
                     {
                        name: "imported_view",
                        source: "items",
                        kind: "view",
                        code: "imported_view is { group_by: name }",
                        annotations: [],
                        table: {},
                     },
                  ],
               },
            ],
         }),
      );
      try {
         render(<ModelViewer resourceUri={URI} />, { wrapper: serverWrapper });
         fireEvent.click(
            await screen.findByRole("button", { name: /^imported_view/ }),
         );
         fireEvent.click(await screen.findByRole("button", { name: "Malloy" }));
         expect(
            (await screen.findByTestId("model-viewer-definition")).textContent,
         ).toContain("view: imported_view is { group_by: name }");
         // Read under the page's own surface rules: not the hidden files.
         expect(getPackageEntities.mock.calls[0].slice(0, 4)).toEqual([
            "env",
            "pkg",
            undefined,
            undefined,
         ]);
      } finally {
         getModel.mockImplementation(() => Promise.resolve(model));
      }
   });

   it("shows the SQL its result ran, once it has run", async () => {
      executeQueryModel.mockImplementationOnce(() =>
         Promise.resolve({
            data: {
               result: JSON.stringify({
                  ...JSON.parse(result),
                  sql: "SELECT upper(raw_name) AS name FROM items\n",
               }),
            },
         }),
      );
      render(<ModelViewer resourceUri={URI} />, { wrapper: serverWrapper });
      fireEvent.click(await screen.findByRole("button", { name: /by_name/ }));
      // Until the run is back, SQL says why it can't be shown yet.
      expect(
         screen.getByRole("button", {
            name: "Its SQL shows once this view has run",
         }),
      ).toBeTruthy();
      fireEvent.click(await screen.findByRole("button", { name: "SQL" }));
      expect((await screen.findByTestId("model-viewer-sql")).textContent).toBe(
         "SELECT upper(raw_name) AS name FROM items",
      );
      // The SQL is the run's own: no second request compiles it.
      expect(executeQueryModel).toHaveBeenCalledTimes(1);
   });

   it("says so when a run's result carries no SQL", async () => {
      // The default result has no `sql`.
      render(<ModelViewer resourceUri={URI} />, { wrapper: serverWrapper });
      fireEvent.click(await screen.findByRole("button", { name: /by_name/ }));
      fireEvent.click(await screen.findByRole("button", { name: "SQL" }));
      expect(
         await screen.findByText("Publisher sent no SQL for this view."),
      ).toBeTruthy();
      expect(screen.queryByTestId("model-viewer-sql")).toBeNull();
   });

   it("sends its labels with every run and reports each run that settles", async () => {
      const onQueryRun = mock((_event: unknown) => {});
      render(
         <ModelViewer
            resourceUri={URI}
            queryMetadata={{ surface: "test" }}
            onQueryRun={onQueryRun}
         />,
         { wrapper: serverWrapper },
      );
      fireEvent.click(await screen.findByRole("button", { name: /by_name/ }));
      await waitFor(() => expect(onQueryRun).toHaveBeenCalled());
      expect(sentBodies()[0].queryMetadata).toEqual({ surface: "test" });
      expect(onQueryRun.mock.calls[0][0]).toMatchObject({ outcome: "success" });
   });

   it("shows a host's entities: a field's code, the table a source reads, a join's way out", async () => {
      const joinHref = mock(
         (target: { modelPath: string; sourceName: string }) =>
            `/models/${target.modelPath}?source=${target.sourceName}`,
      );
      const withJoin = {
         ...items,
         schema: {
            fields: [
               ...items.schema.fields,
               {
                  kind: "join",
                  name: "maker",
                  relationship: "one",
                  schema: {
                     fields: [
                        { kind: "dimension", name: "country", type: string },
                     ],
                  },
               },
            ],
         },
      };
      getModel.mockImplementation(() =>
         Promise.resolve({
            data: { ...model.data, sourceInfos: [JSON.stringify(withJoin)] },
         }),
      );
      try {
         const { container } = render(
            <ModelViewer
               resourceUri={URI}
               joinHref={joinHref}
               entities={[
                  {
                     name: "item_count",
                     source: "items",
                     fieldType: "measure",
                     code: "measure: item_count is count(distinct id)",
                     table: {
                        connectionName: "duckdb",
                        tableName: "items",
                     },
                  },
                  {
                     name: "maker",
                     source: "items",
                     fieldType: "join",
                     code: "join_one: maker is makers on maker_id = maker.id",
                     joinTarget: {
                        modelPath: "makers.malloy",
                        sourceName: "makers",
                     },
                  },
               ]}
            />,
            { wrapper: serverWrapper },
         );
         expect(
            (await screen.findByTestId("model-viewer-source-table"))
               .textContent,
         ).toBe("duckdb.items");
         fireEvent.click(screen.getByRole("button", { name: /^item_count/ }));
         expect(
            (await screen.findByTestId("model-viewer-definition")).textContent,
         ).toContain("count(distinct id)");
         expect(joinHref.mock.calls[0][0]).toEqual({
            modelPath: "makers.malloy",
            sourceName: "makers",
         });
         expect(
            container.querySelector(
               'a[href="/models/makers.malloy?source=makers"]',
            ),
         ).toBeTruthy();
         // A host's entities stand in for the server's: none are read.
         expect(getPackageEntities).not.toHaveBeenCalled();
      } finally {
         getModel.mockImplementation(() => Promise.resolve(model));
      }
   });

   it("marks a host's column description as generated", async () => {
      render(
         <ModelViewer
            resourceUri={URI}
            sourceName="other"
            entities={[
               {
                  name: "code",
                  source: "other",
                  fieldType: "column",
                  code: "duckdb.table('other.parquet')",
               },
            ]}
            columnDescriptions={
               new Map([["other", new Map([["code", "The product code"]])]])
            }
         />,
         { wrapper: serverWrapper },
      );
      expect(await screen.findByText("The product code")).toBeTruthy();
      expect(
         screen.getByTestId("model-viewer-field-doc-generated"),
      ).toBeTruthy();
   });
});

describe("ModelViewer extensions", () => {
   it("draws a host's chips and card on the source, and its summary and chips in the picker", async () => {
      render(
         <ModelViewer
            resourceUri={URI}
            renderSourceStatus={(name) => <span>Status of {name}</span>}
            extensions={{
               renderSourceDetail: ({ sourceName }) => (
                  <span>Built from {sourceName}</span>
               ),
               describePickerSource: ({ sourceName }) =>
                  sourceName === "other"
                     ? {
                          summary: "Other things.",
                          status: <span>Fresh</span>,
                       }
                     : undefined,
            }}
         />,
         { wrapper: serverWrapper },
      );
      expect(await screen.findByText("Status of items")).toBeTruthy();
      expect(screen.getByText("Built from items")).toBeTruthy();
      fireEvent.click(screen.getByRole("button", { name: /2 sources/ }));
      expect(await screen.findByText("Other things.")).toBeTruthy();
      expect(screen.getByText("Fresh")).toBeTruthy();
      expect(
         screen.getByTestId("model-sources-summary-generated"),
      ).toBeTruthy();
   });

   it("lists only the rows a host shows, and drops a section it empties", async () => {
      render(
         <ModelViewer
            resourceUri={URI}
            extensions={{
               showField: ({ field }) => field.name !== "item_count",
            }}
         />,
         { wrapper: serverWrapper },
      );
      await screen.findByRole("heading", { name: "items", level: 1 });
      expect(screen.queryByRole("button", { name: /^item_count/ })).toBeNull();
      // Its only measure not listed, the section goes with it.
      expect(screen.queryByRole("region", { name: "Measures" })).toBeNull();
      expect(screen.getByRole("region", { name: "Dimensions" })).toBeTruthy();
   });

   it("puts a host's action on a field's line, and its card in place of the row's", async () => {
      render(
         <ModelViewer
            resourceUri={URI}
            extensions={{
               renderFieldAction: ({ field }) =>
                  field.name === "item_count" ? (
                     <button type="button">Rebuild</button>
                  ) : null,
               renderFieldDetail: ({ field }, builtIn) =>
                  field.name === "item_count" ? (
                     <span>Host card</span>
                  ) : field.name === "running_total" ? null : (
                     builtIn
                  ),
            }}
         />,
         { wrapper: serverWrapper },
      );
      expect(
         await screen.findByRole("button", { name: "Rebuild" }),
      ).toBeTruthy();
      fireEvent.click(screen.getByRole("button", { name: /^item_count/ }));
      expect(await screen.findByText("Host card")).toBeTruthy();
      expect(screen.queryByTestId("model-viewer-field-card")).toBeNull();
      // Nothing to show: the row doesn't open.
      expect(
         screen
            .getByRole("region", { name: "Calculations" })
            .querySelector("button[aria-expanded]"),
      ).toBeNull();
   });

   it("hands a run's actions its givens and cache key", async () => {
      const renderRunActions = mock((_run: unknown) => (
         <button type="button">Download</button>
      ));
      render(
         <ModelViewer resourceUri={URI} extensions={{ renderRunActions }} />,
         {
            wrapper: serverWrapper,
         },
      );
      fireEvent.click(await screen.findByRole("button", { name: /by_name/ }));
      expect(
         await screen.findByRole("button", { name: "Download" }),
      ).toBeTruthy();
      const run = renderRunActions.mock.calls.at(-1)?.[0] as {
         query: string;
         queryKey: readonly unknown[];
      };
      expect(run.query).toBe("run: `items` -> `by_name`");
      expect(run.queryKey).toContain("run: `items` -> `by_name`");
   });

   it("shows a host's count of values, and its reason when there are none", async () => {
      const fetchSamples = mock((request: { fieldName: string }) =>
         Promise.resolve(
            request.fieldName === "name"
               ? { values: ["a", "b"], total: 40 }
               : { values: [] },
         ),
      );
      render(<ModelViewer resourceUri={URI} extensions={{ fetchSamples }} />, {
         wrapper: serverWrapper,
      });
      fireEvent.click(await screen.findByRole("button", { name: /^name/ }));
      expect(
         await screen.findByText("The most common of 40 values"),
      ).toBeTruthy();
      expect(executeQueryModel).not.toHaveBeenCalled();
   });

   it("reads a host's values afresh for each generation it names", async () => {
      const fetchSamples = mock(() => Promise.resolve(["a", "b"]));
      const viewer = (samplesGeneration: string) => (
         <ModelViewer
            resourceUri={URI}
            extensions={{ fetchSamples, samplesGeneration }}
         />
      );
      const { rerender } = render(viewer("r1"), { wrapper: serverWrapper });
      fireEvent.click(await screen.findByRole("button", { name: /^name/ }));
      await waitFor(() => expect(fetchSamples).toHaveBeenCalledTimes(1));
      rerender(viewer("r1"));
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(fetchSamples).toHaveBeenCalledTimes(1);
      rerender(viewer("r2"));
      await waitFor(() => expect(fetchSamples).toHaveBeenCalledTimes(2));
   });
});

// `items` reads REGION; `other` reads CODE.
const twoGivenText = `source: items is duckdb.table('items.parquet') extend {
  where: name = $REGION
  dimension: name is upper(raw_name)
  view: by_name is { group_by: name }
}
source: other is duckdb.table('other.parquet') extend {
  where: code = $CODE
}
`;
const twoGivenModel = {
   data: {
      sourceInfos: [JSON.stringify(items), JSON.stringify(other)],
      queries: [],
      sourceText: twoGivenText,
      givens: [
         { name: "REGION", type: "string", default: "All" },
         { name: "CODE", type: "string", default: "Any" },
      ],
   },
};

describe("ModelViewer runs and the values they read", () => {
   it("reports a dimension's sample read as a run, like a view's", async () => {
      const onQueryRun = mock((_event: unknown) => {});
      render(<ModelViewer resourceUri={URI} onQueryRun={onQueryRun} />, {
         wrapper: serverWrapper,
      });
      fireEvent.click(await screen.findByRole("button", { name: /^name/ }));
      expect(await screen.findByText(`27" Monitor`)).toBeTruthy();
      expect(onQueryRun.mock.calls[0][0]).toMatchObject({ outcome: "success" });
   });

   it("sends and keys a run on the givens it reads, so another source's given leaves it current", async () => {
      getModel.mockImplementation(() => Promise.resolve(twoGivenModel));
      try {
         const { rerender } = render(
            <ModelViewer resourceUri={URI} givens={{ REGION: "West" }} />,
            { wrapper: serverWrapper },
         );
         fireEvent.click(
            await screen.findByRole("button", { name: /by_name/ }),
         );
         await waitFor(() => expect(executeQueryModel).toHaveBeenCalled());
         rerender(
            <ModelViewer
               resourceUri={URI}
               givens={{ REGION: "West", CODE: "X1" }}
            />,
         );
         await new Promise((resolve) => setTimeout(resolve, 50));
         expect(screen.queryByTestId("model-viewer-run-stale")).toBeNull();
         expect(executeQueryModel).toHaveBeenCalledTimes(1);
         expect(sentBodies()[0].givens).toEqual({ REGION: "West" });
      } finally {
         getModel.mockImplementation(() => Promise.resolve(model));
      }
   });

   it("shows and sends a given its source may read through an import", async () => {
      // `items` builds on `regional`, from the import, which may read REGION;
      // `other` reads it here, so a scan that stopped at the file would settle
      // that `items` doesn't, and its run would go out without the value.
      const sourceText = `import "regions.malloy"
source: items is regional extend {
  dimension: name is upper(raw_name)
  view: by_name is { group_by: name }
}
source: other is duckdb.table('other.parquet') extend {
  where: code = $REGION
}
`;
      getModel.mockImplementation(() =>
         Promise.resolve({
            data: {
               ...twoGivenModel.data,
               sourceText,
               givens: [{ name: "REGION", type: "string" }],
            },
         }),
      );
      try {
         render(<ModelViewer resourceUri={URI} givens={{ REGION: "East" }} />, {
            wrapper: serverWrapper,
         });
         expect(await screen.findByTestId("model-givens-section")).toBeTruthy();
         fireEvent.click(
            await screen.findByRole("button", { name: /by_name/ }),
         );
         await waitFor(() => expect(executeQueryModel).toHaveBeenCalled());
         expect(sentBodies()[0].givens).toEqual({ REGION: "East" });
         // The page can't see what `regional` reads, and says so in the section
         // and on the run, rather than naming REGION as if it applied.
         expect(
            screen.getByTestId("model-givens-unknown").textContent,
         ).toContain("may not apply to it");
         expect(
            (await screen.findByTestId("model-viewer-run-defaults"))
               .textContent,
         ).toBe(
            "This page can't tell which givens this source reads. Where it reads one, it ran with REGION: East.",
         );
      } finally {
         getModel.mockImplementation(() => Promise.resolve(model));
      }
   });

   it("says nothing of the kind where the scan can tell", async () => {
      getModel.mockImplementation(() => Promise.resolve(twoGivenModel));
      try {
         render(<ModelViewer resourceUri={URI} />, { wrapper: serverWrapper });
         expect(await screen.findByTestId("model-givens-section")).toBeTruthy();
         expect(screen.queryByTestId("model-givens-unknown")).toBeNull();
         fireEvent.click(
            await screen.findByRole("button", { name: /by_name/ }),
         );
         expect(
            (await screen.findByTestId("model-viewer-run-defaults"))
               .textContent,
         ).toBe("Ran with the default REGION: All.");
      } finally {
         getModel.mockImplementation(() => Promise.resolve(model));
      }
   });

   it("lists the givens of a model that declares nothing else", async () => {
      getModel.mockImplementation(() =>
         Promise.resolve({
            data: {
               sourceInfos: [],
               queries: [],
               sourceText: "given: REGION :: string is 'All'\n",
               givens: [
                  {
                     name: "REGION",
                     type: "string",
                     default: "'All'",
                     label: "Region",
                  },
               ],
            },
         }),
      );
      try {
         render(<ModelViewer resourceUri={URI} />, { wrapper: serverWrapper });
         expect(
            await screen.findByText(
               "This model defines no sources or queries.",
            ),
         ).toBeTruthy();
         const section = screen.getByTestId("model-viewer-declared-givens");
         expect(section.textContent).toContain("REGION");
         expect(section.textContent).toContain("Region");
         expect(screen.getByText("1 given")).toBeTruthy();
         expect(
            screen.getByTestId("model-viewer-declared-givens-where")
               .textContent,
         ).toBe(
            "Declared here for the models that import this file. Nothing on this page reads them.",
         );
      } finally {
         getModel.mockImplementation(() => Promise.resolve(model));
      }
   });

   it("says which of a givens-only model's givens it imports", async () => {
      // The compiled model lists CODE too, which the file only imports.
      getModel.mockImplementation(() =>
         Promise.resolve({
            data: {
               sourceInfos: [],
               queries: [],
               sourceText:
                  "import { CODE } from \"codes.malloy\"\ngiven: REGION :: string is 'All'\n",
               givens: [
                  { name: "REGION", type: "string", default: "'All'" },
                  { name: "CODE", type: "string", default: "'x'" },
               ],
            },
         }),
      );
      try {
         render(<ModelViewer resourceUri={URI} />, { wrapper: serverWrapper });
         expect(
            (await screen.findByTestId("model-viewer-declared-givens-where"))
               .textContent,
         ).toBe(
            "For the models that import this file. CODE comes from a file this one imports; the rest are declared here. Nothing on this page reads them.",
         );
      } finally {
         getModel.mockImplementation(() => Promise.resolve(model));
      }
   });

   // `items` builds on `regional`, from the import, and REGION has no default:
   // the page can't tell whether `items` reads it.
   const importedRequired = (queries: unknown[] = [], text = "") => ({
      data: {
         ...twoGivenModel.data,
         queries,
         sourceText: `import "regions.malloy"
source: items is regional extend {
  dimension: name is upper(raw_name)
  view: by_name is { group_by: name }
}
source: other is duckdb.table('other.parquet') extend {
  where: code = $REGION
}
${text}`,
         givens: [{ name: "REGION", type: "string" }],
      },
   });

   it("runs anyway, at the reader's word, without a given the page can't tie to the source", async () => {
      getModel.mockImplementation(() => Promise.resolve(importedRequired()));
      try {
         render(<ModelViewer resourceUri={URI} />, { wrapper: serverWrapper });
         fireEvent.click(
            await screen.findByRole("button", { name: /by_name/ }),
         );
         expect(
            (await screen.findByTestId("model-viewer-run-blocked")).textContent,
         ).toContain("This page can't tell whether this source reads it.");
         expect(executeQueryModel).not.toHaveBeenCalled();
         fireEvent.click(screen.getByRole("button", { name: "Run anyway" }));
         await waitFor(() => expect(executeQueryModel).toHaveBeenCalled());
         expect(sentBodies()[0].givens).toBeUndefined();
         expect(
            (await screen.findByTestId("model-viewer-run-defaults"))
               .textContent,
         ).toBe(
            "Ran without a value for the given REGION, which this page can't tell this source reads.",
         );
      } finally {
         getModel.mockImplementation(() => Promise.resolve(model));
      }
   });

   it("says the same of a named query that runs over an imported source", async () => {
      getModel.mockImplementation(() =>
         Promise.resolve(
            importedRequired(
               [{ name: "by_region" }],
               "query: by_region is regional -> { group_by: name }\n",
            ),
         ),
      );
      try {
         render(<ModelViewer resourceUri={URI} />, { wrapper: serverWrapper });
         fireEvent.click(
            await screen.findByRole("button", { name: /by_region/ }),
         );
         expect(
            (await screen.findByTestId("model-viewer-run-blocked")).textContent,
         ).toBe(
            "This needs a value for the given REGION. Set it in the Givens section above. This page can't tell whether this query reads it.",
         );
         expect(
            screen.getByRole("button", { name: "Run anyway" }),
         ).toBeTruthy();
      } finally {
         getModel.mockImplementation(() => Promise.resolve(model));
      }
   });

   it("is current again when the values return to ones it already ran", async () => {
      getModel.mockImplementation(() => Promise.resolve(twoGivenModel));
      try {
         const view = (region: string) => (
            <ModelViewer resourceUri={URI} givens={{ REGION: region }} />
         );
         const { rerender } = render(view("A"), { wrapper: serverWrapper });
         fireEvent.click(
            await screen.findByRole("button", { name: /by_name/ }),
         );
         await waitFor(() =>
            expect(executeQueryModel).toHaveBeenCalledTimes(1),
         );
         rerender(view("B"));
         fireEvent.click(
            await screen.findByRole("button", {
               name: "Run with these values",
            }),
         );
         await waitFor(() =>
            expect(executeQueryModel).toHaveBeenCalledTimes(2),
         );
         rerender(view("A"));
         await new Promise((resolve) => setTimeout(resolve, 50));
         expect(screen.queryByTestId("model-viewer-run-stale")).toBeNull();
         expect(screen.getByTestId("model-viewer-result-card")).toBeTruthy();
         expect(executeQueryModel).toHaveBeenCalledTimes(2);
      } finally {
         getModel.mockImplementation(() => Promise.resolve(model));
      }
   });
});
