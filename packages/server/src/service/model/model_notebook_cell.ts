// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { type ModelDef, type QueryMaterializer } from "@malloydata/malloy";
import { type NotebookCellKind } from "../reports/notebook";

/** One cell of a linear `.malloy` report, attached at discovery. */
export interface RunnableNotebookCell {
   type: "code" | "markdown";
   kind?: NotebookCellKind;
   text: string;
   /** A linear report code cell's own `#(markdown)` prose. */
   markdown?: string;
   /** The 0-based inclusive lines of `text` that hold `markdown`, as the reader saw them. */
   proseLines?: [number, number][];
   codeLine?: number;
   /** The joined text of the statement's leading `#"` lines. */
   caption?: string;
   runnable?: QueryMaterializer;
   /**
    * This cell's compiled modelDef: the model state AFTER its own declarations.
    * Its `.givens` (transitive through imports) is every given the cell can
    * reference.
    */
   modelDef?: ModelDef;
}
