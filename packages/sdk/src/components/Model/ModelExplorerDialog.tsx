// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import React from "react";
import { Dialog, DialogTitle, DialogContent, IconButton } from "@mui/material";
import CloseIcon from "@mui/icons-material/Close";
import { ModelExplorer } from "./ModelExplorer";
import { QueryExplorerResult } from "./SourcesExplorer";
import { CompiledModel } from "../../client";

interface ModelExplorerDialogProps {
   open: boolean;
   onClose: () => void;
   resourceUri: string;
   data?: CompiledModel;
   title?: string;
   hasValidImport?: boolean;
   existingQuery?: QueryExplorerResult;
   initialSelectedSourceIndex?: number;
   onChange?: (query: QueryExplorerResult) => void;
   onSourceChange?: (index: number) => void;
   givens?: Record<string, string>;
   onGivensChange?: (
      givens: Record<string, string>,
      managed: readonly string[],
   ) => void;
   startingGivens?: Record<string, string>;
   /** Read and run a file the package's `index.malloy` hides (see `ModelExplorer`). */
   includeHiddenFilesAndSources?: boolean;
}

export function ModelExplorerDialog({
   open,
   onClose,
   resourceUri,
   data,
   title = "Data Sources",
   hasValidImport = true,
   existingQuery,
   initialSelectedSourceIndex,
   onChange,
   onSourceChange,
   givens,
   onGivensChange,
   startingGivens,
   includeHiddenFilesAndSources,
}: ModelExplorerDialogProps) {
   return (
      <Dialog open={open} onClose={onClose} fullScreen>
         <DialogTitle
            sx={{
               display: "flex",
               justifyContent: "space-between",
               alignItems: "center",
            }}
         >
            {title}
            <IconButton onClick={onClose} sx={{ color: "text.secondary" }}>
               <CloseIcon />
            </IconButton>
         </DialogTitle>
         <DialogContent>
            {hasValidImport ? (
               <ModelExplorer
                  resourceUri={resourceUri}
                  data={data}
                  existingQuery={existingQuery}
                  initialSelectedSourceIndex={initialSelectedSourceIndex}
                  onChange={onChange}
                  onSourceChange={onSourceChange}
                  givens={givens}
                  onGivensChange={onGivensChange}
                  startingGivens={startingGivens}
                  includeHiddenFilesAndSources={includeHiddenFilesAndSources}
               />
            ) : (
               <div>No valid import statement found in cell</div>
            )}
         </DialogContent>
      </Dialog>
   );
}
