// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** What a run knows of a package's model files beside its plan. Plain data. */

/** What a model file says as its author wrote it, whatever its compile gives. */
export interface BuildFile {
   /** A digest of its text and of the text of every file it imports, directly or not. */
   texts: string;
   /** Whether its own text declares a stored table, or cannot be told. */
   storesTables: boolean;
}

/** A model file that a run goes without: it does not compile, or reads what is away. */
export interface FileLeftOut {
   /** In the package. */
   path: string;
   /** For the server's log: it may quote the file's text. */
   why: string;
   /** Whether its text is at fault, and not what it reads. */
   doesNotCompile: boolean;
   /** Whether a later run may build it with no edit: what it reads was not there. */
   canRetry: boolean;
}
