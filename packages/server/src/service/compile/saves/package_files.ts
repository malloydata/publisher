// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The files of one package as one job reads them: each file once, so its key and
 * its compile see the same bytes.
 */

import { fileURLToPath } from "url";
import type { DataStyles } from "@malloydata/render";
import { MalloyError, type URLReader } from "@malloydata/malloy";
import {
   errMessage,
   ImportOutsidePackageError,
   packageRelativePath,
   readPackageURL,
   refuseOwnFolderImport,
} from "../../../utils";
import type { AuthorModelInput } from "../../address/compiled_model_key";
import { sha256Hex } from "../../address/digest";
import { NOTEBOOK_FILE_SUFFIX } from "../../../constants";
import { ModelCompilationError } from "../../../errors";
import { compileFile, compileURL } from "../../core/compile_root";
import {
   declaresExtract,
   extractTextDigest,
   hasSyntaxError,
   type ReRootedView,
   unboundExtractMessage,
   withViewsNamed,
} from "../../extracts/extract_scan";
import type { ExtractOwnQueries } from "../../extracts/own_query";
import { dataStylesForFile } from "../../model/data_styles";
import { notebookTexts } from "./model_keys";

interface PackageFile {
   text: string;
   /** What the file's own `--! styles` lines name. */
   styles: DataStyles;
   /** Why those could not be used: the text does not compile. */
   stylesProblem?: string;
   styleFiles: { path: string; hash: string | null }[];
   /** It declares an extract that the scan did not bind, so it never compiles. */
   unbound?: true;
   /** Its text is the one written for it. */
   rewritten?: true;
   /** Its author's text, where `text` is not that. */
   own?: string;
}

/** Whether a file can have the name: none can with a host, an encoded slash or a bad escape in it. */
function namesFile(url: URL): boolean {
   if (url.protocol !== "file:") return false;
   try {
      fileURLToPath(url);
      return true;
   } catch {
      return false;
   }
}

/**
 * What the scan of a package's extracts found, as a load takes it: the files it
 * read, each with the digest of its text (`boundExtractFiles`), and the texts it
 * writes for those that declare or read an extract. Their own text would compile
 * the extract's query live. With them, each extract's own query (`ownQueries`): the
 * job compiles it for the columns of its target.
 */
export interface BoundExtracts extends ExtractOwnQueries {
   bound: { modelPath: string; sha256: string }[];
   rewrites: { modelPath: string; source: string }[];
   /** The queries that only those texts have, which no message may name. */
   views?: ReRootedView[];
}

export class PackageFiles {
   private readonly bound: ReadonlyMap<string, string>;
   private readonly rewrites: ReadonlyMap<string, string>;
   private readonly views: readonly ReRootedView[];
   private readonly edited: ReadonlyMap<string, string>;
   private readonly files = new Map<string, Promise<PackageFile | undefined>>();
   /** The URLs that were read and lead out of the package. */
   private readonly outside = new Set<string>();

   /**
    * `folder`: the package's own, on disk.
    * `extracts`: what its extract scan bound. Absent: nothing.
    * `edited`: texts read in place of the files there, or beside them.
    */
   constructor(
      private readonly folder: string,
      extracts: Omit<BoundExtracts, keyof ExtractOwnQueries> = {
         bound: [],
         rewrites: [],
      },
      edited: readonly { path: string; text: string }[] = [],
   ) {
      this.edited = new Map(
         edited.map(({ path, text }) => {
            // Looked up by the path its URL has: `./a.malloy` is `a.malloy`.
            const named = this.pathOf(this.urlOf(path));
            if (named === undefined) {
               throw new Error(`${path} names no file of the package.`);
            }
            return [named, text];
         }),
      );
      this.bound = new Map(
         extracts.bound.map(({ modelPath, sha256 }) => [modelPath, sha256]),
      );
      this.rewrites = new Map(
         extracts.rewrites.map(({ modelPath, source }) => [modelPath, source]),
      );
      this.views = extracts.views ?? [];
   }

   /** `text`, a message about a file, as the author of the files would name what it names. */
   readonly asWritten = (text: string): string =>
      withViewsNamed(this.views, text);

   readonly urlOf = compileURL;

   /**
    * The path of the package's file at `url`, by where the URL leads on disk. An
    * import may name a version's own folder (`../1.0.0/base.malloy`): it is
    * refused in every version, but for another reason in that one.
    */
   readonly pathOf = (url: URL): string | undefined =>
      namesFile(url) ? packageRelativePath(this.folder, url.href) : undefined;

   readonly textOf = async (path: string): Promise<string | undefined> =>
      (await this.file(path))?.text;

   /** The text of the file at `path` as its author wrote it. */
   async authorTextOf(path: string): Promise<string | undefined> {
      const file = await this.file(path);
      return file?.own ?? file?.text;
   }

   /** Whether there is no text at `path` because it leads out of the package. */
   readonly leadsOut = async (path: string): Promise<boolean> =>
      (await this.textOf(path)) === undefined &&
      this.outside.has(this.urlOf(path).href);

   readonly stylesOf = async (
      path: string,
   ): Promise<AuthorModelInput["styles"]> =>
      (await this.file(path))?.styleFiles ?? [];

   readonly declaresUnbound = async (path: string): Promise<boolean> =>
      (await this.file(path))?.unbound === true;

   /** Throws where `path` declares an extract that the scan did not bind. */
   async refuseUnbound(path: string): Promise<void> {
      if (await this.declaresUnbound(path)) {
         throw new ModelCompilationError({
            message: unboundExtractMessage(path),
         });
      }
   }

   /** Throws where a text was written for a file that is not there as it was scanned. */
   async checkRewrites(): Promise<void> {
      for (const path of this.rewrites.keys()) {
         if (!(await this.file(path))?.rewritten) {
            throw new ModelCompilationError({
               message: `${path} changed while the package was loaded. Load it again.`,
            });
         }
      }
   }

   /** The styles of the files at `paths`, the later over the earlier. */
   async mergedStyles(paths: readonly string[]): Promise<DataStyles> {
      let merged: DataStyles = {};
      for (const path of paths) {
         merged = { ...merged, ...(await this.file(path))?.styles };
      }
      return merged;
   }

   /** The text of the file at `url`. */
   async textAtURL(url: string): Promise<string | undefined> {
      const path = this.pathOf(new URL(url));
      return path === undefined ? undefined : this.textOf(path);
   }

   /** The texts of the files at `paths`, by the path each compiles under. */
   async texts(paths: readonly string[]): Promise<Map<string, string>> {
      const texts = new Map<string, string>();
      for (const path of paths) {
         const text = await this.textOf(path);
         if (text !== undefined) texts.set(compileFile(path), text);
      }
      return texts;
   }

   /**
    * Hands the compiler the texts read here, and never reads the disk itself. Why
    * there is no text may name the file as the import does, and nothing of the
    * folder the package is in: it is saved for every package with this text.
    *
    * It has no `getInvalidationKey`: Malloy then asks `readURL` for each import,
    * a saved one too, and what is refused here fails the importer.
    */
   readonly urlReader: URLReader = {
      readURL: async (url: URL) => {
         const path = this.pathOf(url);
         if (path === undefined) throw new ImportOutsidePackageError();
         await refuseOwnFolderImport(this.folder, url);
         const file = await this.file(path);
         if (!file) {
            throw new Error(
               `The package has no file ${path} that it may read.`,
            );
         }
         await this.refuseUnbound(path);
         if (file.stylesProblem) throw new MalloyError(file.stylesProblem);
         return file.text;
      },
   };

   private file(path: string): Promise<PackageFile | undefined> {
      let read = this.files.get(path);
      if (!read) {
         read = this.read(path);
         this.files.set(path, read);
      }
      return read;
   }

   private async read(path: string): Promise<PackageFile | undefined> {
      const url = this.urlOf(path);
      const own = await this.textAt(url);
      if (own === undefined) return undefined;
      // Text changed since the scan compiles as itself.
      const scanned = this.bound.get(path) === extractTextDigest(own);
      // One with a syntax error compiles nothing, and its own errors are told.
      const unbound = (one: string) =>
         declaresExtract(one) && !hasSyntaxError(one);
      if (!scanned && notebookTexts(path, own).some(unbound)) {
         return { text: own, styles: {}, styleFiles: [], unbound: true };
      }
      const rewrite = scanned ? this.rewrites.get(path) : undefined;
      const text = rewrite ?? own;
      const rewritten = rewrite !== undefined && {
         rewritten: true as const,
         own,
      };
      // A notebook names no styles of its own.
      if (path.endsWith(NOTEBOOK_FILE_SUFFIX)) {
         return { text, styles: {}, styleFiles: [], ...rewritten };
      }
      const styleFiles: PackageFile["styleFiles"] = [];
      let unread: { error: unknown } | undefined;
      const reader = {
         readURL: async (url: URL) => {
            const styles = await this.textAt(url).catch((error: unknown) => {
               unread = { error };
               throw error;
            });
            styleFiles.push({
               path: this.pathOf(url) ?? url.href,
               hash: styles === undefined ? null : sha256Hex(styles),
            });
            if (styles === undefined) throw new Error("it cannot be read");
            return styles;
         },
      };
      try {
         const styles = await dataStylesForFile(url.href, text, reader);
         // Any failed read counts there as a file with no styles.
         if (unread) throw unread.error;
         return { text, styles, styleFiles, ...rewritten };
      } catch (error) {
         if (unread) throw unread.error;
         const stylesProblem = errMessage(error);
         return { text, styles: {}, stylesProblem, styleFiles, ...rewritten };
      }
   }

   /** Undefined: there is no such file in the package. Throws when the disk does not answer. */
   private async textAt(url: URL): Promise<string | undefined> {
      if (!namesFile(url)) return undefined;
      const edited = this.edited.get(this.pathOf(url) ?? "");
      if (edited !== undefined) return edited;
      try {
         return await readPackageURL(this.folder, url);
      } catch (error) {
         if (error instanceof ImportOutsidePackageError) {
            this.outside.add(url.href);
         }
         const { code } = error as NodeJS.ErrnoException;
         const none =
            error instanceof ImportOutsidePackageError ||
            code === "ENOENT" ||
            code === "ENOTDIR" ||
            code === "ENAMETOOLONG" ||
            // A name with a null character in it.
            code === "ERR_INVALID_ARG_VALUE" ||
            code === "EISDIR";
         if (none) return undefined;
         throw error;
      }
   }
}
