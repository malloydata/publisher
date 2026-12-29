// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A staged version's tree, made plain before it is placed: from here a
 * published version holds only regular files and directories, so nothing
 * that reads it (the file manifest, the package's sandbox, an extract's file
 * identity, the data-app route) ever follows a link.
 *
 * - A link that resolves inside the package, to a file or a directory,
 *   becomes a copy of its target. A copied directory's own links are judged
 *   the same way, each resolved from where it is in the tree as fetched,
 *   never from where its copy lands; a link back into a directory the copy
 *   is inside is a loop.
 * - A link out of the package, a dangling one, a loop, and any special file
 *   (a FIFO, a socket, a device) are removed, each reported by path, never
 *   its target. The three kinds of link share one reason, so the report
 *   never says whether a path outside the package exists.
 * - The copies are bounded (entries, bytes, the longest path): links that
 *   multiply refuse the publish (413) rather than fill the disk.
 *
 * Runs after the content hash is taken, so a version republished from the
 * same source keeps its hash. `.git` is left as it is: no reader reads it.
 */

import * as fs from "fs";
import * as path from "path";
import { ArchiveTooLargeError, PackageVersionError } from "../../errors";

/** Why an entry was removed from a staged tree. */
type DroppedReason =
   /**
    * A link that leads to no file or directory inside the package: out of
    * it, to nothing, or back into itself. One reason for all three, so what
    * a publish reports never depends on whether a path outside the package
    * exists.
    */
   "link-unresolved" | "special-file";

export interface DroppedEntry {
   /** Package-relative, `/`-separated. */
   path: string;
   reason: DroppedReason;
}

/** Directories never normalized: repository state, not package content. */
const SKIPPED = new Set([".git"]);

const WINDOWS = process.platform === "win32";

/**
 * Where the link at `source` leads, read from its text against its own
 * directory, as Windows resolves a link (a `..` by its spelling). A staged
 * copy may hold a directory link as a file-type link, which Windows will not
 * open as a directory, so when the link itself does not resolve inside the
 * package, the path it names is resolved instead.
 */
async function lexicalTarget(source: string): Promise<string> {
   return path.resolve(
      path.dirname(source),
      await fs.promises.readlink(source),
   );
}

/** Each link and special file under `root`, by its package-relative path, sorted. */
async function linksAndSpecials(
   root: string,
): Promise<{ links: string[]; specials: string[] }> {
   const links: string[] = [];
   const specials: string[] = [];
   const visit = async (relative: string): Promise<void> => {
      const dir = relative === "" ? root : path.join(root, relative);
      let entries: fs.Dirent[];
      try {
         entries = await fs.promises.readdir(dir, { withFileTypes: true });
      } catch {
         return;
      }
      for (const entry of entries) {
         const at = relative === "" ? entry.name : `${relative}/${entry.name}`;
         if (entry.isSymbolicLink()) links.push(at);
         else if (entry.isDirectory()) {
            if (!SKIPPED.has(entry.name)) await visit(at);
         } else if (!entry.isFile()) specials.push(at);
      }
   };
   await visit("");
   return { links: links.sort(), specials: specials.sort() };
}

/** A regular file as it was when resolved: copied only while it still is that file. */
interface ResolvedFile {
   file: string;
   /**
    * Its identity, as BigInt: a Windows file id is 64 bits wide, and as a
    * Number the ids of two files next to each other often read as equal.
    */
   dev: bigint;
   ino: bigint;
   /** Its size when resolved, charged against the copy limits. */
   size?: number;
}

/**
 * What making a tree plain may write, the same fixed limits an archive is
 * held to: a link to a directory is copied whole, so links to links
 * multiply, and without a bound a few dozen of them fill the disk.
 */
const NORMALIZE_ENTRY_LIMIT = 100_000;
const NORMALIZE_BYTE_LIMIT = 8 * 1024 ** 3;

/** Answered (413) when the copies a tree's links make pass a limit. */
function tooLarge(limits: {
   entries: number;
   bytes: number;
}): ArchiveTooLargeError {
   return new ArchiveTooLargeError(
      `The package's links would copy past a fixed limit (${limits.entries.toLocaleString("en-US")} entries, ${limits.bytes.toLocaleString("en-US")} bytes, or the longest path the file system holds); nothing was placed. Put fewer links to directories in the package.`,
   );
}

/**
 * A staged tree changed while it was being made plain: the publish is
 * refused, `PACKAGE_TREE_CHANGED` (409).
 */
export class PackageTreeChangedError extends PackageVersionError {
   constructor(detail?: string) {
      super(
         "PACKAGE_TREE_CHANGED",
         `The package's files changed while its version was being published${detail ? ` (${detail})` : ""}; nothing was placed. Publish again.`,
      );
   }
}

/**
 * Copy `source` to `target`, only while it is still the regular file
 * resolved: opened without following a link, and its device and inode those
 * recorded. A file swapped for a link, or for another file, after it was
 * resolved refuses the publish rather than copy something else.
 */
export async function copyResolvedFile(
   source: ResolvedFile,
   target: string,
): Promise<void> {
   // Never through a link, and never waiting on a FIFO swapped in.
   const noFollow = fs.constants.O_NOFOLLOW ?? 0;
   const noBlock = fs.constants.O_NONBLOCK ?? 0;
   let handle: fs.promises.FileHandle;
   try {
      handle = await fs.promises.open(
         source.file,
         fs.constants.O_RDONLY | noFollow | noBlock,
      );
   } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      // Gone, or swapped for a link or a FIFO, since it was resolved. Any
      // other failure (a permission) is not transient: it is thrown as is.
      if (
         code === "ENOENT" ||
         code === "ELOOP" ||
         code === "EMLINK" ||
         code === "ENXIO" ||
         // A socket swapped in, on macOS (Linux answers ENXIO).
         code === "EOPNOTSUPP" ||
         code === "ENOTDIR"
      ) {
         throw new PackageTreeChangedError(code);
      }
      throw error;
   }
   try {
      const stats = await handle.stat({ bigint: true });
      if (
         !stats.isFile() ||
         stats.dev !== source.dev ||
         stats.ino !== source.ino
      ) {
         throw new PackageTreeChangedError();
      }
      const out = await fs.promises.open(target, "w");
      try {
         const buffer = Buffer.alloc(1 << 20);
         for (let position = 0; ; ) {
            const { bytesRead } = await handle.read(
               buffer,
               0,
               buffer.length,
               position,
            );
            if (bytesRead === 0) break;
            position += bytesRead;
            // Grown since it was resolved: never more than was counted.
            if (source.size !== undefined && position > source.size) {
               throw new PackageTreeChangedError("grew while it was copied");
            }
            await out.write(buffer, 0, bytesRead);
         }
      } finally {
         await out.close();
      }
   } finally {
      await handle.close();
   }
}

/** Whether `child` is `parent` or under it. */
const within = (parent: string, child: string) =>
   child === parent || child.startsWith(parent + path.sep);

/**
 * Make the staged tree at `root` plain, in place. Returns each entry it
 * removed, sorted by path. An entry it cannot resolve (a link that dangles,
 * loops or leaves the package, or a special file) is removed and reported.
 * A tree that changes under it refuses with {@link PackageTreeChangedError}
 * (409); copies past a limit, the longest path included, refuse with
 * `ArchiveTooLargeError` (413); any other I/O failure is thrown as is.
 */
export async function normalizePackageTree(
   root: string,
   limits: { entries: number; bytes: number } = {
      entries: NORMALIZE_ENTRY_LIMIT,
      bytes: NORMALIZE_BYTE_LIMIT,
   },
): Promise<DroppedEntry[]> {
   const realRoot = await fs.promises.realpath(root);
   const dropped = new Map<string, DroppedReason>();
   // What the copies have reached and written so far, against the fixed
   // limits: each copied directory and each entry one holds is one entry.
   let entriesReached = 0;
   let bytesWritten = 0;
   const countEntry = () => {
      entriesReached += 1;
      if (entriesReached > limits.entries) throw tooLarge(limits);
   };
   const copyFile = async (source: ResolvedFile, target: string) => {
      bytesWritten += source.size ?? 0;
      if (bytesWritten > limits.bytes) throw tooLarge(limits);
      await copyResolvedFile(source, target);
   };
   /** An entry gone since it was listed: the tree changed under the publish. */
   const treeChanged = (error: unknown): never => {
      const code = (error as NodeJS.ErrnoException).code;
      if (code === "ENOENT" || code === "ENOTDIR" || code === "ELOOP") {
         throw new PackageTreeChangedError(code);
      }
      throw error;
   };

   /**
    * Where the link at `source` (an absolute path in the tree as it was)
    * leads: a file or a directory inside the package, by its real path; or
    * why it is dropped. Resolved from where the link IS, never from where a
    * copy of it will be.
    */
   const resolve = async (
      source: string,
   ): Promise<ResolvedFile | { dir: string } | { drop: DroppedReason }> => {
      let real = await fs.promises.realpath(source).catch(() => undefined);
      // Both arms, never only a failed resolve: a link resolved outside and
      // one to nothing must be judged alike, or the outcome would say
      // whether an outside path exists.
      if (WINDOWS && (real === undefined || !within(realRoot, real))) {
         real = await lexicalTarget(source)
            .then((target) => fs.promises.realpath(target))
            .catch(() => real);
      }
      if (real === undefined || !within(realRoot, real)) {
         return { drop: "link-unresolved" };
      }
      try {
         const stats = await fs.promises.stat(real, { bigint: true });
         if (stats.isFile()) {
            return {
               file: real,
               dev: stats.dev,
               ino: stats.ino,
               size: Number(stats.size),
            };
         }
         if (stats.isDirectory()) return { dir: real };
         return { drop: "special-file" };
      } catch {
         return { drop: "link-unresolved" };
      }
   };

   /**
    * Copy the directory `from` (a real path inside the package) to `to`
    * (`relative` in the tree), plain: each link in it resolved from its own
    * location in `from`, a file copied, a directory copied the same way, and
    * anything else dropped. `holding` is the real directories the copy is
    * inside, so a link back into one is a loop, never an endless copy.
    */
   const copyPlain = async (
      from: string,
      to: string,
      relative: string,
      holding: ReadonlySet<string>,
   ): Promise<void> => {
      countEntry();
      await fs.promises.mkdir(to, { recursive: true });
      let entries: fs.Dirent[];
      try {
         entries = await fs.promises.readdir(from, { withFileTypes: true });
      } catch (error) {
         // Gone or swapped since it was resolved: never copied as empty.
         treeChanged(error);
         return;
      }
      for (const entry of entries) {
         // Every entry a copied directory holds is counted, copied or
         // removed: links that multiply reach each of them again.
         countEntry();
         const source = path.join(from, entry.name);
         const target = path.join(to, entry.name);
         const at = `${relative}/${entry.name}`;
         let kind: ResolvedFile | { dir: string } | { drop: DroppedReason };
         if (entry.isSymbolicLink()) kind = await resolve(source);
         else if (entry.isDirectory()) kind = { dir: source };
         else if (entry.isFile()) {
            const stats = await fs.promises
               .lstat(source, { bigint: true })
               .catch(treeChanged);
            kind = {
               file: source,
               dev: stats.dev,
               ino: stats.ino,
               size: Number(stats.size),
            };
         } else kind = { drop: "special-file" };
         if ("drop" in kind) {
            dropped.set(at, kind.drop);
         } else if ("file" in kind) {
            await copyFile(kind, target);
         } else {
            const real = await fs.promises
               .realpath(kind.dir)
               .catch(treeChanged);
            // Checked again here, as each file is: the tree may have moved.
            if (!within(realRoot, real)) {
               dropped.set(at, "link-unresolved");
               continue;
            }
            if (holding.has(real)) {
               dropped.set(at, "link-unresolved");
               continue;
            }
            await copyPlain(real, target, at, new Set([...holding, real]));
         }
      }
   };

   const { links, specials } = await linksAndSpecials(root);
   for (const special of specials) {
      await fs.promises.rm(path.join(root, special), { force: true });
      dropped.set(special, "special-file");
   }
   // Each link resolved against the tree as fetched, before any is
   // replaced: a copy reads its target's own links from where they are.
   const resolved = await Promise.all(
      links.map(async (link) => ({
         link,
         to: await resolve(path.join(root, link)),
      })),
   );
   // A copy of a directory reads the original tree, so it is made from a
   // snapshot: copy each into a staging spot first, then put it in place.
   const scratch = await fs.promises.mkdtemp(
      path.join(path.dirname(root), ".normalize-"),
   );
   try {
      const placed: { link: string; from: string }[] = [];
      for (const [index, { link, to }] of resolved.entries()) {
         if ("drop" in to) {
            dropped.set(link, to.drop);
            continue;
         }
         const spot = path.join(scratch, String(index));
         if ("file" in to) {
            await copyFile(to, spot);
         } else {
            // A link to a directory that holds it would copy without end.
            const linkReal = path.join(
               await fs.promises
                  .realpath(path.dirname(path.join(root, link)))
                  .catch(treeChanged),
               path.basename(link),
            );
            if (within(to.dir, linkReal)) {
               dropped.set(link, "link-unresolved");
               continue;
            }
            await copyPlain(to.dir, spot, link, new Set([to.dir]));
         }
         placed.push({ link, from: spot });
      }
      for (const { link } of resolved) {
         await fs.promises.rm(path.join(root, link), { force: true });
      }
      for (const { link, from } of placed) {
         await fs.promises
            .rename(from, path.join(root, link))
            .catch(treeChanged);
      }
   } catch (error) {
      // Copies nest a link's path inside another's, so a few long names
      // can pass the longest path the file system holds: a limit, too.
      if ((error as NodeJS.ErrnoException).code === "ENAMETOOLONG") {
         throw tooLarge(limits);
      }
      throw error;
   } finally {
      await fs.promises.rm(scratch, { recursive: true, force: true });
   }
   return [...dropped]
      .map(([p, reason]) => ({ path: p, reason }))
      .sort((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0));
}
