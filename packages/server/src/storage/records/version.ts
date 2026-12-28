// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A stored row's shape: what the store reads and writes, never the API's.

import type { LastCompile } from "./last_compile";

/** What made a version: docs/publisher-v1.md's `versions.origin`. */
export type VersionOrigin = "publish" | "republish" | "edit" | "migration";

/** Why a missing version's folder is not fetched again (Version.restoreStatus). */
export type VersionRestoreStatus = "hash_mismatch";

/**
 * One published, immutable version of a package. Its files never change after
 * publish; its lifecycle state, `latest` stamps and manifest binding do.
 */
export interface Version {
   /** The semantic version, exactly as the version's publisher.json declared it. */
   versionId: string;
   environmentId: string;
   packageName: string;
   /** The version's folder under the package: the version with `+` as `_`. */
   dirName: string;
   /** SHA-256 (hex) over the version's files at publish. */
   contentHash: string;
   /**
    * The location it was published from, as `redactLocation` records it: a URL's userinfo,
    * query and fragment are dropped (a GitHub location keeps its ref). Re-fetched from, except an
    * https `.zip` (signed or not), which is refused, not fetched: a signed one's record holds no
    * signature, so an operator republishes the version from either form when its folder is missing.
    */
   sourceLocation: string | null;
   /** The build manifest the version is bound to; null serves live. */
   manifestPath: string | null;
   /**
    * A host has bound the version to a manifest that bound, or built it (a
    * run with `buildInstructions`). Its binding is then the host's: with no
    * manifest it serves live, never this server's own run store. Never
    * cleared.
    */
   hostOwned: boolean;
   /**
    * Who controls the version, as stored in `versions.owner`: `standalone`
    * or `host:<id>` (a v0 bind or instructed run adopts as `host:legacy`).
    * Null on a row the release before inserted after a rollback, which is
    * read from {@link hostOwned}; absent where a row was not read.
    */
   owner?: string | null;
   /**
    * Its file manifest as published (`versions.files`, JSON written by
    * `encodeVersionFiles`): what its files are verified against each time
    * they are written to disk again. Null on a version published before it
    * was kept, until its files are next written; absent where a row was not
    * read.
    */
   fileManifest?: string | null;
   /**
    * `hash_mismatch`: the version's folder went missing and its location no
    * longer hashes to what was published, so it is not fetched again until
    * the version is placed again (a publish of the same content). Absent or
    * null otherwise.
    */
   restoreStatus?: VersionRestoreStatus | null;
   /** Taken out of service: never loaded or served. */
   archived: boolean;
   archivedAt: Date | null;
   /** When it last became the package's `latest`. */
   promotedAt: Date | null;
   /** When it last stopped being the package's `latest`. */
   demotedAt: Date | null;
   /** The description from the version's own publisher.json. */
   description: string | null;
   /**
    * The branch or tag a GitHub `/tree/<ref>` location was cloned at: the
    * ref it names, or the default branch the clone fell back to when that
    * ref is no branch or tag (#2225). Null for any other location, and for
    * a version published before 0.27.0.
    */
   gitRef: string | null;
   createdAt: Date;
   updatedAt: Date;
   /** Each update adds 1; v1's ETag, and the If-Match a write names. */
   revision: number;
   /**
    * The server's order of the package's versions: a publish takes the
    * package's highest plus one. Null on a row the release before inserted
    * after a rollback: that row keeps no number, and the next publish takes
    * the highest the package has.
    */
   seq: number | null;
   /** What made the version (docs/publisher-v1.md, the versions table). */
   origin: VersionOrigin;
   /** The version this one was made from; null for a publish. */
   parentVersion: string | null;
   /** Kept by retention whatever its age. */
   pinned: boolean;
}

/** What a publish records; the rest of a Version is set by the registry. */
export type NewVersion = Pick<
   Version,
   | "versionId"
   | "environmentId"
   | "packageName"
   | "dirName"
   | "contentHash"
   | "sourceLocation"
   | "manifestPath"
   | "description"
> &
   /**
    * Whether the publish bound a host manifest, false when absent; and the
    * ref a GitHub clone came from, null when absent.
    */
   Partial<Pick<Version, "hostOwned" | "gitRef" | "fileManifest">> & {
      /** How the publish's own compile ended; absent when it says nothing of the version's contract. */
      lastCompile?: LastCompile;
   };
