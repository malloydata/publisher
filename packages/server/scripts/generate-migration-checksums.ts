// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Rewrites src/storage/migrations/checksums.ts from the migration files.
 * src/storage/migrations/migrations.spec.ts fails until this has been run
 * after a migration file is added or changed. A migration that has shipped in
 * a release is never changed: every store that applied it would refuse to
 * start (docs/migrations.md).
 */
import fs from "fs";
import path from "path";
import {
   checksumsModule,
   fileChecksums,
   MIGRATIONS_DIR,
} from "../src/storage/migrations/file_checksums";

const out = path.join(MIGRATIONS_DIR, "checksums.ts");
fs.writeFileSync(out, checksumsModule(fileChecksums()));
console.log(`wrote ${path.relative(process.cwd(), out)}`);
