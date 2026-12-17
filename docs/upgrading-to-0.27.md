<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.27

0.27.0 is a breaking minor. This guide lists every change by who has to act.

## 3. API clients and hosts

| Situation | 0.26.x | 0.27.0 | What to do |
| --- | --- | --- | --- |
| A boot on a `publisher.db` that lost rows its package folders under `publisher_data/` still name: its `.wal` missing or torn, as a copy or restore that took `publisher.db` alone after a crash leaves it (#2345) | Booted ready on the emptied store (0.26.2: logged `store_rows_missing`, listed each package in `/status` `loadErrors` with the code `store-rows-missing`, counted them in `PUBLISHER_READY`, and kept the folders) | Refused: logs `store_rows_missing` at error level, prints `PUBLISHER_INIT_FAILED` naming the folders and the fix, and exits with code 1 without serving, changing nothing under `publisher_data/`. The `store-rows-missing` `loadErrors` code is no longer sent. Detected as in 0.26.2: not for one package folder holding one version after a crash, in an environment the store still has, which is what a crashed first publish leaves ([local-state.md](local-state.md#the-recovery-contract)) | Restore `publisher.db` with its `.wal` from the same backup; or move the named folders out of `publisher_data/`, start, create each missing environment and publish each package again from the moved copy; or start once with `--initialize-storage` to discard them, which wipes the store and every package copy. An orchestrator that restarts a failed process restarts into the same refusal: alert on `PUBLISHER_INIT_FAILED` or `store_rows_missing`, not only on readiness |

## 4. Check before you upgrade

- A server whose 0.26.2 `/status` `loadErrors` lists an entry with the code `store-rows-missing`, or
  whose log has `store_rows_missing`, will not start on 0.27.0. Recover it first, as the row above
  says.
