// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where an emitted access record goes besides the log: nothing in
 * production; a spec installs a sink to read the records it emits. A leaf,
 * so the record module needs nothing from what reads it.
 */

/** What takes each emitted record; it must never throw. */
export interface AccessRecordSink {
   add(record: object): void;
}

let sink: AccessRecordSink | undefined;

/** The sink in force, or none. */
export function accessRecordSink(): AccessRecordSink | undefined {
   return sink;
}

/** Install (or with `undefined`, remove) the sink. */
export function setAccessRecordSink(next: AccessRecordSink | undefined): void {
   sink = next;
}
