# saves

## Purpose

Keeps compiled models on disk, one file for each key, so that a model compiled
once can be read where it would be compiled again.

What this directory does not do:

- Make the key. [`service/address/compiled_model_key.ts`](../../address/compiled_model_key.ts)
  does. The store checks only that a file was saved for the key asked for.
- Compile, or decide which saves are in use or when one is deleted.
- Keep anything that must last. Any file may be deleted at any time.

Nothing serves from it yet.

## Interface

**Public files:** none

- [`save_store.ts`](./save_store.ts): `SaveStore(directory)`:
   - `put(key, value)` returns when the file is on disk. It throws
     `NotEncodableError` for a value a save cannot keep exactly, and the file
     system's own error, with its `code`, when the disk refuses.
   - `get(key)` answers the value, or `missing`, or `damaged` with the reason.
     Either way the caller makes the save again.
   - `list()` answers each save's size by key, and reads no save.
   - `delete(key)`, and `deleteUnfinished()` for what a killed `put` left.

`put` and `get` encode and decode synchronously, which takes tens of
milliseconds for a large model: call them on a worker.

## Domain model

- **Key**: a sha256 in hex. It names the file.
- **Save**: one line of JSON (the format's number, the key, the sizes, and a hash
  of what follows), then the content as text, compressed.
- **Format**: a number in the file, not in the key, so a later release can read
  older files. A format this release does not know reads as `damaged`.
- **Object graph**: the content's text. An object reached by more than one path is
  written once and is one object again when read. Access rules recognise an
  inherited rule because it is the same object, so this is a matter of
  correctness, not only of size. What must share objects goes into one save.

## Architecture

| File              | Does                                                             |
| ----------------- | ---------------------------------------------------------------- |
| `object_graph.ts` | a value to text and back, with its sharing; compares two values  |
| `save_file.ts`    | text to one file's bytes and back: first line, hash, compression |
| `save_store.ts`   | the files of one folder                                          |

Rules that hold here:

- A value the text cannot give back exactly (a date, a class instance, `NaN`, a
  hidden property) is refused, never saved as something close. One exception: an
  object with no prototype reads back as a plain object.
- The bytes of a save are read back and compared with the value before they are
  written.
- A file is written beside its place, flushed, and renamed into it
  (`writeFileDurably` in `service/core/`), so a reader sees a whole file. The
  rename is tried again while Windows refuses it because someone reads the file.

## Where to start reading

`SaveStore`, then `unpackSave` in `save_file.ts`, then the header of
`object_graph.ts`. `saved_models.spec.ts` saves and reads back every model of
the example and test packages.
