# Truth models

One folder per quality target, `truth/<target>/`, holding that target's frozen
truth model: the copy every answer key is derived on, never the package being
optimized. A latency target has no folder. Folder names keep the model paths
apart, so two targets may each declare a source of the same name.

The answering agent never reads these files. The conductor may: a truth
model is how the keys were derived, not a key.
