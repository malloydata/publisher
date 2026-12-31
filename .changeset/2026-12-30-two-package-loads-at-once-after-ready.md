---
"@malloy-publisher/server": patch
---

Two package loads run at once after the server is ready, where `packageLoad.workers` is 2 or more

Until now one package-load job (a publish, a reload, a watch-mode recompile, the first load or the listing of a published version) ran at a time once the server was ready, whatever `packageLoad.workers` said. Now two run at once, and never more than `packageLoad.workers`. The default of that setting is `1`, so a server that does not set it runs one at a time as before. Where it is 2 or more, two package-load workers stay alive after ready instead of one, once two jobs have run together: an idle worker holds about 260 MB. There is no setting for the number.
