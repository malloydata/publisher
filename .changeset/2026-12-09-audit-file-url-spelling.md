---
"@malloy-publisher/server": patch
---

Discovery spells a model file's URL as the compiler does

**[fix] A model file's own notes are matched to its sources under any package path.** Discovery built a model file's URL by hand, so under a server root or package path holding a character a URL encodes, such as `#` or `%`, it did not match the URL the compiler records, and a file-level note was not attributed to the sources the file declares. Both now use the same spelling.
