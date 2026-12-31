---
"@malloy-publisher/server": minor
---

A GCS or S3 package folder whose objects would be one local file is refused

**[breaking] Two objects that would land in one file on the server's volume are refused, not silently merged.** On a case-insensitive volume (macOS, Windows), `Model.malloy` and `model.malloy` are one file, and so are a composed and a decomposed spelling of one Unicode name. A GCS or S3 folder fetch wrote both objects to that file, and the staged package held whichever was written last. The fetch now learns how the volume compares names and, before any download starts, refuses with a 400 a folder whose objects would be written to one file. The refusal names both objects. Names that are distinct on the volume still fetch, such as those two on a case-sensitive Linux volume. Two spellings of one path (`pkg/a.malloy` and `pkg//a.malloy`) are refused on every volume.

**Who is affected:** operators whose GCS or S3 package folder holds objects that collide by case or Unicode normalization, served from a macOS or Windows volume. **What to do:** rename one of the two objects in the bucket. See docs/upgrading-to-0.27.md, section 3.

Covers #2643
