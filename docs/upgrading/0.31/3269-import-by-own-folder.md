---
section: authors
breaking: yes
situation: An import that names the package's own folder, by its absolute path, a `file:` URL or `../<package folder>/x.malloy`
before: the import reads the file
after: the publish is refused and a package already published does not load, with the file, the line and the path to write; a compile reports the same error. A `--! styles` line that names the folder this way loads no styles, with a line in the log
action: write the plain path between the two files, such as `import "shared/base.malloy"`, and publish it as a new version
check: Find imports by absolute path, by `file:` URL or through a version's folder. Run `rg -nU -g '*.malloy' -g '*.malloynb' "import\s+(\{[^}]*\}\s*from\s+)?['\"](/|file:|[A-Za-z]:|(\.\.[/\\\\]+)+([^'\"]*[/\\\\])?[0-9]+\.[0-9]+\.[0-9]+)"` in the package. For a package served in watch mode, look also for `../` followed by its own folder's name.
---
