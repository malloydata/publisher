---
"@malloy-publisher/create-malloy-package": patch
---

`--client none` scaffolds a package with no agent files

`--client none` writes the package, `package.json`, `publisher.config.json` and `.gitignore`, and no agent files: no `.mcp.json`, `AGENTS.md`, `CLAUDE.md` or `.claude/skills/`. Use it in a folder inside a repository that already sets up agents. Without it, an agent session working there loads two sets of agent files.

A run with any other `--client` now warns when a folder above it, up to the git root, has `.claude/skills/` or an `AGENTS.md`. It still writes the agent files, and the warning names the folder and suggests `--client none`. Your home directory is not counted, because `~/.claude/skills/` holds your own skills.
