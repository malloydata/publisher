---
"@malloy-publisher/create-malloy-package": patch
---

`--client none` scaffolds a package with no agent files

`--client none` writes the package, `package.json`, `publisher.config.json` and `.gitignore`, and no agent files: no `.mcp.json`, `AGENTS.md`, `CLAUDE.md` or `.claude/skills/`. Use it in a folder inside a repository that already sets up agents. Without it, an agent session working there loads two sets of agent files. Agent files already in the folder, from an earlier run or your own, are left as they were, and the run names them, since an old `.mcp.json` there may name other ports. Its `start` and `reset` scripts pass `--no-mcp-config-file-enabled`, so the server does not write a `.mcp.json` of its own either. A rerun over an existing workspace keeps its `package.json` and the scripts in it; add `--force` to set them again.

A run with any other `--client` now warns when a folder above it, up to the git root, has an `AGENTS.md`, a `CLAUDE.md` or `.claude/skills/`, which a session started below also loads. A `.mcp.json` above is not counted: a session reads one only from the folder it starts in. It still writes the agent files, and the warning names the folder and suggests `--client none`. Your home directory is not counted, because what is there is your own setup, including when it is reached through a symlink.
