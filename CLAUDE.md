# pgcolumnar

## Agent skills

### Issue tracker

Issues and PRs live in GitHub Issues for commandprompt/pgcolumnar. Always pass `-R commandprompt/pgcolumnar` to `gh`, because a clone may have several remotes and no default. Issue #1283 is the work map, and `/wayfinder` is not used here. See `docs/agents/issue-tracker.md`.

### Triage labels

The five default triage labels: `needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human` and `wontfix`. `ready-for-human` means the work needs the owner or another human; `ready-for-agent` means either agent can take it. See `docs/agents/triage-labels.md`.

### Domain docs

Single-context. The glossary is `CONTEXT.md`, and decisions live in `design/`. **Never create `GLOSSARY.md` or `docs/adr/`**, even where a skill such as `/domain-modeling` says to: a new term goes into `CONTEXT.md` and a decision goes into `design/`, each through a normal PR. See `docs/agents/domain.md`.

### Performance and visibility

Before you change how delete marks, row groups or snapshots are read, or add a cache, read `docs/agents/performance-and-visibility.md`. It says how recent slow paths were found, and which tests a visibility change needs beyond the suites.
