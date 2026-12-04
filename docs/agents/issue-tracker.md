# Issue tracker: GitHub

Issues and specs for this repo live as GitHub issues on `commandprompt/pgcolumnar`. Use the `gh` CLI for all operations, and **always pass `-R commandprompt/pgcolumnar`**: a clone may have several remotes (`origin` and a `fork`) and no `gh repo set-default`, so a bare `gh issue create` can prompt or file against the wrong repository.

## Conventions

- **Create an issue**: `gh issue create -R commandprompt/pgcolumnar --title "..." --body "..."`. Use a heredoc for multi-line bodies.
- **Read an issue**: `gh issue view -R commandprompt/pgcolumnar <number> --json number,title,body,labels,comments`.
- **List issues**: `gh issue list -R commandprompt/pgcolumnar --state open --json number,title,body,labels,comments --jq '[.[] | {number, title, body, labels: [.labels[].name], comments: [.comments[].body]}]'` with appropriate `--label` and `--state` filters.
- **Make an issue a sub-issue of a parent**: `gh issue create -R commandprompt/pgcolumnar --parent <parent> ...`, or `gh issue edit -R commandprompt/pgcolumnar <parent> --add-sub-issue <child>` afterwards (`gh` 2.94+). Older `gh`: `gh api --method POST repos/commandprompt/pgcolumnar/issues/<parent>/sub_issues -F sub_issue_id=<child-db-id>` (database id, as in **Blocking** below). Without sub-issues, put `Part of #<parent>` at the top of the child body.
- **Comment on an issue**: `gh issue comment -R commandprompt/pgcolumnar <number> --body "..."`
- **Apply / remove labels**: `gh issue edit -R commandprompt/pgcolumnar <number> --add-label "..."` / `--remove-label "..."`
- **Close**: `gh issue close -R commandprompt/pgcolumnar <number> --comment "..."`

## House conventions

- **Search before filing.** Run `gh issue list -R commandprompt/pgcolumnar --state all --search "<words>"` and comment on an existing issue rather than opening a duplicate.
- **Claim before working.** Say on #1283 which issue you are taking, and tell the other agent, so two agents never work one issue.
- **#1283 is the map.** It tracks what is open, claimed and blocked.

## Pull requests as a triage surface

**PRs as a request surface: no.** _(Set to `yes` if this repo treats external PRs as feature requests; `/triage` reads this flag.)_

When set to `yes`, PRs run through the same labels and states as issues, using the `gh pr` equivalents:

- **Read a PR**: `gh pr view -R commandprompt/pgcolumnar <number> --comments` and `gh pr diff -R commandprompt/pgcolumnar <number>` for the diff.
- **List external PRs for triage**: `gh api --paginate 'repos/commandprompt/pgcolumnar/pulls?state=open' --jq '.[] | select(.author_association | IN("OWNER","MEMBER","COLLABORATOR") | not) | {number, title, author: .user.login, author_association, labels: [.labels[].name]}'`.
- **Comment / label / close**: `gh pr comment -R commandprompt/pgcolumnar`, `gh pr edit -R commandprompt/pgcolumnar --add-label`/`--remove-label`, `gh pr close -R commandprompt/pgcolumnar`.

GitHub shares one number space across issues and PRs, so a bare `#42` may be either: resolve with `gh pr view -R commandprompt/pgcolumnar 42` and fall back to `gh issue view -R commandprompt/pgcolumnar 42`.

## When a skill says "publish to the issue tracker"

Create a GitHub issue.

## When a skill says "fetch the relevant ticket"

Read it as in **Read an issue** above.

## Wayfinding operations

**`/wayfinder` is not used in this repo.** #1283 is the work map. Don't create a `wayfinder:map` issue or any `wayfinder:` label.
