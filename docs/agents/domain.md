# Domain Docs

How the engineering skills should read this repo's domain documentation, and where they write to it.

## Before exploring, read these

- **`CONTEXT.md`** at the repo root. It is this repo's glossary ("This file owns the words"). Read it before naming a function, a test or an EXPLAIN line. Its test rules are binding: every new test is written twice, as a `.sh` suite and as its pytest twin, with the same check names.
- **`design/`** holds the decisions. Two documents own a question each:
  - `design/NATIVE_FORMAT_AND_INTERFACE_SPEC.md` owns what the format and the interface are.
  - `design/ROADMAP.md` owns what is planned.

  Read the other `design/*.md` plans and specs that touch the area you're about to work in, some of which are named for an issue, such as `design/ISSUE_133_PLAN.md`.

## Never create `GLOSSARY.md` or `docs/adr/`

The skills' default layout, a root `GLOSSARY.md` and `docs/adr/` created lazily, does not apply here. A second glossary next to `CONTEXT.md` would drift from it.

- A new or sharpened term goes into `CONTEXT.md`.
- A decision goes into `design/`, either as a new document or as an edit to the one that owns the question.

Each goes through a normal PR, like any other change.

## Use the glossary's vocabulary

When your output names a domain concept (in an issue title, a refactor proposal, a hypothesis or a test name), use the term as `CONTEXT.md` defines it. Don't drift to synonyms it avoids.

If the concept you need isn't in `CONTEXT.md` yet, that's a signal. Either you're inventing language the project doesn't use (reconsider), or there's a real gap: propose the term in a PR to `CONTEXT.md`.

## Flag conflicts with the spec

If your output contradicts `design/NATIVE_FORMAT_AND_INTERFACE_SPEC.md` or another `design/` decision, say so explicitly instead of silently overriding it.

Where the spec and the shipped defaults disagree, the defaults are what you will observe. `CONTEXT.md` lists the known cases. Read the spec for intent and the code for behaviour.
