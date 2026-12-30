# Repository instructions

## Last update

`2026-12-30T08:21:24+01:00`

## Scope and design authority

Before implementing or reviewing, read the applicable repository and subtree
instructions, relevant design sources, and the current code and tests.
Start with the [design index](docs/README.md) and its public snapshots. They
must be usable without privileged access. If a necessary authoritative revision
is unavailable, identify the specific uncertainty instead of guessing.

The project is specification-first. Human decisions direct the design; distinguish
questions and proposals from specified behavior and implemented capabilities.
Do not silently resolve open design questions or change specifications to match
code. Report discrepancies with evidence from both the design and implementation.

## Documentation ownership

- [README.md](README.md) introduces project identity, motivation, shared
  architecture, development methodology, high-level progress and entry points.
  Keep it accessible and retain the aims of exploring database internals and
  agentic development, with Convent as a possible future use.
- [docs/README.md](docs/README.md) indexes the design, reading order, snapshot
  provenance and refresh procedure. [docs/specs/](docs/specs/) holds dated
  public copies of externally maintained specifications and implementation guides.
  Put language-independent behavior and storage-type semantics in general design
  sources; recognize that upstream implementation guides are also published here.
- `<language>/README.md` covers building, testing, shared responsibilities,
  links from design to code and tests, integration boundaries and maturity.
  Keep general walkthroughs database-wide. Both general READMEs should present
  user storage types as brief peer status entries with design links. The catalog
  has its own lifecycle role; do not make one type the focus merely because it
  was implemented first.
- `<language>/docs/engineering.md` owns shared caller contracts,
  cross-component limitations, deferred validation and integration obligations.
  `<language>/docs/<component>.md` holds substantial language-specific API
  constraints, quirks and test evidence. Link to the general design. For example,
  [Cell semantics](docs/specs/convent-db-cell-spec.md) belong in its specification;
  [Haskell caller obligations](haskell/docs/cell.md) belong in its implementation
  notes. Do not create a stub for every planned component.
- `<language>/STYLE.md` owns language-local style rules; for example, see
  [Haskell style](haskell/STYLE.md).

## Maintaining documentation

On every implementation PR, including code-only changes, assess the impact on
behavior, contracts, capabilities, limitations, commands, tests, paths and
integration status. Update affected documents in the same PR and reconcile
duplicate status claims. Retire resolved follow-ups with evidence; when moving
text, preserve outstanding obligations. Distinguish shared limitations from
type-specific issues. Avoid churn when the change has no documentation impact.

Prefer an existing suitable page and link to a single explanation. Create a
focused page only for durable content with a clear owner and an incoming link.
Do not add per-PR reports, work diaries, handoff files, agent prompts or standalone
`*-FOLLOWUPS.md` files. Keep history in PRs and Git.

## Source integrity and links

Newly created or edited maintained Markdown, including this file, must have a
`## Last update` section immediately after its title. Use the actual edit time
as an ISO 8601 timestamp with timezone offset. Do not use dummy timestamps or
retrofit unrelated files merely to add one.

Do not hand-edit snapshots in ordinary PRs. For an authorized refresh, preserve
the upstream basename, content and timestamp for unchanged copies; compare the
copy with its source and check it is suitable for publication. Document any
authorized public adaptation and its original revision in the design index, and
date the adapted copy accurately. Preserve the existing index's account of the
Haskell metadata guide's link adaptation when refreshing it. Never publish
sensitive material.

Use relative links within the repository. Check link targets and fragments, and
update references when moving or renaming content. Verify links after refreshes.

## Code Review Rules

Independently assess documentation impact even when a PR changes only code.
Check accuracy against specifications, code and tests; look for stale omissions,
obsolete limitations, lost contracts, inconsistent overviews, misplaced details,
unnecessary files, broken links and incorrect timestamps. Distinguish actionable
errors from preferences.

Include a brief documentation impact statement in the PR description or review,
including why no documentation change was needed when applicable. No separate
report file is required.
