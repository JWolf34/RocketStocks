# Issue tracker: GitHub

This is the repo's full tracker Profile; it has no `Profile:` line, so read it as written.
It follows the shared tracker contract (Sets, Tickets, status, Frontier) and adds this repo's milestone conventions.

## System

Sets live as GitHub issues in `JWolf34/RocketStocks`, driven by the `gh` CLI.
`gh` infers the repository from `git remote -v` inside a clone.
In the commands below, `<owner>/<repo>` is `JWolf34/RocketStocks`, and a database id is the value of `gh api repos/<owner>/<repo>/issues/<n> --jq .id`, not the `#number` or `node_id`.
Write multi-line bodies to a file and pass `--body-file <file>`, which keeps Markdown intact across shells.

## Defaults

- Base branch: `feat/v2-rewrite`, not `main`; `main` stays John's.
- Milestone work: each milestone has an integration branch `m<N>/<slug>` off `feat/v2-rewrite`, and Build Tickets branch off and merge into it.
- Ticket branches: `m<N>/<n>-<slug>`, one pull request each into the integration branch.
- Merging: John merges Ticket pull requests unless the milestone issue records that he granted merge authority for that integration branch; the integration branch's pull request into `feat/v2-rewrite` is always John's to merge.
- IDs: a Ticket ID is `#3`, branch-safe `3`; a Spec ID is `#2`, branch-safe `2`.

## Definitions

- **Set**: one parent issue plus its sub-issues, which are its Tickets.
  The parent is exactly one of a Map or a Spec.
- **Parent kind**: the title states it.
  A milestone parent is titled `Milestone <N>: <name>` (for example #159) and is a Spec.
  Any other Spec is titled `Spec: <title>`, and a Map is titled `Map: <title>`.
- **Milestone Spec text**: the Spec itself is the repo file `docs/specs/NN-<slug>.md` (`NN` = the milestone number in `docs/vision.md`), the first commit on the integration branch.
  The milestone issue body links that file and holds the Ticket checklist, not the Spec text.
- **Parent status**: `open` while the parent issue is open, `done` once it is closed.
- **Spec from a Map**: the Spec's body cites the Map with `Map: #<n>`; it is its own issue with its own sub-issues.
- **Ticket Kind**: a Map's Tickets carry `kind:research`, `kind:decision`, or `kind:task`; a Ticket without one is worked as a decision.
  Build Tickets have no Kind.
  Older Maps keep their `wayfinder:map` and `wayfinder:<type>` labels, because Sets are not migrated: read `wayfinder:research` as research, `wayfinder:task` as task, and `wayfinder:grilling` and `wayfinder:prototype` as decision.
- **Operator Tickets**: steps only John can run (redeploys, Schwab sign-in, rehearsals on the deploy box) carry the `operator` label and are never claimed by an agent.
- **Assets**: a short findings file goes into the resolution comment.
  Anything larger, such as a prototype, is committed under `.scratch/<set-slug>/research/` or `.scratch/<set-slug>/prototypes/` on a branch named after the Ticket and linked from the comment by branch and path.
- **Status**:
  - `open`: the issue is open and unassigned.
  - `claimed`: the issue is assigned.
  - `PR ready`: an open pull request references the Ticket with `Closes #n`; this wins over `claimed`.
  - `done`: the issue is closed.
- **Done**: a Decision Ticket is done when its answer is recorded in a comment and the issue is closed.
  A Build Ticket is done when its pull request is merged.
  `Closes #n` closes an issue on merge only when the pull request targets the default branch (`main`), so a Build Ticket merged into an integration branch is closed with Resolve.
- **Unblocked**: a Ticket is unblocked when every Ticket that blocks it is done.
- **Frontier**: the open, unblocked, unclaimed Tickets of a Set, excluding `operator` Tickets; first in the parent's checklist order wins.

## Operations

- **Publish a parent**: `gh issue create --title "<title>" --body-file <file>`, with the title prefix from Parent kind.
  A milestone issue's body links `docs/specs/NN-<slug>.md` on the integration branch, names the integration and ticket branches, and holds `## Operator` and `## Build` checklists of its Tickets.
- **Create a Ticket**: write the body file starting with `Part of #<parent>`, then `gh issue create --title "..." --body-file <file>`.
  In a Map, add `--label kind:<kind>`, creating the three labels once with `gh label create kind:<kind> --force`; for an operator step, add `--label operator`.
  Link it as a sub-issue: `gh api --method POST repos/<owner>/<repo>/issues/<parent>/sub_issues -F sub_issue_id=<ticket-db-id>`.
  Add it to the parent's checklist (see Append a pointer for editing the parent body).
- **Read a Ticket**: `gh issue view <n> --comments --json number,title,body,state,labels,assignees,comments`, plus its blockers (below).
- **List open Tickets of a Set**: `gh api --paginate repos/<owner>/<repo>/issues/<parent>/sub_issues --jq '[.[] | select(.state=="open") | {number, title, labels: [.labels[].name], assignees: [.assignees[].login]}]'`.
- **Express and read blocking edges**: GitHub's native issue dependencies.
  Add: `gh api --method POST repos/<owner>/<repo>/issues/<ticket>/dependencies/blocked_by -F issue_id=<blocker-db-id>`.
  Read: `gh api repos/<owner>/<repo>/issues/<ticket>/dependencies/blocked_by --jq '[.[] | {number, state}]'`; the Ticket is unblocked when every entry is closed.
  Also note blockers in the parent checklist as `(blocked by #<n>)`, so the milestone issue reads on its own.
- **Claim a Ticket**: `gh issue edit <n> --add-assignee @me`, as the session's first write.
- **Read and set status**: derive it from the Status mapping.
  Find a Build Ticket's pull request with `gh pr list --state all --search "Closes #<n>" --json number,url,state,baseRefName`.
- **Resolve or close a Ticket with an answer**: `gh issue comment <n> --body-file <file>`, then `gh issue close <n>`.
  For a Build Ticket merged into an integration branch, comment with the merged pull request and close it the same way.
- **Append a pointer to a Map's decisions**: `gh issue view <parent> --json body --jq .body > <file>`, add the gist and `#<n>` under `## Decisions so far` (or tick the Ticket's checklist line in a milestone issue), then `gh issue edit <parent> --body-file <file>`.
- **Close a parent**: `gh issue comment <parent> --body-file <file>` saying why the Set is finished (for a milestone, the integration pull request into `feat/v2-rewrite`), then `gh issue close <parent>`.
