# Spec: Milestone 8: Releases

Kind: Spec
Map: none
Ref: none

Status: draft, waiting for John's approval.

`docs/vision.md` is the authority; this spec is rewritten in place when reality differs.

## Problem statement
Deploying RocketStocks means keeping the repo on the VM, checking out the right branch and building the image there.
Every build gets the same local name, so one branch's build silently replaces another's, and nothing says which version is running.
The image published on GitHub is still v1, because the rewrite removed the job that published it.

## Solution
Pushing a version tag makes a release on GitHub: a tested image in GitHub's container registry, and a release page with the compose file that runs it.
John pastes that file into a Portainer stack, sets the variables there, and upgrades or rolls back by changing the version.
The VM needs neither the repo nor a build.

## User stories
1. As the operator, I want to deploy a numbered release from Portainer, so that I know what is running and need no checkout.
2. As the operator, I want to go back to the version before, so that a bad release is quickly undone.
3. As the operator, I want to sign in to Schwab and run every documented step without the repo, so that removing it breaks nothing.
4. As the operator, I want to try unmerged work as a pre-release, so that a milestone can be checked on the VM before it reaches `main`.

## Implementation decisions

### Making a release
- A release is made by pushing a tag `vMAJOR.MINOR.PATCH`, and only from a commit on `main`; the first is `v2.0.0`.
  A merge to `main` publishes nothing by itself.
- A tag `vMAJOR.MINOR.PATCH-rc.N` makes a pre-release from any branch.
  Other tags, such as the archive tags already in the repo, make none.
- The job runs every CI gate on the tagged commit first. If one fails, nothing is published.
- A published version is never replaced: running the job again for a version that exists fails.
- Only the publishing job may write packages and releases. It uses the workflow's own token, so no new secret is stored.

### The image
- It is `ghcr.io/jwolf34/rocketstocks`, public as today, one image for every service, for `linux/amd64`.
- It is tagged with its version. `latest` moves to the newest full release and never to a pre-release, which also replaces the v1 image there now.
- It carries its version and commit as labels, and each service logs its version when it starts.
- It holds no secret and no vendor data.

### The release page
- It has generated notes and the compose file for that version, with the image named by version and no build step.
- That file comes from the repo's `docker-compose.yml` when the release is made, so there is one compose file to maintain. Local development keeps building from source.
- It needs nothing else from the repo. Variables keep the names in `.env.example`, which is attached too.

### Deploying
- The Portainer stack is named `rocketstocks-v2`, because the database volume carries that name; any other name starts with an empty database.
- The migrate step still runs before the services, as now.
- Upgrading is by hand: back up, stop ingest, bot and serve, change the version, deploy. Nothing updates itself, because a restart during the evening sweep can lose the night's chains.
- Rolling back is deploying the earlier version. When the newer one changed the schema, the backup is restored first; each release's notes say whether it did.
- Every operator step in `docs/operations.md` runs from the image: the Schwab sign-in for a machine with no browser and the selector calibration move into it.
- `docs/operations.md` describes this way of deploying, moving the present stack over with its data, upgrading and rolling back; building on the VM is no longer described.

## Testing decisions
- The seam is the published release. The job starts the database and the migrate step from the release's own compose file and the image it just built, before publishing, as CI's compose smoke does today.
- A pre-release is made while building, then pulled without signing in and started, to prove the whole path.
- The rules for which tags publish, which move `latest` and which are refused have direct tests or a recorded run of each.
- The sign-in tool keeps its present behaviour, tested up to the point where Schwab answers.
- Existing gates stay green: ruff, mypy, import-linter, the clock and plan-citation gates, and the migration drift check.

## Out of scope
Deploying automatically, or from GitHub to the VM; other registries; other processor types; signed images; Kubernetes; running more than one copy; backups on a schedule.

## Done
- `v2.0.0` is released from `main`, and portainer runs it from a Portainer stack with its existing data and no repo.
- John has signed in to Schwab from that stack.
- One later release has been deployed by changing the version, and a rollback has been rehearsed.
- CI is green, and the kill test runs over what shipped.
