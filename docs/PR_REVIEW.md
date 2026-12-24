# PR review and merge process

How a pull request gets from "open" to "merged" in `indyjonesnl/kubernetes-rs`.
Every PR lands through this loop; nothing is pushed to `main` directly.

The loop is built to survive a reset (machine shutdown, lost session, new
agent). **GitHub is the only source of truth for review state**: every review is
recorded as a PR comment, so any session can rebuild a PR's state from the PR
itself. Nothing that matters lives only in a ChatGPT thread, an MCP job list or a
conversation. (The reviewer's thread is still useful as optional context for a
re-review, and stays in the session; it is never a record.)

The scripts need `bash`, `gh` (authenticated), `jq`, `grep` and `sed`. They use
the REST API, never GraphQL (`gh pr view` times out on this repo). An API error
or rate limit makes the script fail (`set -e`): re-run it; never treat a failed
or partial read as "no checks, no reviews".

Start any session with:

```bash
bash scripts/pr-review-state.sh <pr> [<pr> ...]
```

It reads the PR, its CI and its recorded reviews, and prints the next step.

## Roles

- **Coordinator**: picks the PR, requests reviews, posts them as comments,
  decides, merges. One at a time per PR.
- **Delegate** (optional, one per PR): rebases and fixes findings in its own
  worktree and pushes. A delegate never requests the review, never merges and
  never closes a PR.
- **Reviewer**: ChatGPT, reached through the `pr-reviewer` MCP
  (`request_review`, `get_review`). Port-fidelity review against upstream
  Kubernetes release-1.35.

## The loop

Work the oldest PR first. Do not wait: while a review or CI runs on one PR,
move to the next, and come back when it finishes. Many PRs can be in flight.

1. **Check the PR's state** with `scripts/pr-review-state.sh <pr>`.
   - A PR whose base is not `main` is stacked: merge its parent first. The
     parent lands as a merge commit, so the child's commits keep their SHAs and
     GitHub retargets it to `main` (the repo deletes merged branches); no
     rebase is needed unless `main` moved under it. Find the stack by following
     `base` to the parent's `head`
     (`gh api repos/indyjonesnl/kubernetes-rs/pulls/<n> --jq .base.ref`).
   - A branch can also hold a parent's commits while claiming base `main`
     (#5180 contained #5105's and #5074's commits). Compare `git log
     origin/main..<branch>` before assuming a PR is independent.
2. **Rebase if it cannot merge cleanly.** Check first, it is free:
   `git merge-tree --write-tree --name-only origin/main origin/<branch>`
   (a `CONFLICT` line names the files). Resolve in a worktree, keep both sides
   of adjacent additions, re-run `cargo fmt --all -- --check` and
   `cargo clippy` on the crates touched plus the PR's own tests, then
   `git push --force-with-lease origin HEAD:<branch>`.
   A branch far behind `main` (hundreds of commits) is rebased even when it
   merges cleanly, so CI runs against current `main`.
3. **Request the review** only after the rebase commit is pushed and CI is not
   known-red on that head. Use `mcp__pr-reviewer__request_review` with the
   notes in "Review request" below. It returns a `job_id` at once; reviews take
   2 to 20 minutes. Do not wait: go to the next PR.
4. **Record the review as a PR comment** the moment `get_review` returns it,
   using `scripts/pr-review-comment.sh` (see below). Do this before acting on
   the review, so the review survives a reset mid-fix.
5. **Act on the verdict.**
   - `NOT MERGEABLE`: go to "Fixing findings".
   - `MERGEABLE`: go to "Merge gate".
6. **Re-review after every push.** Post a follow-up in the same ChatGPT thread
   (`thread_url` from the previous `get_review` result, or from
   `list_reviews` for the PR), so the reviewer keeps its context. After a reset
   the thread URL is not on GitHub (see "Never link the ChatGPT thread"); start
   a new thread and say which findings were fixed. Record that review as a new
   comment too. Repeat until the reviewer says `MERGEABLE`.

## Review request

`request_review` takes the PR URL and free-text `notes`. Always ask for an
explicit verdict line and give the upstream reference, for example:

> Port-fidelity review against upstream Kubernetes release-1.35 (<area>). Reply
> with an explicit verdict line, "MERGEABLE" or "NOT MERGEABLE", followed by
> numbered findings (file:line, problem, fix).

For a re-review pass `thread_url` and say what changed and which head you
pushed. A review applies to one head: it names the head sha it reviewed. If the
PR moves, the review is stale.

## Every review becomes a PR comment

```bash
# <review-body-file> holds the reviewer's text exactly as returned
bash scripts/pr-review-comment.sh <pr> <reviewed-head-sha-40-hex> \
     <MERGEABLE|NOT_MERGEABLE> <job-id> <review-body-file>
```

The comment starts with a marker that `pr-review-state.sh` parses:

```text
<!-- pr-review:v1 head=<40 lowercase hex> verdict=<MERGEABLE|NOT_MERGEABLE> job=<12 lowercase hex> -->
```

`pr-review-state.sh` only trusts a marker that matches this format exactly and
was posted by the trusted account (`PR_REVIEW_TRUSTED_LOGIN`, default
`indyjonesnl`). The repository is public, so a marker in anyone else's comment,
is ignored. The latest marker comment from the trusted account is authoritative:
if it is malformed or has an unknown verdict the PR shows "INVALID latest review
record" and needs a new review; the script never falls back to an older valid
marker. Only a validated `MERGEABLE` marker for the current head counts.

Exit status: 0 only when every PR given is READY TO MERGE. A merged or closed PR
is not (there is nothing left to merge), so it gives 1, like any PR that is not
ready. A usage error gives 2. A failed GitHub API call aborts the script with a
non-zero status. `scripts/tests/test-pr-review.sh` covers both scripts with a
mocked `gh`.

followed by a one-line summary and the full review in a collapsed block. Rules:

- Post **every** review and re-review, including `MERGEABLE` ones.
- Paste the review verbatim. Put your own reasoning (a finding you disproved,
  a decision to defer) in a separate, ordinary comment, not inside the record.
- Use the head sha the reviewer reviewed, not the current PR head. If they
  differ, the script still posts it, marked stale.
- **Never link the ChatGPT thread** (see below).
- If a review fails or is lost, request it again. A missing comment means "no
  review", whatever the MCP job list says.
- The script refuses a closed or merged PR (no review records on finished PRs).
- A review body is posted to a public repository. Check it for credentials,
  tokens and private URLs first; the script only guards the ChatGPT domain.

## Never link the ChatGPT thread

This repository is public. A ChatGPT thread or project URL
(`chatgpt.com/g/...`, `chatgpt.com/c/...`, any `chatgpt.com` URL, any case, with
or without `www`) belongs to the owner's private
account and must not appear in a PR comment, PR body, commit message, doc or
issue. `scripts/pr-review-comment.sh` strips the reviewer's `utm_source=chatgpt.com`
tracking parameter, then refuses a body that still mentions the domain, and never
writes the thread itself, so use the script rather than `gh pr comment`.
`thread_url` is only an argument to `request_review`; keep it in the session.
GitHub edit history keeps old comment text, so a URL that slips through is
removed by deleting the comment and re-posting it, not by editing it. The same
goes for the reviewer's own text: strip any such link before posting.

## Fixing findings

The reviewer can be wrong, and agreeing blindly is a failure too.

1. **Verify each finding against upstream** (`../kubernetes`, release-1.35)
   before changing code: read the cited file and symbol and its tests. Example:
   a review said Kubernetes 1.35 vendors konnectivity-client `v0.31.2`; the
   PR said `v0.33.0`; `go.mod:220` confirmed the reviewer.
2. Fix what holds up by folding the fix into the PR's single commit
   (`git commit --amend`, or `git rebase -i` for a larger PR that is meant to
   be one commit) and `git push --force-with-lease origin HEAD:<branch>`. A PR
   always holds exactly one commit, so merging it is one merge commit joining
   one PR commit. The review comments stay on the PR, and each review is
   recorded against the head it saw, so a force-push never loses them. Where a
   finding is wrong, say so in a PR comment with the evidence instead of
   changing code.
3. Port the whole mechanism, not the cited line (see "Upstream-first" in
   `CLAUDE.md`): the review often points at one symptom of a larger gap.
4. Prove it locally (below), push, then re-request the review (step 6).

## Prove locally, CI last

Build and test locally before every push; CI is the final proof on the exact
head, never the place to iterate (`CLAUDE.md`, "Build & Development Commands").

- One shared cargo target dir for every agent and worktree
  (`CARGO_TARGET_DIR`, `CARGO_INCREMENTAL=1`, no local sccache). Never create
  per-task target dirs. Builds from many worktrees serialise on cargo's lock;
  that is expected. Do not kill another agent's cargo process or delete the
  target dir.
- `cargo fmt --all -- --check`, `cargo clippy -p <crates> --all-targets -- -D
  warnings`, and the tests of the code the PR touches.

## Commit identity

Every commit, author and committer, is
`Indy Jones <2567378+indyjonesnl@users.noreply.github.com>`. Set
`GIT_AUTHOR_NAME`, `GIT_AUTHOR_EMAIL`, `GIT_COMMITTER_NAME` and
`GIT_COMMITTER_EMAIL` for every rebase, commit and cherry-pick, and audit before
pushing: `git log origin/main..HEAD --format='%h %an <%ae> | %cn <%ce>'`. Rebase
and cherry-pick rewrite the committer from local config, so set the variables
before them, not after.

## Merge gate

Merge only when **all** of these hold, on the same head sha:

1. The latest recorded review comment says `MERGEABLE` and names the PR's
   current head (`pr-review-state.sh` shows `review: MERGEABLE, current`).
2. Every CI check run on that head (all pages) and the combined commit status is
   green. Pending, failed, errored or missing counts as not ready. Required:
   `Verify formatting with cargo fmt`, `cargo clippy`, `cargo nextest`.
3. The base is `main` and `mergeable_state` is exactly `clean`. `unstable` is
   usually the moment the last check finishes: wait and re-run, do not merge.
4. Any non-blocking findings the reviewer left are handled (fixed, or answered
   in a comment, or tracked).

Then merge with a merge commit (not a squash and not a rebase), pinned to the
head so nothing newer can slip in:

```bash
gh pr merge <pr> --repo indyjonesnl/kubernetes-rs --merge --match-head-commit <full-head-sha>
```

The PR carries a single commit (see "Fixing findings"), so `main` gets that commit
plus one merge commit. Keeping the PR commit's SHA is what lets a stacked child
merge without a rebase.

A `MERGEABLE` verdict on an older head, or with CI red or pending, is not a
verdict to merge on. The reviewer approving does not replace CI.

## Resuming after a reset

1. `bash scripts/pr-review-state.sh <pr> ...` for the PRs in flight. It prints
   each PR's head, CI, latest recorded review and next step.
2. Open worktrees survive a reset (`git worktree list`). An old worktree may
   hold unpushed work: check `git status` and compare `HEAD` with
   `origin/<branch>` before reusing or removing it. The PR branch on GitHub is
   the truth; local work that was never pushed is the only thing a reset can
   lose.
3. In-flight ChatGPT reviews are lost. A PR with no comment for its current
   head needs a fresh review.
4. Stacks and queue order are derived from GitHub (`base` and `head` refs), not
   remembered.

## Parallelism

- Delegates work in their own worktrees (`git worktree add -B <branch>
  <dir> origin/<branch>`). Verify an existing worktree for that branch is clean
  and at the origin head before reusing it; otherwise it holds somebody's work.
- A delegate's brief must carry the rules above: upstream-first, prove
  locally, shared target dir, commit identity, never merge, never request the
  review. A delegate only knows its brief.
- Delegates rebase and fix; the coordinator reviews and merges.
- Ordering constraints beat age: merge a parent before its children, and merge
  a PR that others duplicate before rebasing those others, so the duplicated
  commits drop out instead of conflicting.

## Pitfalls seen

- `gh pr view` uses GraphQL, which times out intermittently on this repo. Use
  REST (`gh api repos/.../pulls/<n>`); `pr-review-state.sh` does.
- `mergeable_state` is `unknown` right after `main` moves; GitHub computes it
  lazily. Re-read it; do not treat it as a failure.
- `pkill -f <pattern>` matches the shell that runs it. Do not use it with a
  pattern that appears in your own command line.
- Follow-up work found during a review goes in the task queue the same turn,
  never only in a PR body or comment (`CLAUDE.local.md`, "Follow-ups go in the
  task queue").
