# ConventDB

Implementations are organized by language:

- [Haskell](haskell/) — proof-of-concept implementation.

## Running Haskell CI

The six GHC build/test jobs and the separate Haskell style job run automatically
on pull requests and pushes to `master`.
For a development branch without a PR, select **Actions → Haskell → Run workflow**
and choose the branch, or use the ChatGPT GitHub connector as follows.

1. Resolve the development branch head with `fetch_commit`. The commit must
   include the workflow with the `ci-run/**` push filter.
2. Use `create_branch` to point `ci-run/<topic>` at that SHA. For later
   commits, fast-forward the same CI branch with `update_ref`, supplying its
   previous head as `expected_sha` and leaving `force` off. After a rebase,
   use a fresh CI branch name if a fast-forward is impossible.
3. Look up the commit with `fetch_commit_workflow_runs` and `event: push`.
   Inspect the Haskell run with `fetch_workflow_run_jobs` and
   `fetch_workflow_job_logs`. Moving a ref to its existing SHA does not
   start another run. Use `rerun_workflow_job` to retry an individual job.

Keep development commits on the original branch. The CI branch is only a
pointer to the commit to test. Open the PR from the original branch to
avoid running both push and PR jobs on each update.
