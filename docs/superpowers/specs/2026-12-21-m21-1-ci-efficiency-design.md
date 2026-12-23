# M21.1: CI efficiency

Preserve all offline checks. The implementation PR tests its prospective merge. Record the GitHub
merge SHA in the run name because GitHub indexes PR runs by contributor SHA. A push can reuse the
latest successful PR result only if the tree and both parents match. A squash, a rebase or an
unavailable comparison runs all checks. Do not download or execute PR artifacts on main.

A release PR needs a successful push at its exact base. Accept only a root changelog change or a
stable workspace version increase with matching lockfile entries, path dependency pins and example
pins. Do not trust a branch prefix. A manual run always tests everything. Nightly checks are
opt-in to avoid repeating unchanged searches on idle days.

Build Pages and release archives on main from the actual commit. Do not deploy or open release PRs from scheduled runs. Keep publication behind a verified commit, a merged release PR and the existing environment controls.

Use timings from completed Actions jobs. Compare test build profiles on small, fixed inputs. Partition tests for earlier ordinary feedback without dropping any binaries, feature combinations or schedules. Exercise changed sources, stale evidence, failed runs, version updates and the changelog-only case before merging. Measure end-to-end latency on GitHub rather than extrapolating local timings.
