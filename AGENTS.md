# AGENTS.md

Read [README.md](README.md) first, its Development section above all.

Human-first approach: code readability, easy to maintain in the future.

- Never `git commit`, `git push` or open a pull request without being asked: the developers commit and push their
  own work, after they have reviewed the changes.
- Never run commands that change remote state (`gh`, pipelines, ...) without explicit approval.
- Never add a dependency without asking for approval.
- Never introduce a breaking change of the public API without asking for approval; when one is approved, it goes to
  [CHANGELOG.md](CHANGELOG.md).
- No `[Unreleased]` in [CHANGELOG.md](CHANGELOG.md): a change goes under the version that releases it, by number and
  date (a new one once the last is released), and that number is the `version` of both crates and of the dependency
  on the crate of the macros (`scripts/release.sh` checks them).
- Keep it generic: nothing of a particular company, server or deployment (names, hosts, tokens) in the code, the
  examples or the docs.
- A change of what is sent to a server or read from it is checked against live servers: `make live-test` passes, and
  `tests/live.rs` covers the change. `make test`, `make clippy` and `make fmt-check` pass before a change is ready.
- Comments only where the code cannot tell the intent itself.
- No copyright header in the files of this repository.
