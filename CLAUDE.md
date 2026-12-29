# CLAUDE.md

@AGENTS.md

## Claude Code Quick Verification

Read [AGENTS.md](AGENTS.md) first (imported above). It is the single source of truth for TickForge v0.3.0 bootstrap, repo map, invariants, recipes, and exit codes (`0/1/2/3/4`).

Always run before finishing changes:

```bash
cargo fmt --all -- --check && cargo test -p tickforge-core && cargo clippy --workspace --all-targets -- -D warnings
.venv/bin/ruff check python tests examples && .venv/bin/pytest
TICKFORGE_OUTPUT=json .venv/bin/tickforge doctor --json
```

For parity checks, treat exit code `3` (`PARITY_FAILED`) as a hard blocker and inspect with `tickforge inspect --json`. Keep `skills/` and `python/tickforge/bundled_skills/` byte-identical.
