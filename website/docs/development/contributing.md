---
sidebar_position: 3
---

# Contributing

## Getting started

1. Fork the repository
2. Create a feature branch from `main`
3. Make your changes
4. Open a pull request

## Code quality checks

Before submitting a PR, make sure all checks pass:

```bash
# run tests
cargo test --all-features

# lint
cargo clippy --all-features -- -D warnings

# format check
cargo fmt --all -- --check
```

## Commit messages

This project uses [Conventional Commits](https://www.conventionalcommits.org/) for automated releases via release-please:

```
feat: add new upstream health check strategy
fix: handle TCP socket timeout correctly
docs: update configuration reference
refactor: simplify demultiplexer round-robin logic
```

## Pull request guidelines

- Keep PRs focused on a single concern
- Include tests for new functionality
- Update documentation if behavior changes
- Ensure CI passes before requesting review

## Code style

- Follow standard Rust conventions (`cargo fmt`)
- Keep functions short and focused
- Use descriptive variable names
- Add comments only where the logic isn't self-evident
