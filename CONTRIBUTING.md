# Contributing to SceneExtractor

Thank you for your interest in contributing! This guide will help you get started.

---

## Table of Contents

- [Getting Started](#getting-started)
- [Development Workflow](#development-workflow)
- [Coding Standards](#coding-standards)
- [Commit Messages](#commit-messages)
- [Pull Requests](#pull-requests)
- [Reporting Issues](#reporting-issues)

---

## Getting Started

1. **Fork** the repository on GitHub.
2. **Clone** your fork locally:
   ```bash
   git clone https://github.com/<your-username>/scenextractor.git
   cd scenextractor
   ```
3. **Set up** the development environment — follow the [Setup Guide](SETUP.md).
4. **Create a branch** for your work:
   ```bash
   git checkout -b feat/your-feature-name
   ```

---

## Development Workflow

1. Make sure the project runs locally before starting any changes.
2. Write your code and add tests where applicable.
3. Verify everything works end-to-end:
   - Upload a video, wait for processing, and search.
   - Check that existing functionality is unaffected.
4. Commit your changes and push to your fork.
5. Open a pull request against `main`.

---

## Coding Standards

### Go (Orchestrator)

- Follow standard Go conventions (`gofmt`, `go vet`).
- Keep packages small and focused.
- Use meaningful variable and function names.
- Add comments for exported functions.

### Python (Worker & Search API)

- Follow [PEP 8](https://peps.python.org/pep-0008/).
- Use type hints where possible.
- Keep functions short and focused.
- Use descriptive variable names.

### TypeScript / React (Frontend)

- Follow the project's ESLint configuration.
- Use functional components with hooks.
- Keep components small and reusable.
- Use TypeScript types — avoid `any`.

### General

- No hardcoded secrets or credentials.
- Keep dependencies minimal — justify new additions.
- Write self-documenting code; add comments only for non-obvious logic.

---

## Commit Messages

Follow [Conventional Commits](https://www.conventionalcommits.org/):

```
<type>(<scope>): <short description>

[optional body]
```

**Types:** `feat`, `fix`, `docs`, `style`, `refactor`, `test`, `chore`

**Examples:**

```
feat(worker): add speaker diarization support
fix(frontend): resolve clip download timeout
docs: update setup guide for Linux
chore: bump Go to 1.23
```

---

## Pull Requests

1. **One PR per feature or fix.** Keep changes focused.
2. **Fill out the PR template** (title, description, what changed, how to test).
3. **Link related issues** using `Closes #123` or `Fixes #456`.
4. **Ensure CI passes** before requesting review.
5. **Be responsive** to review feedback.

### PR Checklist

- [ ] Code follows the project's coding standards
- [ ] Changes have been tested locally (end-to-end)
- [ ] No secrets or credentials are committed
- [ ] Documentation is updated if behavior changes
- [ ] Commit messages follow Conventional Commits

---

## Reporting Issues

Found a bug or have a feature idea? [Open an issue](https://github.com/gauravghodinde/scenextractor/issues/new) with:

- **Bug reports:** Steps to reproduce, expected vs. actual behavior, logs/screenshots.
- **Feature requests:** Clear description of the desired behavior and motivation.

---

## Code of Conduct

Be respectful, constructive, and inclusive. We follow the [Contributor Covenant](https://www.contributor-covenant.org/version/2/1/code_of_conduct/).

---

Thank you for helping make SceneExtractor better! 🎬
