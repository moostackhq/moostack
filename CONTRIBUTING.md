# Contributing to Moostack

Moostack's direction and core code are driven by the maintainer. The best way to help is by reporting bugs, edge cases, and security issues, and by sharing real use cases.

## What helps most

### Security issues

Please **do not** report security vulnerabilities in public GitHub issues.

Report them privately through [GitHub Security Advisories](https://github.com/moostackhq/moostack/security/advisories/new) with:

- What the vulnerability is and its impact.
- Steps to reproduce or a proof of concept.
- The `mooctl` release/commit and server environment.

### Correctness issues

Open an issue if Moostack ever:

- Leaves a cluster in a broken or partial state after a failed or interrupted command.
- Drops traffic during a rolling deploy or node drain.
- Mishandles `deploy.yaml` overrides or secrets.
- Prints a misleading error message.

Include what you expected, what happened, a sanitized `deploy.yaml` if relevant, and the full output.

### Bugs

Open a [GitHub issue](https://github.com/moostackhq/moostack/issues) with:

- The `mooctl` release or commit and your local OS/architecture.
- Server OS, architecture, and RAM (e.g., Debian 13, amd64, 2 GB).
- The commands you ran, the full error output, and steps to reproduce.

### Usability issues and improvements

Open an issue if something felt confusing or harder than it needed to be: unclear error messages, surprising defaults, or anywhere you got stuck and had to guess. Share what you were trying to do and what tripped you up.

### Feature requests

Open an issue or discussion describing what you're trying to do and how you run your apps today. Understanding the problem matters more than proposing a specific flag or config syntax.

## Pull requests

- Open an issue before writing a pull request for anything bigger than a small fix. Large unsolicited PRs are unlikely to be merged.
- Include tests (`go test ./...`) with code changes.
- Contributions are licensed under the [Apache-2.0 License](LICENSE).
