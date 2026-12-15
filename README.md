# Skeddy Backend

Coordination backend for the Skeddy driver platform — pairs a user-facing mobile app with a device-side search app to discover, filter, and accept ride offers in real time.

## Architecture

This repository contains the pre-production Python rebuild. The original PHP service polled centrally. In this version, search runs on driver devices and the backend coordinates two Android clients.

1. Drivers set filters and start or stop a search in the [main app](https://github.com/TrembitaLogs/skeddy-mobile-main).
2. The [search app](https://github.com/TrembitaLogs/skeddy-mobile-search) applies filters on a dedicated device and reports ride offers to the backend.
3. The main app reads search status and ride history from the API.

[![Skeddy backend architecture](docs/architecture.svg)](docs/architecture.md)

[Architecture notes and diagram source](docs/architecture.md)

## Reliability and testing

The [task supervisor](app/utils/task_supervisor.py) restarts failed background tasks with increasing delays and reports failures to Sentry. Cancellation during shutdown stops retries. The [tests](tests/test_task_supervisor.py) cover both recovery and cancellation during a delay.

[CI](.github/workflows/ci.yml) checks types, formatting, dependencies and OpenAPI errors. The [pytest configuration](pyproject.toml) enforces at least 85% coverage of the application package.

## Stack

FastAPI · PostgreSQL · Redis · SQLAlchemy 2.0 (async) · Alembic · Firebase Cloud Messaging · Google Play Billing · Sentry · Docker · GitHub Actions

## Status

Source published for transparency. Closed to external contributions.

## License

Proprietary. All rights reserved. See [LICENSE](LICENSE).
