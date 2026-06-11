# Backend Architecture

High-level architecture of the Skeddy backend — a modern async FastAPI service
with layered separation (middleware → routers → services → ORM/cache), async
background tasks, and a self-hosted observability stack.

The diagram is authored in [D2](https://d2lang.com) (`architecture.d2`) and rendered
to SVG with the ELK layout engine — chosen over Mermaid because ELK lays out dense,
multi-container graphs without overlapping boxes or tangled edges.

![Skeddy backend architecture](architecture.svg)

### Regenerating the diagram

Edit `architecture.d2`, then re-render (do **not** hand-edit the SVG):

```bash
# brew install d2   # one-time
d2 --layout elk --theme 0 --pad 30 docs/architecture.d2 docs/architecture.svg
```

## Notes

- **Layering** — `Middleware → Routers (/api/v1) → Services → ORM/Redis`. Strict
  separation of concerns; routers stay thin, business logic lives in services.
- **Background work** — no Celery/external queue. Async tasks run under
  `task_supervisor` with retry/timeout handling, writing to the DB and dispatching
  email/push via the service layer.
- **Auth** — JWT access + refresh tokens with DB-backed refresh-token revocation;
  device pairing via verification codes.
- **Caching / Redis** — sessions, per-endpoint rate-limit counters (slowapi, with
  in-memory fallback when Redis is down), batch dedup TTL, device-token cache.
- **Infrastructure** (`docker-compose.yml`) — `app`, `db`, `redis`, `backup` on the
  `backend` network; the observability stack (`promtail` / `loki` / `grafana` /
  `alertmanager`) on the `logs` network, gated behind an `observability` profile
  (disabled locally).
- **Geo** — `cluster_service` uses H3 hex indexing for region clustering.
