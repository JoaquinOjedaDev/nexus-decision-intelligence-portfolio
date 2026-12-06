# Local infrastructure

The local application runs with DuckDB and SQLite. The Compose profiles provide PostgreSQL, Redpanda, and optional monitoring for service integration tests.

```sh
docker compose -f infra/compose.yaml config --quiet
docker compose -f infra/compose.yaml --profile ops up -d --wait
docker compose -f infra/compose.yaml --profile ops ps
```

Add `--profile observability` to start the monitoring services. To stop the stack while preserving volumes:

```sh
docker compose -f infra/compose.yaml --profile ops --profile observability down
```

See the [service image guide](flagship/README.md) for the isolated container build.
