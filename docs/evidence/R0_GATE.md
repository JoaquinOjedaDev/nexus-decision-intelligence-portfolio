# Foundation verification

```sh
uv run --locked nexus r0 verify
```

The command checks schema examples, required project files, local storage, and dbt behavior on synthetic data. The optional `--with-compose` check uses Docker. Use [connected verification](../portfolio/CONNECTED_RUNTIME.md#verify) for forecasting, planning, and order workflow checks.
