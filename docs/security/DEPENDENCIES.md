# Dependency audit

The dependency graph is pinned in `uv.lock`. Check it for known advisories with:

```sh
uv audit --locked --system-certs
```

The optional MLflow integration uses the Python SDK with a generated local SQLite database. It validates the tracking location before use. The default workflow runs without a model provider API.

See the [application security guide](../portfolio/SECURITY.md) for deployment requirements.
