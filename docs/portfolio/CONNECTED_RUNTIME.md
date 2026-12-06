# Run and verify NEXUS

The connected application validates the included synthetic inventory and sales data, then builds a 14-day seasonal forecast and a constrained replenishment plan.

## Setup

Use Python 3.12 or 3.13 and uv. From the repository root:

```sh
uv sync --locked --group portfolio --group dev
uv run --locked --group portfolio nexus portfolio prepare-runtime
uv run --locked --group portfolio nexus portfolio serve-runtime
```

Open the address printed by the server. State lives in `artifacts/portfolio-runtime/` by default and persists across restarts. Use matching `--state-dir` values for preparation and startup. Choose a new directory when building from changed inputs.

## Review an order

1. Open a recommendation in the planner view and inspect the demand range, available inventory, and supplier terms.
2. Switch to the approver to approve the recommendation and request a mock order.
3. Record the outcome when available and use the auditor view to inspect approval, execution, and receipt.

Repeated execution requests return the original order. A material source change invalidates pending recommendations and queues replanning. The local evidence assistant can explain stored information. [Evidence assistant](LOCAL_COPILOT_TOOLS.md)

## Verify

```sh
uv run --locked --group portfolio nexus portfolio verify-runtime
```

The connected verification builds data and planning artifacts, checks approval and expiration rules, verifies execution after restart, and records the results in an isolated directory. The separate `verify` command tests the frozen application path. See the [case study](CASE_STUDY.md) and [deployment requirements](SECURITY.md).
