# NEXUS replenishment planning case study

NEXUS evaluates which replenishment orders to approve when demand is uncertain, budgets are limited, and suppliers can be delayed. It connects validated source data to forecasting, optimization, approval, and recorded outcomes.

## Data engineering

Synthetic CSV and JSONL inputs model batch records and inventory events. Pydantic contracts reject invalid inputs, quarantine preserves rejected evidence, and dbt builds point-in-time Gold tables in DuckDB. Point-in-time joins matter because information learned after a forecast cutoff must not leak into training or evaluation. Event-stream and durable-orchestration experiments live in separate, gated service lanes.

## Data science and machine learning

The repository evaluates probabilistic forecasts using rolling temporal windows and mature labels. The frozen R3B experiment retained the seasonal baseline because the LightGBM challenger missed the promotion criteria. The optimizer uses forecast ranges to evaluate the plan under uncertain demand.

The application verifies pinned forecast artifacts before computing recommendations. The frozen R3B experiment and the fresh R2 ingestion and dbt checks use separate data and lineage records.

## Decision science

OR-Tools CP-SAT computes replenishment quantities under budget, supplier, pack-size, and inventory constraints. An independent feasibility check validates the result. Normal demand, demand surge, and supplier delay scenarios compare modeled costs and fill rates against a heuristic policy. The workflow blocks unsupported or infeasible results.

## ML engineering and product engineering

FastAPI serves the planning workspace. SQLite stores recommendations, approval events, an execution outbox, unique mock orders, and outcomes. The API enforces role permissions and binds each approval to the exact recommendation. Repeated execution requests return the existing mock order.

## AI engineering boundary

The evidence assistant retrieves excerpts from project documents with citations. An optional local model selects a read-only tool and can cite fictional supplier or approval documents. The server supplies quantities from verified evidence, checks access and recommendation freshness, and rejects unsupported requests. Approval and execution require an authorized operator.

## Deployment scope

The single-host workflow uses synthetic data and mock orders. See the [connected runtime guide](CONNECTED_RUNTIME.md) for operation and [security boundaries](SECURITY.md) for deployment requirements.
