# NEXUS data and decision lifecycle

```mermaid
flowchart LR
  S[Versioned synthetic sources] --> Q[Contracts and quarantine]
  Q --> G[Point-in-time dbt Gold]
  G --> F[Probabilistic forecast]
  F --> O[Constrained optimizer]
  O --> A[Human review and exact approval]
  A --> E[Idempotent mock execution]
  E --> B[Simulated outcome and monitoring]
  B --> S
```

1. **Source validation.** CSV and JSONL fixtures carry declared identities and checksums. Validation quarantines invalid or duplicate records. Point-in-time transforms use information available at the decision cutoff.
2. **Forecast and plan.** The application can verify a frozen seasonal model or build a fresh seasonal forecast from validated tables. Both feed constrained replenishment planning with an independent feasibility check.
3. **Human control.** The server checks role, location, expiry, the current plan, and the exact recommendation before approval. A different identity must approve the recommendation. Execution writes a mock order and returns it on retry.
4. **Feedback.** Simulated outcomes, audit events, and a local incident journal survive restart. The connected mode can invalidate stale advice and queue replanning. The learning experiment remains separate and does not automatically promote a model.

Follow the [application guide](../portfolio/CONNECTED_RUNTIME.md) to run the workflow. The [case study](../portfolio/CASE_STUDY.md) and [security boundaries](../portfolio/SECURITY.md) explain the implementation.
