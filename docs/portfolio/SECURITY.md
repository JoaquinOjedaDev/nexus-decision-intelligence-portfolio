# Application security

The local application listens on loopback. Its planner, approver, and auditor accounts are fixture identities for synthetic data and mock orders. Keep the fixture login inside the local workspace.

The server validates signed session tokens against persisted sessions and applies role and location permissions. Mutation requests require a separate CSRF token. Each approval belongs to one recommendation and has a bounded lifetime. An independent actor must approve and the auditor has read-only access.

The execution outbox and unique order records preserve the original mock order on retry. The audit chain records recommendations, approvals, execution, and outcomes. The app keeps its signing key and generated state in local storage.

A remote deployment needs verified user identities, tenant and location authorization, secure session handling, managed secrets, and durable storage. Production execution needs a downstream idempotency contract and backup and restore tests. The public planning page reads recorded results.

See the [threat model](../security/threat-model.md) and [security policy](../../SECURITY.md).
