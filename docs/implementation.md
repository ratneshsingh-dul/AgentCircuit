# AgentCircuit implementation and release gates

Target the complete report scope. Use these dependencies to order the work within the 12-day delivery window. Check each gate on the release candidate and record the environment and result. A skipped or failed required gate keeps the release open. Page numbers refer to the v2.1 corrected implementation report.

| Area | Report | Evidence required |
| --- | --- | --- |
| Runtime persistence | 6, 10–16, 45 | Real PostgreSQL migration plus transaction, idempotency, fencing, state hash, and tenant-isolation tests |
| Gateway and clients | 7–10 | Authenticated managed and guard-only APIs, OpenAI compatibility, bounded stream assembly, disconnect handling, client examples |
| Policy and broker | 17–20, 29 | Versioned rules and scanner, traceable decisions, sticky taint, tool schemas, SQL AST and least-privilege adapter, grant and approval binding, mock email |
| Isolated execution | 21–25 | Private authenticated runner, bounded protocol, single-use sandboxes, reaper, and resource and network isolation on a dedicated Linux runner |
| Spend and storage | 26–28 | Durable reservations and sweeper, Redis limits, encrypted blobs, corrupt/missing history behavior |
| Durable side effects | 29–32, 45 | Loop pause, durable effect identity, duplicate suppression, uncertain-effect reconciliation and stale-callback tests |
| Replay and console | 30–34, 40–42 | Effect-free recorded replay, exact checkpoint branching, event and state hash comparisons, sanitized side-by-side trace, golden invoice demo |
| Release and operations | 35–42, 45 | Threat review, synthetic defensive test cases, measured benchmarks, clean-clone runbook, deployment and restore checks |
| Report extensions | 19, 33, 43 | Separate integration and evaluation for Python ML, caching, shadow routing and MCP, using the report’s contracts |

## Delivery cadence

Plan six useful commits per day, for 72 across the delivery window. Each commit should implement a behavior, verify a requirement, or document a completed and reproducible workflow. Track progress against the gates above and count a gate only when its evidence is available.

Beyond the report baseline, keep improvements tied to measured gaps in the invoice demo, fault recovery, trace usability, or deployment. Record the gap and the verification alongside each improvement.

Use local services and free tooling. Purchases, paid model calls, and deployments that require billing need the owner's explicit approval. Exercise provider contracts with local inference or fixture servers while developing the free version.

## Dependency order

1. Land the authority model and the PostgreSQL migration gates.
2. Build the recorded managed action loop and guard-only provider path on those transactions.
3. Route effects through the broker with typed adapters, budget reservations and approval.
4. Validate recovery and isolate the runner before enabling live execution.
5. Finish replay, branching, the trace console and the golden demo.
6. Run the release gates and exercise the report’s extensions with separate acceptance checks.

The disposable fixture exercises the real persistence and policy paths. The local invoice integration tests verify inference, model provenance, and replay without a second call. The isolated runner requires its own Linux verification environment. Record the fixture, model, and environment alongside measurements.
