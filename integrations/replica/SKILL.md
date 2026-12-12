---
name: replica
description: Check a sequential Valkey 8.1.13 Streams workflow offline from exact required and forbidden effects. Use for supported queue retry and acknowledgment tests.
---

Read the workflow contract in the Replica guide. Use only synthetic values. Choose
a declared loss point, using either when commit status is unknown. Include exact
entries, pending owners and delivery counts, and the group cursor.

Run `replica check -` with the JSON workflow on stdin or call `replica_check`
over MCP. Require both the JSON verdict and the expected CLI status. A pass
exits 0, a failure 1, and unsupported 2. Treat missing output, invalid evidence
or any unresolved branch as unsupported. Escalate unresolved behavior to a
permitted disposable reference. Never retry live writes automatically.

Report the target, evidence date, verdict, material branch and effect mismatch.
Keep private workflows, identifiers, credentials and traces out of shared reports.
The finite benchmark bound does not transfer to a new client.
