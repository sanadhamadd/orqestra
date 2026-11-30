"""PostgreSQL persistence: the authoritative store for jobs, tasks and attempts.

``migrate`` owns the schema; ``jobs`` submits jobs transactionally and reads
jobs, tasks and derived job progress; ``lifecycle`` discovers and claims
tasks with a lease, starts, renews and completes attempts, cancels tasks
with a bounded grace period, and revokes attempts whose lease expired.
The worker runtime (``orqestra.worker.runtime``) runs them on a schedule.
"""

# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
