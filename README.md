# Compensatable cross-service reservations

`acquire(ticket, participants)` requests one durable reservation at each independent HTTP pool in order. All confirmed reservations yield `committed`. A participant’s explicit capacity rejection triggers reverse-order release of the earlier confirmed reservations. When each release is confirmed, the result is `compensated`. A missing or unexpected response is `unknown`, with the attempted action results available for reconciliation. If an acquisition result is unknown, the coordinator leaves earlier confirmed holds in place.

Participants persist capacity and tickets in separate SQLite files. Each HTTP reservation key is idempotent within its pool. Use trusted loopback services. The legacy module-level `acquire` function runs synchronously and holds no durable progress of its own: run it with a fresh unique ticket and reconcile an `unknown` result explicitly before reuse. The `DurableCoordinator` below instead keeps enough progress to resume the same ticket after a controller restart. The pool manages reservations; it does not model starting work against a hold.

## Durable coordinator

`DurableCoordinator(path)` keeps workflow progress in the local file `path`, so a controller may exit after a request was sent and a later process can finish or withdraw it. `acquire(ticket, participants)` and `cancel(ticket)` return `committed`, `compensated`, or `unknown`. Managed requests use `PUT`/`DELETE /workflow-holds/<ticket>`; the old `/holds/<ticket>` entry keeps its own ticket namespace while both compete for the same real capacity.

Pools remember their first decision for a managed ticket: `204` or `409` is reused when the same request is retried, even after capacity changes; `410` means the ticket was withdrawn and may never take capacity again. Only a `204` release reply proves a withdrawal.

Resume the same ticket after any `unknown` result, and after restarting the controller while a workflow is still open. Continue with `acquire` to keep applying, or use `cancel` to stop and free the confirmed prefix. Do not invent a new ticket to continue an open workflow: a registered ticket is bound to one workflow and its participant list. Use a new ticket only for a genuinely new job, including one whose earlier ticket already reached `compensated`.

```python
from reservations import DurableCoordinator

participants = [
    ('compute', ('127.0.0.1', 7301)),
    ('network', ('127.0.0.1', 7302)),
    ('storage', ('127.0.0.1', 7303)),
]
print(DurableCoordinator('coordinator.db').acquire('job-a', participants))
# committed, compensated, or unknown

# After any unknown result, a new process resumes the same registered ticket
# with the identical participant list. To keep applying:
print(DurableCoordinator('coordinator.db').acquire('job-a', participants))
# To stop applying and hand the capacity to another job:
print(DurableCoordinator('coordinator.db').cancel('job-a'))
```

Repeat `acquire` with the same ticket and identical participants until it returns `committed` or `compensated`; `cancel` likewise returns `unknown` until every relevant pool confirms release, then `compensated` permanently.

## Run locally

Python 3.9+ and the standard library. The sample uses three real loopback services and synthetic reservations.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
last_pool=409 released=network,compute retry_capacity=available committed=job-b
```
