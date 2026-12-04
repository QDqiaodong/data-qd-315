# Compensatable cross-service reservations

`acquire(ticket, participants)` requests one durable reservation at each independent HTTP pool in order. All confirmed reservations yield `committed`. A participant’s explicit capacity rejection triggers reverse-order release of the earlier confirmed reservations. When each release is confirmed, the result is `compensated`. A missing or unexpected response is `unknown`, with the attempted action results available for reconciliation. If an acquisition result is unknown, the coordinator leaves earlier confirmed holds in place.

Participants persist capacity and tickets in separate SQLite files. Each HTTP reservation key is idempotent within its pool, but run each workflow with a fresh unique ticket and reconcile unknown results explicitly before reuse. Use trusted loopback services. The coordinator runs synchronously and holds no durable progress of its own. The pool manages reservations; it does not model starting work against a hold.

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
