# Parcial 3 - Airline: events, live view and star schema

Fast path: API -> Kinesis -> consumer thread -> /analytics/live (event time) and S3 landing zone.
Analytical path: POST /admin/refresh-star rebuilds the star schema in Athena (CTAS, idempotent).

## Order of work
1. AWS (CloudShell): `bash scripts/create_infra.sh` (bucket, Glue database, Athena workgroup with 1 GB limit).
2. EC2 Ubuntu t3.small with the LabInstanceProfile role, security group with ports 22 and 8000.
3. On the EC2: clone this repo, `python3 -m venv .venv`, `.venv/bin/pip install -r requirements-app.txt`.
4. Copy the harness folder contents (airline_data, contract, harness, tests, pytest.ini, thresholds.yaml, pricing.yaml, requirements.txt) into the repo root without editing them.
5. Generate reference data with your seed: `python -m airline_data.generate_p3 --seed SEED --out ref/` and commit ref/.
6. Create the stream when you start testing: `bash scripts/create_stream.sh`. Delete it when you stop: `bash scripts/delete_stream.sh`.
7. `cp deploy/airline.env.example deploy/airline.env`, install `deploy/airline.service` in /etc/systemd/system, start it.
8. `cp config.example.yaml config.yaml`, set the seed, run `pytest`, keep report.md.

## Local test without AWS
`EVENTS_MODE=local APP_HOST=127.0.0.1 python -m backend.app` (live view works, Kinesis and Athena disabled).

## Design notes
- Searches are published asynchronously and may be lost if the process dies; reservation events should use an outbox in production (described in the document, not implemented).
- The star is rebuilt in full on each refresh (drop + CTAS); this is simple and idempotent. Change to incremental INSERT INTO when volume grows.
- Events whose route is not in routes_ref.csv are not loaded into the facts.

## Results (harness, seed 417)

Automated harness score: **70.0 / 70.0** (29 tests passed, about 2 minutes). Run on AWS Learner Lab, region us-east-1, with the API on EC2 and the harness running on the same instance against `http://localhost:8000`. The evidence is in `report.md` and `report.json`. Seed 417 is the one the team agreed to use.

## Architecture

- API on EC2 (Ubuntu, t3.small) as a systemd service (`deploy/airline.service`) with SQLite in WAL mode.
- Every search, reservation and cancellation publishes an event to a Kinesis stream (1 shard, provisioned, 24 h retention) without blocking the request.
- A consumer in the same process reads the stream, updates the live counters used by `GET /analytics/live` (by `event_ts`) and writes gzip JSON batches to `s3://<bucket>/raw/events/`.
- `POST /admin/refresh-star` runs Athena CTAS statements that build the star schema in Glue (`dim_date`, `dim_route` type 2, `dim_fare_class`, `fact_search` partitioned by month, `fact_booking_event`) from the landing zone, deduplicated by `event_id`.
- Athena workgroup `airline-wg` has a 1 GB per-query scan limit.

## Deployment notes

1. Run `scripts/create_infra.sh` in CloudShell (bucket, Glue database, workgroup), then `scripts/create_stream.sh`.
2. Launch the EC2 with `LabInstanceProfile` (no keys on the machine), clone the repo, create `.venv` and `.venv-harness`, and copy `deploy/airline.env.example` to `deploy/airline.env`.
3. Generate references with `python -m airline_data.generate_p3 --seed 417 --out ref/`, copy `config.example.yaml` to `config.yaml`, install the service and run `pytest`.

Lesson learned: the Athena workgroup must have `EnforceWorkGroupConfiguration=false`. With enforcement on, CTAS statements that use `external_location` fail with InvalidRequestException. The scan limit is kept.

## Cleanup

The Kinesis stream bills per hour. When finished, run `bash scripts/delete_stream.sh`, stop or terminate the EC2 instance and, if needed, empty the S3 bucket.

## Frontend

Static client and manager pages in `frontend/` (reused from Parcial 2) are served by the API at `/` and `/manager`.
