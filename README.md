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
