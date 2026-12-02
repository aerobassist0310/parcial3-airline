# Parcial 3 - Airline: events, live view and star schema

Airline reservation API on AWS that publishes every action as an event to **Kinesis**, serves a **live view** from the stream, lands raw events in **S3** and rebuilds a **star schema** in **Athena / Glue** on demand.

| | |
|---|---|
| **Harness score** | **70.0 / 70.0** (29 tests passed in about 2 minutes) |
| **Seed** | 417 |
| **Environment** | AWS Learner Lab, `us-east-1` |
| **Compute** | EC2 `t3.small`, Ubuntu, role `LabInstanceProfile` (no keys on the machine) |
| **Evidence** | [`report.md`](report.md), [`report.json`](report.json) |

## Contents

1. [Architecture](#architecture)
2. [Results](#results)
3. [API](#api)
4. [Star schema](#star-schema)
5. [AWS resources](#aws-resources)
6. [Deployment](#deployment)
7. [Run and demo](#run-and-demo)
8. [Design notes and lessons learned](#design-notes-and-lessons-learned)
9. [Cost](#cost)
10. [Cleanup](#cleanup)

## Architecture

```text
Browser / harness
      |
      v
  API on EC2 (Python, SQLite WAL, systemd) ---> Kinesis stream (1 shard)
                                                      |
                                          consumer thread (same process)
                                              |                  |
                                              v                  v
                              live counters (event_ts)     S3 raw/events/*.json.gz
                              GET /analytics/live                |
                                                                 v
                              POST /admin/refresh-star  --->  Athena CTAS  --->  Glue star schema (Parquet)
```

| Path | What happens |
|---|---|
| Fast path | API -> Kinesis -> consumer -> `/analytics/live` (by event time) and S3 landing zone |
| Analytical path | `POST /admin/refresh-star` drops and rebuilds the star schema in Athena (CTAS, idempotent) |
| Frontend | Static pages in `frontend/` (reused from Parcial 2), served by the API at `/` and `/manager` |

## Results

Automated harness, seed 417, API on EC2 and harness running on the same instance against `http://localhost:8000`.

| Req | Requirement | Status | Points |
|---|---|---|---|
| R1 | Every API action emits one valid event | passed | 7 / 7 |
| R2 | No event loss under burst, API stays fast | passed | 6 / 6 |
| R3 | Live view fed by the stream (event time) | passed | 7 / 7 |
| R4 | Events reach the S3 landing zone | passed | 4 / 4 |
| R5 | Star schema tables per contract | passed | 7 / 7 |
| R6 | Star integrity (keys, orphans, duplicates) | passed | 5 / 5 |
| R7 | Business queries return the right numbers | passed | 11 / 11 |
| R8 | Dirty events handled, refresh in time | passed | 6 / 6 |
| R9 | Slowly changing dimension (type 2) | passed | 8 / 8 |
| R10 | Partition pruning and scan limit | passed | 4 / 4 |
| R11 | Minimal Kinesis stream | passed | 3 / 3 |
| R12 | Cost projection | passed | 2 / 2 |
| | **Total** | | **70 / 70** |

### Key evidence

| Check | Measured value |
|---|---|
| Events per action | 30 search events for 30 calls; 4 reservation events for 3 reservations + 1 cancel |
| Burst | 200 searches at concurrency 50, p95 = 0.112 s, all status 200, 200 events in the stream |
| Live view | Deltas visible after 0.5 s (searches 10/10, reservations 3/3, cancellations 1/1) |
| Landing zone | 19,912 / 19,912 distinct replay events found in S3 |
| Star refresh | `SUCCEEDED` in 30 s |
| Partition pruning | One month scanned 3,758 B vs 11,222 B for all (ratio 0.33) |
| Kinesis stream | `PROVISIONED`, 1 open shard, 24 h retention |
| Declared cost | 3.9 USD / month (limit 50 USD) |

First run scored 31 / 70: every star-schema requirement failed because the refresh job failed (see lessons learned). After fixing the workgroup setting the second run scored 70 / 70 with no code changes in the harness, tests or thresholds.

## API

| Method and path | Behavior |
|---|---|
| `GET /health` | `200 {"status": "ok"}` |
| `POST /admin/flights` | Creates a flight (`201`, `409` if it exists) |
| `GET /flights/search?origin=&destination=&date=` | Lists flights with seats; publishes a `search_performed` event |
| `POST /reservations` | Reserves a seat (`201`, `404` unknown flight, `409` no seats); publishes `reservation_created` |
| `GET /reservations/{id}` | Reservation status |
| `POST /reservations/{id}/cancel` | `200 CANCELLED`, `404` unknown, `409` already cancelled; frees the seat; publishes `reservation_cancelled` |
| `GET /analytics/live?window=5` | Searches, reservations, cancellations and conversion by `event_ts` in the last N minutes (1 to 60) |
| `POST /admin/refresh-star` | Starts the star rebuild (`202 {"job_id": ...}`) |
| `GET /admin/refresh-status` | `RUNNING`, `SUCCEEDED` or `FAILED` |
| `GET /` and `GET /manager` | Client and manager pages |

## Star schema

Glue database `airline_star`, Parquet, built from the S3 landing zone and deduplicated by `event_id`.

| Table | Grain / notes |
|---|---|
| `dim_date` | One row per day, 2023-01-01 to 2027-12-31, with weekday, holiday and long-weekend flags |
| `dim_route` | Type 2 slowly changing dimension (`valid_from`, `valid_to`, `is_current`); category changes on 2025-02-01 |
| `dim_fare_class` | Fare classes |
| `fact_search` | One row per distinct search event, partitioned by `month` (`YYYY-MM`) |
| `fact_booking_event` | One row per distinct reservation event (bookings, cancellations, revenue) |

Reference inputs in `ref/` are generated with `python -m airline_data.generate_p3 --seed 417 --out ref/`.

## AWS resources

| Resource | Name / setting |
|---|---|
| Region | `us-east-1` |
| S3 bucket | `airline-p3-<account-id>` (`raw/events/`, `star/`, `athena-results/`) |
| Kinesis stream | `airline-events`, provisioned, 1 shard, 24 h retention |
| Glue database | `airline_star` |
| Athena workgroup | `airline-wg`, 1 GB scan limit per query, enforcement off |
| EC2 | `p3-airline-app`, `t3.small`, 20 GiB, `LabInstanceProfile` |
| Security group | `p3-airline-sg`: TCP 22 (SSH) and TCP 8000 (API) |

## Deployment

| Step | Where | Command or action |
|---|---|---|
| 1 | CloudShell | `bash scripts/create_infra.sh` (bucket, Glue database, Athena workgroup) |
| 2 | CloudShell | `bash scripts/create_stream.sh` (only when you start testing; it bills by the hour) |
| 3 | Console | Launch the EC2 with `LabInstanceProfile` and the security group above |
| 4 | EC2 | Clone the repo; `python3 -m venv .venv`; `.venv/bin/pip install -r requirements-app.txt` |
| 5 | EC2 | `python3 -m venv .venv-harness`; `.venv-harness/bin/pip install -r requirements.txt` |
| 6 | EC2 | `python -m airline_data.generate_p3 --seed 417 --out ref/` |
| 7 | EC2 | `cp deploy/airline.env.example deploy/airline.env`; `cp config.example.yaml config.yaml` |
| 8 | EC2 | Install `deploy/airline.service` in `/etc/systemd/system`, then `sudo systemctl enable --now airline` |
| 9 | EC2 | `.venv-harness/bin/python -m pytest -v`, keep `report.md` |

The harness files (`airline_data/`, `contract/`, `harness/`, `tests/`, `pytest.ini`, `thresholds.yaml`, `pricing.yaml`, `requirements.txt`) are used unmodified.

## Run and demo

Local test without AWS (live view works; Kinesis and Athena are disabled):

```bash
EVENTS_MODE=local APP_HOST=127.0.0.1 python -m backend.app
```

Suggested demo on AWS, with the public IP of the EC2 (not the private `172.31.x.x` address):

1. Open `http://<public-ip>:8000/manager` and create a flight.
2. Open `http://<public-ip>:8000/`, search for it and make a reservation.
3. Open `http://<public-ip>:8000/analytics/live?window=5` and watch the counters grow within seconds.
4. In the Kinesis console show the active stream; in S3 show the new `raw/events/*.json.gz` file.
5. Run `POST /admin/refresh-star`, wait for `SUCCEEDED` and show `report.md` with 70 / 70.

## Design notes and lessons learned

- Searches are published asynchronously and can be lost if the process dies. Reservation events should use an outbox in production (described in the document, not implemented).
- The star is rebuilt in full on each refresh (drop + CTAS): simple and idempotent. Move to incremental `INSERT INTO` when volume grows.
- Events whose route is not in `routes_ref.csv` are not loaded into the facts.
- **Athena workgroup enforcement must be off.** With `EnforceWorkGroupConfiguration=true`, CTAS statements that use `external_location` fail with `InvalidRequestException`. `scripts/create_infra.sh` now creates the workgroup with enforcement off and keeps the 1 GB scan limit.
- The public IP of the EC2 changes after a stop/start; the private IP is only reachable from inside the VPC.

## Cost

Declared in `cost_projection.yaml` for about 100 hours per month of testing, with 1 provisioned shard and a `t3.small`:

| Service | Assumption | USD / month |
|---|---|---|
| Kinesis | 1 provisioned shard, about 100 h | 1.6 |
| EC2 | `t3.small`, about 100 h | 2.1 |
| S3 | about 1 GB | 0.1 |
| Athena | about 5 GB scanned plus refresh queries | 0.1 |
| **Total** | | **3.9** |

These are estimates with list prices; verify them before submitting.

## Cleanup

The Kinesis stream bills per hour. When finished:

```bash
bash scripts/delete_stream.sh
```

Then stop or terminate the EC2 instance and, if needed, empty the S3 bucket. Revoke any temporary GitHub tokens.
