<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Apache Airflow DAGs, Runs and Task Logs in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-airflow/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-airflow/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-airflow/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-airflow?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/airflow/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-airflow</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

Apache Airflow's stable REST API as SQL tables. Query DAGs, DAG runs, task instances and
every retry, task logs, XComs, assets and their events, pools, variables, connections,
import errors and the audit log. It works with **Airflow 2.x** (`/api/v1`) and **Airflow 3.x**
(`/api/v2`), self-managed or on Astronomer or Cloud Composer. The worker detects the version and
returns the same columns from both.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/airflow/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'airflow' AS airflow (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-airflow@v0.2.0 vgi-airflow-worker'
);

-- Active DAGs that are paused
SELECT dag_id, schedule, owners
FROM airflow.main.dags
WHERE is_paused AND is_active
ORDER BY dag_id;

-- Failed tasks of one DAG run
SELECT task_id, state, try_number, end_date
FROM airflow.main.task_instances
WHERE dag_id = 'flaky_report' AND run_id = 'manual_report_1' AND state IN (
  'failed',
  'upstream_failed'
)
ORDER BY task_id;

-- Tasks that needed retries
SELECT dag_id, task_id, run_id, count(*) AS attempts
FROM airflow.main.task_instance_tries
WHERE dag_id = 'flaky_report'
GROUP BY ALL
HAVING count(*) > 1
ORDER BY attempts DESC;
```

## Credentials

Every table reads the one `airflow` secret in the session:

| Field | Meaning |
|---|---|
| `BASE_URL` (required) | Root URL of the webserver / API server, without `/api/v1` or `/api/v2` |
| `TOKEN` | Bearer token: an Airflow 3 JWT, an Astronomer deployment API token, or a Cloud Composer OAuth access token. Takes precedence over username/password |
| `USERNAME`, `PASSWORD` | Basic auth on Airflow 2. On Airflow 3 the worker exchanges them at `POST /auth/token` for a JWT, caches it per process and refreshes it on expiry or a 401 |
| `AUTH` | `auto` (default), `token`, `basic` or `password` (forces the `/auth/token` exchange) |
| `API_VERSION` | `auto` (default: probe `/api/v2/version`, fall back to `/api/v1`), `v1` or `v2` |
| `PLATFORM` | `airflow` (default), `astronomer` or `composer` (both require `TOKEN`). `mwaa` is reserved and not supported yet |
| `PAGE_SIZE` | Items per API page, 1–1000 (default 100) |
| `TIMEOUT` | Per-request timeout in seconds (default 30) |

```sql
-- Astronomer
CREATE SECRET astro (TYPE airflow, BASE_URL 'https://<org>.astronomer.run/<deployment>',
                     TOKEN '<deployment API token>', PLATFORM 'astronomer');
-- Cloud Composer: the Airflow web server URL plus `gcloud auth print-access-token`
CREATE SECRET composer (TYPE airflow, BASE_URL 'https://<id>.composer.googleusercontent.com',
                        TOKEN '<access token>', PLATFORM 'composer');
```

Amazon MWAA has not been added yet. It needs AWS SigV4 signing (boto3), and the worker avoids
heavy cloud SDK dependencies. Cloud Composer works with a token you obtain yourself; the worker
does not mint one (no `google-auth` dependency). The secret field is named `PLATFORM` because
DuckDB reserves `provider` on every secret.

## Documentation

- **[Orchard: Query Apache Airflow DAGs, Runs and Task Logs](https://query.farm/products/orchard/connectors/airflow/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/airflow/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```bash
make check      # ruff, mypy, pydoclint, pytest, SQL tests over stdio/launch/http, vgi-lint
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
