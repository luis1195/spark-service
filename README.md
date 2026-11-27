# Spark + Iceberg Order Data Service

A small Java 21 REST service that reads a bundled CSV with Apache Spark, validates orders, and stores valid records in an Apache Iceberg table. Spring Boot serves the stored orders over HTTP. The application runs locally with Docker Compose, with no cloud services required.

## Tech stack

- Java 21, Gradle, Spring Boot 3.5.16 (including Actuator)
- Apache Spark 3.5.8 (local mode)
- Apache Iceberg 1.12.0, file-based Hadoop catalog
- Docker and Docker Compose

## Run from a clean checkout

**Prerequisite:** Docker Desktop (or Docker Engine with Compose) is running. Port **8080** must be available.

```bash
docker compose up --build
```

This single command builds a multi-stage image, starts the service, creates the Iceberg namespace and table if absent, and **automatically loads the bundled `orders.csv` at startup**. No separate load command or `POST /load` request is needed. The Iceberg warehouse is stored in a Docker-managed volume (`iceberg-data`, mounted at `/warehouse`) and survives container recreation.

When the startup load has completed, use a second terminal to check the endpoints:

```bash
curl http://localhost:8080/health
curl http://localhost:8080/orders
```

On Windows PowerShell, use `curl.exe` instead of `curl` if needed. `/health` returns `{"status":"UP"}`; `/orders` returns a JSON array with **7 valid, distinct orders** for the bundled sample.

To stop and recreate the container **without deleting data**:

```bash
docker compose down
docker compose up
```

To reset the warehouse for a fresh-load demonstration (**deletes the stored data**):

```bash
docker compose down -v
docker compose up --build
```

## Run automated tests

Tests involving Iceberg are executed in a Linux container to avoid native Hadoop issues on Windows. The following commands run the entire Gradle test suite in a disposable Linux container. Tests use isolated temporary warehouse directories. Run from the project root.

**PowerShell (Windows):**

```powershell
docker run --rm -v "${PWD}:/workspace" -v gradle-cache:/home/gradle/.gradle -w /workspace gradle:8.14.3-jdk21 gradle --no-daemon test --rerun-tasks
```

**Git Bash (Windows):**

```bash
MSYS_NO_PATHCONV=1 docker run --rm \
  -v "$(pwd -W):/workspace" \
  -v gradle-cache:/home/gradle/.gradle \
  -w /workspace \
  gradle:8.14.3-jdk21 \
  gradle --no-daemon test --rerun-tasks
```

Git Bash automatically converts Unix-style paths when calling Windows executables. `MSYS_NO_PATHCONV=1` prevents this conversion, while `pwd -W` provides the project path in Windows format.

**Linux/macOS shell:**

```bash
docker run --rm -v "$(pwd):/workspace" -v gradle-cache:/home/gradle/.gradle -w /workspace gradle:8.14.3-jdk21 gradle --no-daemon test --rerun-tasks
```

Test reports are generated under `build/reports/tests/test/index.html`. The automated tests cover CSV processing/validation, Iceberg table operations, repeated loads without duplicate order IDs, and mapping persisted rows to Java `Order` objects.

## Design notes

**Schema and partitioning.** The table is `local.sales.orders`, with `order_id BIGINT`, `customer_id STRING`, `product STRING`, `category STRING`, `quantity INT`, `unit_price DECIMAL(10,2)`, `order_date DATE`, and `country STRING`. It is partitioned by `order_date` to support date-oriented data organization and possible time-based filtering. For this very small sample, partitioning has no performance benefit; on a real workload, partition size and query patterns would guide the choice.

**Invalid input.** Spark reads CSV fields as strings, then converts numeric and date fields using `try_cast`. Rows are rejected when the order ID is missing/invalid, the quantity is missing/nonpositive, the unit price is missing/nonpositive or nonnumeric, or the date is invalid. Rejected rows and reasons are displayed during loading; totals are logged using SLF4J. Of the 12 sample rows, **4 are rejected**, **1 is a repeated valid order ID**, and **7 distinct valid orders** are loaded.

**Duplicate handling.** Valid input is deduplicated by `order_id` before writing. Rows sharing duplicate order IDs are displayed during loading for diagnostic purposes. An Iceberg SQL `MERGE INTO` matches existing orders by `order_id`, updates matching rows, and inserts new ones; rerunning the same load does not increase the row count. The current `UPDATE SET *` may rewrite unchanged rows and create additional Iceberg snapshots. Conflicting source rows sharing an ID are resolved by Spark's `dropDuplicates`, without a deterministic business rule; a production system should explicitly define which record wins.

**Startup loading.** `ApplicationRunner` triggers the load at startup to satisfy the one-command demo requirement. The bundled CSV is copied from the application JAR to a temporary file for Spark to read; the file is removed after the load. This design is intentionally simple rather than a production ingestion pipeline.

**Production considerations.** Separate ingestion from the HTTP service, add readiness checks and structured error reporting, define deterministic conflict rules, skip unchanged rows in `MERGE`, manage Iceberg snapshot retention and small files, and add pagination/limits for large HTTP responses instead of collecting an unbounded dataset into application memory.
