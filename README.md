# BSBM Explore 100M Benchmark — PostgreSQL 18.7 + OrchidDB (`cypher-lean`)

Reproducible construction and results for the **BSBM Explore 100M** cross-model benchmark comparing **PostgreSQL 18.7 + OrchidDB (`cypher-lean`)** (both Direct and with Apache Flink streaming Materialized Views) against the published 32-vCPU (`m7a.8xlarge`) results from [`fluree/benchmark-db`](https://github.com/fluree/benchmark-db/tree/main/benchmarks/bsbm/cross-model).

Every SQL query executed in this benchmark (all 11 BSBM Explore queries) and every Flink streaming materialized view is compiled **100% verbatim** from Cypher by OrchidDB's formally verified Lean 4 compiler (`cypher-lean`, zero `sorry`) — zero hand-written SQL.

![BSBM Explore 100M — PostgreSQL 18.7 + OrchidDB vs Fluree and 8 databases](charts/bsbm-100m-orchiddb-both-chart.png)

## Headline Results (`m7a.8xlarge`, 32 vCPU / 128 GiB, `us-east-1b`)

### 2-Host Benchmark (`m7a.8xlarge` PostgreSQL 18.7 + separate `c7a.4xlarge` driver in `us-east-1b`)

| Clients | PG 18.7 + OrchidDB + Flink MV | PG 18.7 + OrchidDB (Direct) | Fluree v5.0.1 | Neo4j 5.26.33 | Memgraph 3.11.0 | MongoDB 8.0.38 | PG 16.15 (Fluree's run) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | **429,141** | **181,707** | 63,311 | 40,315 | 31,408 | 36,395 | 34,729 |
| 4 | **1,789,583** | **691,745** | 256,326 | 152,938 | 124,643 | 132,952 | 120,755 |
| 8 | **3,503,999** | **1,355,314** | 486,086 | 311,848 | 250,011 | 272,628 | 232,855 |
| 16 | **6,339,341** | **2,470,447** | 876,316 | 621,110 | 493,237 | 539,276 | 321,832 |
| 32 | **9,367,175** | **3,614,806** | 1,610,867 | 1,128,945 | 942,662 | 886,260 | 335,724 |
| 64 | **9,304,575** | **3,953,748** | 2,077,040 | 1,311,815 | 1,083,196 | 955,878 | 331,707 |
| 128 | **9,671,684** | **3,897,307** | 2,063,646 | 1,282,094 | 1,080,562 | 932,738 | 333,355 |
| **Peak** | **9.67M QMpH (67.2k QpS)** | **3.95M QMpH (27.5k QpS)** | 2.08M QMpH | 1.31M QMpH | 1.08M QMpH | 956k QMpH | 336k QMpH |

- **3-repeat Direct `m7a.8xlarge` median** (`results/results_m7a8xl_3rep_direct.tsv`): **3,958,857 QMpH** peak @ 64c with **< 1.0% spread** across all 7 concurrency cells (0.38%–0.98%, well inside Fluree's 5% threshold).
- **Direct chart only:** [`charts/bsbm-100m-orchiddb-chart.png`](charts/bsbm-100m-orchiddb-chart.png)

## Methodology & Verification

- **Dataset:** Exact BSBM 100M SQL dataset (`bsbmtools-0.2`, `-fc -pc 284826`, 16.0M relational rows / 100M RDF triples, parameter seed `808080`, 25-query Explore mix `1 2 2 3 2 2 4 2 2 5 7 7 5 7 7 8 9 9 8 9 9 10 10 11 12`).
- **Driver:** Java 21 + Vert.x 4.5.11 `PgPool` binary wire protocol with prepared statement caching (`harness/src/main/java/com/orchiddb/bench/BsbmVertxBench.java`), using `bsbmtools-0.2/lib/bsbm.jar`'s `SQLParameterPool(dataDir, 808080L)`.
- **Correctness:** Every run validates 0 SQL errors and exact per-query average result counts (`Q1≈7.83, Q2≈19.44, Q3≈5.32, Q4≈7.77, Q5=5.00, Q7≈11.84, Q8≈4.98, Q9=1.00, Q10≈1.90, Q11=1.00, Q12=1.00`).
- **Flink 2.2.1 → PostgreSQL Streaming E2E:** Verified live Debezium CDC → Flink 2.2.1 → PostgreSQL JDBC upsert sinks (`flink-e2e/run_e2e_test.py`) with 100% exact row counts + live incremental CDC propagation.

## Repository Layout

- `charts/` — Dark-mode PNG/SVG charts and `make_dark_chart.py`
- `results/` — Raw TSV outputs (`fluree_summary.tsv`, 3-repeat Direct, 2-host Direct, 2-host Flink MV)
- `harness/` — Maven project (`pom.xml`, `BsbmVertxBench.java`)
- `schema/` — `bsbm_mapping.sexp`, `bsbm_flink_mv_mapping.sexp`, and `indexes_and_tuning.sql`
- `queries/direct/` — All 11 verbatim `cypher-lean`-compiled PostgreSQL 18 SQL queries
- `queries/flink-mv/` — All 11 verbatim `cypher-lean`-compiled queries reading the Flink materialized views + `compile_flink_mv_queries.py`
- `flink-e2e/` — Standalone Docker Compose + Flink 2.2.1 CDC → PostgreSQL E2E verification suite

## Reproduce

1. **Generate BSBM 100M dataset** (`bsbmtools-0.2`):
   ```bash
   ./generate -fc -pc 284826 -s sql -dir data/100m -fn data/100m/dataset
   ```
2. **Load into PostgreSQL 18.7** and apply `schema/indexes_and_tuning.sql`.
3. **Build the Vert.x benchmark harness** (requires `bsbm.jar` from `bsbmtools-0.2/lib/bsbm.jar`):
   ```bash
   cd harness && mvn -q package
   ```
4. **Run the sweep:**
   ```bash
   java -Xms4g -Xmx8g -cp harness/target/bsbm-vertx-bench-1.0.0.jar:/path/to/bsbm.jar \
     com.orchiddb.bench.BsbmVertxBench \
     --host <DB_HOST> --port 5432 --db bsbm_100m --user ubuntu \
     --data data/100m --queries queries/direct \
     --clients 1,4,8,16,32,64,128 --duration 15 --warmup 1000 --pool 128 --pregen 5000
   ```
   Swap `--queries queries/direct` for `--queries queries/flink-mv` to run the Flink-materialized benchmark.
5. **Regenerate the chart:**
   ```bash
   python3 charts/make_dark_chart.py \
     results/fluree_summary.tsv \
     results/results_m7a8xl_2host_direct.tsv \
     charts/bsbm-100m-orchiddb-both-chart.svg \
     charts/bsbm-100m-orchiddb-both-chart.png \
     results/results_m7a8xl_2host_flink_mv.tsv
   ```
