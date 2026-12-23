# Spark event logs

The checklist comes from Table 19 of the report, the Q3 report batch
(`q3-experiment.PdnjBPA4`) in `docs/q3.md`, and the Q6 validation runs in `docs/q6.md`.
Each listed directory contains a finalized Spark event stream with a matching
application start and an application end.

| Application ID | Query or experiment | Repo-relative log path |
| --- | --- | --- |
| `app-20261126013557-0019` | Q0 json-inferred | `submission/event-logs/eventlog_v2_app-20261126013557-0019` |
| `app-20261126013622-0020` | Q0 json-inferred | `submission/event-logs/eventlog_v2_app-20261126013622-0020` |
| `app-20261126013647-0021` | Q0 json-inferred | `submission/event-logs/eventlog_v2_app-20261126013647-0021` |
| `app-20261126013711-0022` | Q0 json-explicit | `submission/event-logs/eventlog_v2_app-20261126013711-0022` |
| `app-20261126013731-0023` | Q0 json-explicit | `submission/event-logs/eventlog_v2_app-20261126013731-0023` |
| `app-20261126013750-0024` | Q0 json-explicit | `submission/event-logs/eventlog_v2_app-20261126013750-0024` |
| `app-20261126013809-0025` | Q0 parquet | `submission/event-logs/eventlog_v2_app-20261126013809-0025` |
| `app-20261126013827-0026` | Q0 parquet | `submission/event-logs/eventlog_v2_app-20261126013827-0026` |
| `app-20261126013845-0027` | Q0 parquet | `submission/event-logs/eventlog_v2_app-20261126013845-0027` |
| `app-20261126013346-0014` | Q0 conversions and readback | `submission/event-logs/eventlog_v2_app-20261126013346-0014` |
| `app-20261126013426-0015` | Q0 conversions and readback | `submission/event-logs/eventlog_v2_app-20261126013426-0015` |
| `app-20261126013459-0016` | Q0 conversions and readback | `submission/event-logs/eventlog_v2_app-20261126013459-0016` |
| `app-20261126013511-0017` | Q0 conversions and readback | `submission/event-logs/eventlog_v2_app-20261126013511-0017` |
| `app-20261126013532-0018` | Q0 conversions and readback | `submission/event-logs/eventlog_v2_app-20261126013532-0018` |
| `app-20261126103435-0000` | Q1 DataFrame, none | `submission/event-logs/eventlog_v2_app-20261126103435-0000` |
| `app-20261126103502-0001` | Q1 DataFrame, none | `submission/event-logs/eventlog_v2_app-20261126103502-0001` |
| `app-20261126103527-0002` | Q1 DataFrame, none | `submission/event-logs/eventlog_v2_app-20261126103527-0002` |
| `app-20261126103552-0003` | Q1 DataFrame, filtered | `submission/event-logs/eventlog_v2_app-20261126103552-0003` |
| `app-20261126103620-0004` | Q1 DataFrame, filtered | `submission/event-logs/eventlog_v2_app-20261126103620-0004` |
| `app-20261126103647-0005` | Q1 DataFrame, filtered | `submission/event-logs/eventlog_v2_app-20261126103647-0005` |
| `app-20261126103716-0006` | Q1 SQL, none | `submission/event-logs/eventlog_v2_app-20261126103716-0006` |
| `app-20261126103742-0007` | Q1 SQL, none | `submission/event-logs/eventlog_v2_app-20261126103742-0007` |
| `app-20261126103808-0008` | Q1 SQL, none | `submission/event-logs/eventlog_v2_app-20261126103808-0008` |
| `app-20261126103833-0009` | Q1 SQL, filtered | `submission/event-logs/eventlog_v2_app-20261126103833-0009` |
| `app-20261126103901-0010` | Q1 SQL, filtered | `submission/event-logs/eventlog_v2_app-20261126103901-0010` |
| `app-20261126103929-0011` | Q1 SQL, filtered | `submission/event-logs/eventlog_v2_app-20261126103929-0011` |
| `app-20261126103958-0012` | Q1 full-table cache | `submission/event-logs/eventlog_v2_app-20261126103958-0012` |
| `app-20261222144706-0010` | Q3 SQL, SHUFFLE_HASH, AQE on | `submission/event-logs/eventlog_v2_app-20261222144706-0010` |
| `app-20261222145139-0018` | Q3 SQL, SHUFFLE_HASH, AQE on | `submission/event-logs/eventlog_v2_app-20261222145139-0018` |
| `app-20261222145616-0026` | Q3 SQL, SHUFFLE_HASH, AQE on | `submission/event-logs/eventlog_v2_app-20261222145616-0026` |
| `app-20261222144554-0008` | Q3 SQL, BROADCAST, AQE on | `submission/event-logs/eventlog_v2_app-20261222144554-0008` |
| `app-20261222145031-0016` | Q3 SQL, BROADCAST, AQE on | `submission/event-logs/eventlog_v2_app-20261222145031-0016` |
| `app-20261222145507-0024` | Q3 SQL, BROADCAST, AQE on | `submission/event-logs/eventlog_v2_app-20261222145507-0024` |
| `app-20261222144336-0004` | Q3 DataFrame, BROADCAST, AQE on | `submission/event-logs/eventlog_v2_app-20261222144336-0004` |
| `app-20261222144813-0012` | Q3 DataFrame, BROADCAST, AQE on | `submission/event-logs/eventlog_v2_app-20261222144813-0012` |
| `app-20261222145246-0020` | Q3 DataFrame, BROADCAST, AQE on | `submission/event-logs/eventlog_v2_app-20261222145246-0020` |
| `app-20261222144518-0007` | Q3 SQL, default, AQE on | `submission/event-logs/eventlog_v2_app-20261222144518-0007` |
| `app-20261222144956-0015` | Q3 SQL, default, AQE on | `submission/event-logs/eventlog_v2_app-20261222144956-0015` |
| `app-20261222145432-0023` | Q3 SQL, default, AQE on | `submission/event-logs/eventlog_v2_app-20261222145432-0023` |
| `app-20261222144445-0006` | Q3 DataFrame, SHUFFLE_HASH, AQE on | `submission/event-logs/eventlog_v2_app-20261222144445-0006` |
| `app-20261222144921-0014` | Q3 DataFrame, SHUFFLE_HASH, AQE on | `submission/event-logs/eventlog_v2_app-20261222144921-0014` |
| `app-20261222145356-0022` | Q3 DataFrame, SHUFFLE_HASH, AQE on | `submission/event-logs/eventlog_v2_app-20261222145356-0022` |
| `app-20261222144629-0009` | Q3 SQL, MERGE, AQE on | `submission/event-logs/eventlog_v2_app-20261222144629-0009` |
| `app-20261222145105-0017` | Q3 SQL, MERGE, AQE on | `submission/event-logs/eventlog_v2_app-20261222145105-0017` |
| `app-20261222145540-0025` | Q3 SQL, MERGE, AQE on | `submission/event-logs/eventlog_v2_app-20261222145540-0025` |
| `app-20261222144257-0003` | Q3 DataFrame, default, AQE on | `submission/event-logs/eventlog_v2_app-20261222144257-0003` |
| `app-20261222144738-0011` | Q3 DataFrame, default, AQE on | `submission/event-logs/eventlog_v2_app-20261222144738-0011` |
| `app-20261222145211-0019` | Q3 DataFrame, default, AQE on | `submission/event-logs/eventlog_v2_app-20261222145211-0019` |
| `app-20261222144410-0005` | Q3 DataFrame, MERGE, AQE on | `submission/event-logs/eventlog_v2_app-20261222144410-0005` |
| `app-20261222144846-0013` | Q3 DataFrame, MERGE, AQE on | `submission/event-logs/eventlog_v2_app-20261222144846-0013` |
| `app-20261222145319-0021` | Q3 DataFrame, MERGE, AQE on | `submission/event-logs/eventlog_v2_app-20261222145319-0021` |
| `app-20261222145649-0027` | Q3 SQL, SHUFFLE_HASH, AQE off | `submission/event-logs/eventlog_v2_app-20261222145649-0027` |
| `app-20261222145727-0028` | Q3 SQL, SHUFFLE_HASH, AQE off | `submission/event-logs/eventlog_v2_app-20261222145727-0028` |
| `app-20261222145803-0029` | Q3 SQL, SHUFFLE_HASH, AQE off | `submission/event-logs/eventlog_v2_app-20261222145803-0029` |
| `app-20261222144231-0001` | Q3 SHUFFLE_REPLICATE_NL, explain only | `submission/event-logs/eventlog_v2_app-20261222144231-0001` |
| `app-20261222144243-0002` | Q3 SHUFFLE_REPLICATE_NL, explain only | `submission/event-logs/eventlog_v2_app-20261222144243-0002` |
| `app-20261222144139-0000` | Q3 full-data reference check | `submission/event-logs/eventlog_v2_app-20261222144139-0000` |
| `app-20261222161543-0005` | Q5 full-data baseline | `submission/event-logs/eventlog_v2_app-20261222161543-0005` |
| `app-20261222171149-0006` | Q5 1x4 | `submission/event-logs/eventlog_v2_app-20261222171149-0006` |
| `app-20261222171406-0011` | Q5 1x4 | `submission/event-logs/eventlog_v2_app-20261222171406-0011` |
| `app-20261222171459-0013` | Q5 1x4 | `submission/event-logs/eventlog_v2_app-20261222171459-0013` |
| `app-20261222171212-0007` | Q5 2x2 | `submission/event-logs/eventlog_v2_app-20261222171212-0007` |
| `app-20261222171309-0009` | Q5 2x2 | `submission/event-logs/eventlog_v2_app-20261222171309-0009` |
| `app-20261222171521-0014` | Q5 2x2 | `submission/event-logs/eventlog_v2_app-20261222171521-0014` |
| `app-20261222171237-0008` | Q5 4x1 | `submission/event-logs/eventlog_v2_app-20261222171237-0008` |
| `app-20261222171334-0010` | Q5 4x1 | `submission/event-logs/eventlog_v2_app-20261222171334-0010` |
| `app-20261222171427-0012` | Q5 4x1 | `submission/event-logs/eventlog_v2_app-20261222171427-0012` |
| `app-20261222180518-0017` | Q6 full data | `submission/event-logs/eventlog_v2_app-20261222180518-0017` |
| `app-20261222190958-0023` | Q6 fixture setup | `submission/event-logs/eventlog_v2_app-20261222190958-0023` |
| `app-20261222191011-0024` | Q6 fixture query | `submission/event-logs/eventlog_v2_app-20261222191011-0024` |
