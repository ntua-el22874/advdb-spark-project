import argparse
import io
import json
import os
import time
from contextlib import redirect_stdout
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from config import PARQUET_DIR


def capture_formatted_plan(df) -> str:
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain(mode="formatted")
    return buf.getvalue()


def build_dataframe_query(business_df, reviews_df):
    eligible_states = (
        business_df.filter(F.col("state").isNotNull() & (F.trim(F.col("state")) != ""))
        .groupBy("state")
        .agg(F.count("*").alias("business_count"))
        .filter(F.col("business_count") >= 1000)
        .select("state")
    )

    eligible_businesses = (
        business_df.filter(
            F.col("business_id").isNotNull()
            & F.col("state").isNotNull()
            & (F.trim(F.col("state")) != "")
            & F.col("categories").isNotNull()
            & (F.trim(F.col("categories")) != "")
        )
        .join(eligible_states, on="state", how="left_semi")
        .select("business_id", "state", "categories")
    )

    clean_reviews = reviews_df.filter(
        F.col("business_id").isNotNull() & F.col("stars").isNotNull()
    ).select("business_id", "stars")

    categories_arr = F.array_distinct(
        F.filter(
            F.transform(F.split(F.col("categories"), ","), lambda c: F.trim(c)),
            lambda c: c != F.lit(""),
        )
    )

    exploded = (
        clean_reviews.join(eligible_businesses, on="business_id", how="inner")
        .select(
            "state",
            "stars",
            F.explode(categories_arr).alias("category"),
        )
    )

    aggregated = (
        exploded.groupBy("state", "category")
        .agg(
            F.count("*").alias("review_count"),
            F.avg("stars").alias("avg_stars"),
            (
                    F.avg(F.when(F.col("stars") == 5, F.lit(1.0)).otherwise(F.lit(0.0)))
                    * F.lit(100.0)
            ).alias("pct_5_stars"),
        )
        .filter(F.col("review_count") >= 500)
    )

    rank_window = Window.partitionBy("state").orderBy(
        F.col("avg_stars").desc(),
        F.col("review_count").desc(),
        F.col("category").asc(),
    )

    return (
        aggregated.withColumn("rn", F.row_number().over(rank_window))
        .filter(F.col("rn") <= 3)
        .drop("rn")
        .orderBy(
            F.col("state").asc(),
            F.col("avg_stars").desc(),
            F.col("review_count").desc(),
            F.col("category").asc(),
        )
    )


def build_sql_query(spark, business_df, reviews_df):
    business_df.createOrReplaceTempView("business")
    reviews_df.createOrReplaceTempView("reviews")

    return spark.sql(
        """
        SELECT
            state,
            category,
            review_count,
            avg_stars,
            pct_5_stars
        FROM (
                 SELECT
                     state,
                     category,
                     review_count,
                     avg_stars,
                     pct_5_stars,
                     ROW_NUMBER() OVER (
                    PARTITION BY state
                    ORDER BY avg_stars DESC, review_count DESC, category ASC
                ) AS rn
                 FROM (
                          SELECT
                              b.state,
                              cat AS category,
                              COUNT(*) AS review_count,
                              AVG(r.stars) AS avg_stars,
                              AVG(CASE WHEN r.stars = 5 THEN 1.0D ELSE 0.0D END) * 100.0D AS pct_5_stars
                          FROM (
                                   SELECT business_id, state, categories
                                   FROM business
                                   WHERE business_id IS NOT NULL
                                     AND state IS NOT NULL
                                     AND TRIM(state) <> ''
                                     AND categories IS NOT NULL
                                     AND TRIM(categories) <> ''
                                     AND state IN (
                                       SELECT state
                                       FROM business
                                       WHERE state IS NOT NULL AND TRIM(state) <> ''
                                       GROUP BY state
                                       HAVING COUNT(*) >= 1000
                                   )
                               ) b
                                   INNER JOIN (
                              SELECT business_id, stars
                              FROM reviews
                              WHERE business_id IS NOT NULL AND stars IS NOT NULL
                          ) r
                                              ON r.business_id = b.business_id
                              LATERAL VIEW EXPLODE(
                    ARRAY_DISTINCT(
                        FILTER(
                            TRANSFORM(SPLIT(b.categories, ','), x -> TRIM(x)),
                            x -> x <> ''
                        )
                    )
                ) t AS cat
                          GROUP BY b.state, cat
                          HAVING COUNT(*) >= 500
                      ) agg
             ) ranked
        WHERE rn <= 3
        ORDER BY state ASC, avg_stars DESC, review_count DESC, category ASC
        """
    )


def main():
    parser = argparse.ArgumentParser(description="Query 2: Top 3 categories per state")
    parser.add_argument("--api", choices=["dataframe", "sql"], required=True)
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName(f"Query 2 - {args.api}")
        .getOrCreate()
    )

    try:
        sc = spark.sparkContext
        sc.setJobGroup("q2-setup", "Query 2 setup and read")
        t_setup_start = time.perf_counter()

        business_df = spark.read.parquet(str(PARQUET_DIR / "business"))
        reviews_df = spark.read.parquet(str(PARQUET_DIR / "reviews"))

        if args.api == "dataframe":
            result_df = build_dataframe_query(business_df, reviews_df)
        else:
            result_df = build_sql_query(spark, business_df, reviews_df)

        setup_seconds = time.perf_counter() - t_setup_start

        sc.setJobGroup("q2-collect", "Query 2 timed collect")
        t_action_start = time.perf_counter()
        rows = result_df.collect()
        action_seconds = time.perf_counter() - t_action_start

        total_seconds = setup_seconds + action_seconds
        rows_data = [
            {
                "state": row["state"],
                "category": row["category"],
                "review_count": int(row["review_count"]),
                "avg_stars": float(row["avg_stars"]),
                "pct_5_stars": float(row["pct_5_stars"]),
            }
            for row in rows
        ]

        plan_text = capture_formatted_plan(result_df)

        metrics = {
            "query": "q2",
            "api": args.api,
            "application_id": sc.applicationId,
            "event_log_dir": spark.conf.get("spark.eventLog.dir", ""),
            "setup_seconds": round(setup_seconds, 6),
            "action_seconds": round(action_seconds, 6),
            "total_seconds": round(total_seconds, 6),
            "row_count": len(rows_data),
            "state_count": len({r["state"] for r in rows_data}),
            "driver_memory": spark.conf.get("spark.driver.memory", ""),
            "executor_cores": spark.conf.get("spark.executor.cores", ""),
            "executor_memory": spark.conf.get("spark.executor.memory", ""),
            "total_executor_cores": spark.conf.get("spark.cores.max", ""),
            "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
            "aqe_enabled": spark.conf.get("spark.sql.adaptive.enabled"),
            "auto_broadcast_join_threshold": spark.conf.get("spark.sql.autoBroadcastJoinThreshold"),
        }

        print(f"=== Query 2 ({args.api}) ===")
        print(f"Rows: {metrics['row_count']} | States: {metrics['state_count']}")
        print(
            f"setup={metrics['setup_seconds']:.3f}s | "
            f"action={metrics['action_seconds']:.3f}s | "
            f"total={metrics['total_seconds']:.3f}s"
        )
        print(f"{'state':<6} {'category':<30} {'#':>8} {'avg_stars':>10} {'%5':>8}")
        for r in rows_data[:15]:
            print(
                f"{r['state']:<6} {r['category'][:29]:<30} "
                f"{r['review_count']:>8} {r['avg_stars']:>10.4f} {r['pct_5_stars']:>7.2f}%"
            )

        run_dir_env = os.environ.get("ADVDB_RUN_DIR")
        if run_dir_env:
            run_dir = Path(run_dir_env)
            run_dir.mkdir(parents=True, exist_ok=True)
            prefix = f"q2-{args.api}"
            (run_dir / f"{prefix}.rows.json").write_text(
                json.dumps(rows_data, indent=2, ensure_ascii=False) + "\n",
                encoding="utf-8",
                )
            (run_dir / f"{prefix}.plan.txt").write_text(plan_text, encoding="utf-8")
            (run_dir / f"{prefix}.metrics.json").write_text(
                json.dumps(metrics, indent=2, ensure_ascii=False) + "\n",
                encoding="utf-8",
                )
            print(f"Saved outputs to {run_dir}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()