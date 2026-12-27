import argparse
import io
import json
import os
import time
from contextlib import redirect_stdout
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from config import PARQUET_DIR


HAVERSINE_EXPR = """
2.0 * 6371.0 * ASIN(
    SQRT(
        LEAST(
            1.0,
            POW(SIN(RADIANS(t.latitude - q.latitude) / 2.0), 2)
            + COS(RADIANS(q.latitude))
            * COS(RADIANS(t.latitude))
            * POW(SIN(RADIANS(t.longitude - q.longitude) / 2.0), 2)
        )
    )
)
"""


def capture_formatted_plan(df) -> str:
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain(mode="formatted")
    return buf.getvalue()


def load_pa_restaurants(spark):
    business_df = spark.read.parquet(str(PARQUET_DIR / "business"))
    return (
        business_df.filter(
            (F.col("state") == "PA")
            & (F.col("is_open") == 1)
            & F.col("categories").isNotNull()
            & F.col("categories").contains("Restaurants")
            & F.col("business_id").isNotNull()
            & F.col("latitude").isNotNull()
            & F.col("longitude").isNotNull()
            & F.col("stars").isNotNull()
        )
        .select(
            "business_id",
            "postal_code",
            F.col("latitude").cast("double").alias("latitude"),
            F.col("longitude").cast("double").alias("longitude"),
            F.col("stars").cast("double").alias("stars"),
        )
    )


def build_neighbors_sql(spark, mode: str):
    if mode == "standard":
        return spark.sql(
            f"""
            SELECT
                business_id,
                postal_code,
                stars,
                neighbor_stars,
                distance_km
            FROM (
                SELECT
                    q.business_id,
                    q.postal_code,
                    q.stars,
                    t.stars AS neighbor_stars,
                    {HAVERSINE_EXPR} AS distance_km,
                    ROW_NUMBER() OVER (
                        PARTITION BY q.business_id
                        ORDER BY {HAVERSINE_EXPR} ASC, t.business_id ASC
                    ) AS rn
                FROM pa_restaurants q
                INNER JOIN pa_restaurants t
                    ON q.business_id <> t.business_id
            ) ranked
            WHERE rn <= 5
            """
        )

    # mode == "nearest" (Spark 4.2 EXACT NEAREST k BY DISTANCE)
    return spark.sql(
        f"""
        SELECT
            business_id,
            postal_code,
            stars,
            neighbor_stars,
            distance_km
        FROM (
            SELECT
                q.business_id,
                q.postal_code,
                q.stars,
                t.business_id AS neighbor_id,
                t.stars AS neighbor_stars,
                {HAVERSINE_EXPR} AS distance_km
            FROM pa_restaurants q
            JOIN pa_restaurants t
            EXACT NEAREST 6 BY DISTANCE {HAVERSINE_EXPR}
        ) nn
        WHERE business_id <> neighbor_id
        """
    )


def build_per_restaurant_sql(spark, neighbors_df):
    neighbors_df.createOrReplaceTempView("nn_pairs")
    return spark.sql(
        """
        SELECT
            business_id,
            postal_code,
            stars,
            AVG(distance_km) AS nn_avg_distance_km,
            AVG(neighbor_stars) AS nn_avg_stars
        FROM nn_pairs
        GROUP BY business_id, postal_code, stars
        """
    )


def main():
    parser = argparse.ArgumentParser(
        description="Query 4: 5-nearest PA restaurants (Haversine)"
    )
    parser.add_argument(
        "--mode", choices=["standard", "nearest"], required=True
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName(f"Query 4 - {args.mode}")
        .getOrCreate()
    )

    try:
        sc = spark.sparkContext
        sc.setJobGroup("q4-setup", "Query 4 setup")
        t_setup_start = time.perf_counter()

        pa_df = load_pa_restaurants(spark)
        pa_df.createOrReplaceTempView("pa_restaurants")

        neighbors_df = build_neighbors_sql(spark, args.mode)
        per_rest_df = build_per_restaurant_sql(spark, neighbors_df)
        per_rest_df.createOrReplaceTempView("per_restaurant")

        zip_df = spark.sql(
            """
            SELECT
                postal_code,
                COUNT(*) AS restaurant_count,
                AVG(nn_avg_distance_km) AS avg_nn_distance_km,
                AVG(stars) AS avg_stars,
                AVG(nn_avg_stars) AS avg_nn_stars
            FROM per_restaurant
            GROUP BY postal_code
            ORDER BY restaurant_count DESC, postal_code ASC
            """
        )

        # Single-pass computation of Pearson correlation alongside zip summary
        # We run both from the same logical plan (no cache between modes)
        combined_df = spark.sql(
            """
            SELECT
                'zip' AS row_type,
                postal_code,
                COUNT(*) AS restaurant_count,
                AVG(nn_avg_distance_km) AS avg_nn_distance_km,
                AVG(stars) AS avg_stars,
                AVG(nn_avg_stars) AS avg_nn_stars,
                CAST(NULL AS DOUBLE) AS pearson_corr
            FROM per_restaurant
            GROUP BY postal_code

            UNION ALL

            SELECT
                'corr' AS row_type,
                CAST(NULL AS STRING) AS postal_code,
                COUNT(*) AS restaurant_count,
                CAST(NULL AS DOUBLE) AS avg_nn_distance_km,
                CAST(NULL AS DOUBLE) AS avg_stars,
                CAST(NULL AS DOUBLE) AS avg_nn_stars,
                CORR(stars, nn_avg_stars) AS pearson_corr
            FROM per_restaurant
            """
        )

        setup_seconds = time.perf_counter() - t_setup_start

        sc.setJobGroup("q4-collect", "Query 4 timed collect")
        t_action_start = time.perf_counter()
        raw_rows = combined_df.collect()
        action_seconds = time.perf_counter() - t_action_start

        total_seconds = setup_seconds + action_seconds

        zip_rows = []
        pearson_corr = None
        total_restaurants = 0

        for r in raw_rows:
            if r["row_type"] == "corr":
                pearson_corr = float(r["pearson_corr"]) if r["pearson_corr"] is not None else None
                total_restaurants = int(r["restaurant_count"])
            else:
                zip_rows.append(
                    {
                        "postal_code": r["postal_code"],
                        "restaurant_count": int(r["restaurant_count"]),
                        "avg_nn_distance_km": float(r["avg_nn_distance_km"]),
                        "avg_stars": float(r["avg_stars"]),
                        "avg_nn_stars": float(r["avg_nn_stars"]),
                    }
                )

        zip_rows.sort(key=lambda x: (-x["restaurant_count"], x["postal_code"] or ""))

        plan_text = capture_formatted_plan(combined_df)
        zip_plan_text = capture_formatted_plan(zip_df)

        metrics = {
            "query": "q4",
            "mode": args.mode,
            "application_id": sc.applicationId,
            "event_log_dir": spark.conf.get("spark.eventLog.dir"),
            "setup_seconds": round(setup_seconds, 6),
            "action_seconds": round(action_seconds, 6),
            "total_seconds": round(total_seconds, 6),
            "restaurant_count": total_restaurants,
            "zip_count": len(zip_rows),
            "pearson_corr": round(pearson_corr, 6) if pearson_corr is not None else None,
            "driver_memory": spark.conf.get("spark.driver.memory"),
            "executor_cores": spark.conf.get("spark.executor.cores"),
            "executor_memory": spark.conf.get("spark.executor.memory"),
            "total_executor_cores": spark.conf.get("spark.cores.max"),
            "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
            "aqe_enabled": spark.conf.get("spark.sql.adaptive.enabled"),
        }

        print(f"=== Query 4 ({args.mode}) ===")
        print(
            f"Restaurants: {total_restaurants} | Zips: {len(zip_rows)} | "
            f"Pearson r: {metrics['pearson_corr']}"
        )
        print(
            f"setup={metrics['setup_seconds']:.3f}s | "
            f"action={metrics['action_seconds']:.3f}s | "
            f"total={metrics['total_seconds']:.3f}s"
        )
        print(
            f"{'postal_code':<12} {'#':>6} {'avg_dist_km':>12} "
            f"{'avg_stars':>10} {'avg_nn_stars':>13}"
        )
        for z in zip_rows[:10]:
            pc = z["postal_code"] or "NULL"
            print(
                f"{pc:<12} {z['restaurant_count']:>6} "
                f"{z['avg_nn_distance_km']:>12.4f} {z['avg_stars']:>10.4f} "
                f"{z['avg_nn_stars']:>13.4f}"
            )

        run_dir_env = os.environ.get("ADVDB_RUN_DIR")
        if run_dir_env:
            run_dir = Path(run_dir_env)
            run_dir.mkdir(parents=True, exist_ok=True)
            prefix = f"q4-{args.mode}"
            (run_dir / f"{prefix}.rows.json").write_text(
                json.dumps(
                    {"pearson_corr": pearson_corr, "zips": zip_rows},
                    indent=2,
                    ensure_ascii=False,
                )
                + "\n",
                encoding="utf-8",
                )
            (run_dir / f"{prefix}.plan.txt").write_text(
                "=== COMBINED PLAN ===\n"
                + plan_text
                + "\n=== ZIP SUMMARY PLAN ===\n"
                + zip_plan_text,
                encoding="utf-8",
                )
            (run_dir / f"{prefix}.metrics.json").write_text(
                json.dumps(metrics, indent=2, ensure_ascii=False) + "\n",
                encoding="utf-8",
                )
            print(f"Saved outputs to {run_dir}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()