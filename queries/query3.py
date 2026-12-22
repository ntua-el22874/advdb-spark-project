import argparse
import json
import os
from contextlib import redirect_stdout
from pathlib import Path
from time import perf_counter
from urllib.request import urlopen

from pyspark.sql import SparkSession, functions as F

from benchmark_q0 import write_artifacts
from config import PARQUET_DIR


JOIN_HINTS = ("BROADCAST", "MERGE", "SHUFFLE_HASH", "SHUFFLE_REPLICATE_NL")


def dataframe_query(users, reviews, business, hint=None):
    users = users.select("user_id", F.year("yelping_since").alias("signup_year"), "elite")
    tokens = F.transform(F.split("elite", ","), lambda token: F.trim(token))
    years = F.transform(tokens, lambda token: F.when(token == "20", "2020").otherwise(token))
    is_elite = F.array_contains(years, F.col("year").cast("string"))
    ratings = business.select("business_id", F.col("stars").alias("business_stars"))
    review_authors = users.hint(hint) if hint else users
    reviewed = reviews.select("user_id", "business_id", "year", "stars").join(review_authors, "user_id")
    reviewed = reviewed.join(ratings, "business_id", "left").groupBy("signup_year").agg(
        F.count("*").alias("review_count"),
        F.avg("stars").alias("avg_review_stars"),
        F.avg(F.col("stars") - F.col("business_stars")).alias("avg_review_minus_business_stars"),
        (100.0 * F.count_if(is_elite) / F.count("*")).alias("elite_review_percentage"),
    )
    never = users.join(reviews.select("user_id"), "user_id", "left_anti").groupBy("signup_year").agg(
        F.count("*").alias("never_reviewed_user_count"),
    )
    # Each side contributes at most one row per year, including a null signup year.
    return reviewed.unionByName(never, allowMissingColumns=True).groupBy("signup_year").agg(
        F.coalesce(F.max("review_count"), F.lit(0)).alias("review_count"),
        F.max("avg_review_stars").alias("avg_review_stars"),
        F.max("avg_review_minus_business_stars").alias("avg_review_minus_business_stars"),
        F.max("elite_review_percentage").alias("elite_review_percentage"),
        F.coalesce(F.max("never_reviewed_user_count"), F.lit(0)).alias("never_reviewed_user_count"),
    ).orderBy("signup_year")


def sql_query(spark, users, reviews, business, hint=None):
    for name, dataset in (("users", users), ("reviews", reviews), ("business", business)):
        dataset.createOrReplaceTempView(f"q3_{name}")
    review_hint = f"/*+ {hint}(u) */" if hint else ""
    return spark.sql(f"""
        WITH users AS (
            SELECT user_id, year(yelping_since) AS signup_year,
                   transform(split(elite, ','), token ->
                       CASE WHEN trim(token) = '20' THEN '2020' ELSE trim(token) END
                   ) AS elite_years
            FROM q3_users
        ), reviewed AS (
            SELECT {review_hint} u.signup_year, count(*) AS review_count,
                   avg(r.stars) AS avg_review_stars,
                   avg(r.stars - b.stars) AS avg_review_minus_business_stars,
                   100D * count_if(array_contains(u.elite_years, CAST(r.year AS STRING)))
                       / count(*) AS elite_review_percentage
            FROM q3_reviews r
            JOIN users u ON r.user_id = u.user_id
            LEFT JOIN q3_business b ON r.business_id = b.business_id
            GROUP BY u.signup_year
        ), never AS (
            SELECT u.signup_year, count(*) AS never_reviewed_user_count
            FROM users u
            LEFT ANTI JOIN q3_reviews r ON u.user_id = r.user_id
            GROUP BY u.signup_year
        ), cohorts AS (
            SELECT *, NULL AS never_reviewed_user_count FROM reviewed
            UNION ALL
            SELECT signup_year, NULL, NULL, NULL, NULL, never_reviewed_user_count FROM never
        )
        SELECT signup_year, coalesce(max(review_count), 0) AS review_count,
               max(avg_review_stars) AS avg_review_stars,
               max(avg_review_minus_business_stars) AS avg_review_minus_business_stars,
               max(elite_review_percentage) AS elite_review_percentage,
               coalesce(max(never_reviewed_user_count), 0) AS never_reviewed_user_count
        FROM cohorts
        GROUP BY signup_year
        ORDER BY signup_year
    """)


def audit_inputs(reviews, users, business):
    user_summary = users.agg(
        F.count("*").alias("user_rows"),
        F.count_distinct("user_id").alias("distinct_user_ids"),
        F.count_if(F.col("yelping_since").isNull()).alias("missing_signup_dates"),
        F.count_if(F.col("elite").rlike(r"(^|,)20(,|$)")).alias("users_with_short_2020_token"),
        F.count_if(F.col("elite").rlike(r"(^|,)20,20(,|$)")).alias("users_with_20_20"),
    )
    business_summary = business.agg(
        F.count("*").alias("business_rows"),
        F.count_distinct("business_id").alias("distinct_business_ids"),
    )
    authors = users.select(F.col("user_id").alias("author_id"), "yelping_since", "elite")
    ratings = business.select(F.col("business_id").alias("rated_business_id"), F.col("stars").alias("rating"))
    review_summary = (
        reviews.join(authors, reviews.user_id == authors.author_id, "left")
        .join(ratings, reviews.business_id == ratings.rated_business_id, "left")
        .agg(
            F.count("*").alias("review_rows_after_lookup"),
            F.count_distinct("review_id").alias("distinct_review_ids"),
            F.count_distinct("author_id").alias("users_with_reviews"),
            F.count_if(F.col("author_id").isNull()).alias("reviews_without_author"),
            F.count_if(F.col("rating").isNull()).alias("reviews_without_business_rating"),
            F.count_if(F.col("stars").isNull()).alias("reviews_without_stars"),
            F.count_if(F.col("year").isNull()).alias("reviews_without_year"),
            F.count_if(F.col("date") < F.col("yelping_since")).alias("reviews_before_signup"),
            F.count_if((F.col("year") == 2020) & F.col("elite").rlike(r"(^|,)20,20(,|$)"))
            .alias("reviews_in_2020_by_users_with_20_20"),
        )
    )
    return user_summary.crossJoin(business_summary).crossJoin(review_summary)


def save_ui_evidence(context, run_dir):
    ui = context.uiWebUrl
    if not ui:
        raise RuntimeError("The Spark UI is required to capture experiment evidence")
    context._jsc.sc().listenerBus().waitUntilEmpty(10000)
    api = f"{ui}/api/v1/applications/{context.applicationId}"
    for endpoint in ("jobs", "stages", "executors", "sql"):
        with urlopen(f"{api}/{endpoint}", timeout=30) as response:
            data = response.read()
        (run_dir / f"ui-{endpoint}.json").write_bytes(data)
    executions = json.loads((run_dir / "ui-sql.json").read_bytes())
    job_ids = {
        job["jobId"] for job in json.loads((run_dir / "ui-jobs.json").read_bytes())
        if job.get("jobGroup") == "q3"
    }
    for execution in executions:
        if not job_ids.intersection(execution["successJobIds"]):
            continue
        execution_id = execution["id"]
        with urlopen(f"{api}/sql/{execution_id}?planDescription=true", timeout=30) as response:
            (run_dir / f"ui-sql-{execution_id}.json").write_bytes(response.read())
        with urlopen(f"{ui}/SQL/execution/?id={execution_id}", timeout=30) as response:
            (run_dir / f"ui-sql-{execution_id}.html").write_bytes(response.read())


def main():
    parser = argparse.ArgumentParser(description="Q3 Yelp signup cohort statistics")
    parser.add_argument("--api", choices=("dataframe", "sql"), default="dataframe")
    parser.add_argument("--audit", action="store_true", help="Record input anomalies after the query")
    parser.add_argument("--hint", choices=("default", *JOIN_HINTS), default="default")
    parser.add_argument("--aqe", choices=("on", "off"))
    parser.add_argument("--explain-only", action="store_true")
    parser.add_argument("--capture-ui", action="store_true")
    args = parser.parse_args()
    if args.hint == "SHUFFLE_REPLICATE_NL" and not args.explain_only:
        parser.error("SHUFFLE_REPLICATE_NL requires --explain-only")
    run_dir = Path(os.environ["ADVDB_RUN_DIR"]) if "ADVDB_RUN_DIR" in os.environ else None
    if args.capture_ui and run_dir is None:
        parser.error("--capture-ui requires the shared runner")
    builder = (
        SparkSession.builder.appName(f"Q3: {args.api}, {args.hint}, AQE {args.aqe or 'default'}")
        .config("spark.sql.session.timeZone", "UTC")
    )
    if args.aqe:
        builder.config("spark.sql.adaptive.enabled", str(args.aqe == "on").lower())
    spark = builder.getOrCreate()
    try:
        users, reviews, business = [
            spark.read.parquet(str(PARQUET_DIR / name)) for name in ("users", "reviews", "business")
        ]
        hint = None if args.hint == "default" else args.hint
        if args.api == "dataframe":
            query = dataframe_query(users, reviews, business, hint)
        else:
            query = sql_query(spark, users, reviews, business, hint)
        context = spark.sparkContext
        conf = context.getConf()
        metrics = {
            "api": args.api,
            "hint": args.hint,
            "aqe": spark.conf.get("spark.sql.adaptive.enabled") == "true",
            "application_id": context.applicationId,
            "master": context.master,
            "executor_cores": conf.get("spark.executor.cores"),
            "executor_memory": conf.get("spark.executor.memory"),
            "total_executor_cores": conf.get("spark.cores.max"),
            "explain_only": args.explain_only,
        }
        if run_dir:
            (run_dir / "q3.run.json").write_text(json.dumps(metrics, indent=2) + "\n", encoding="utf-8")
            with (run_dir / "q3.initial.plan.txt").open("w", encoding="utf-8") as plan:
                with redirect_stdout(plan):
                    query.explain(mode="formatted")
        elif args.explain_only:
            query.explain(mode="formatted")
        if args.explain_only:
            print(json.dumps(metrics, indent=2))
            return
        context.setJobGroup("q3", f"Q3 {args.api} signup cohorts")
        started = perf_counter()
        rows = query.collect()
        write_artifacts("q3", run_dir, query, rows, {
            **metrics, "row_count": len(rows), "action_seconds": perf_counter() - started,
        })
        if args.capture_ui:
            save_ui_evidence(context, run_dir)
        if args.audit:
            context.setJobGroup("q3-audit", "Q3 input coverage and anomalies")
            audit = audit_inputs(reviews, users, business)
            write_artifacts("q3-audit", run_dir, audit, audit.collect(), metrics)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
