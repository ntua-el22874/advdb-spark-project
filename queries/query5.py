import argparse
import os
from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession, functions as F

from benchmark_q0 import write_artifacts
from config import PARQUET_DIR


MIN_RESTAURANTS = 20
GROUP_SIZE = 10
TOP_CODED_INCOME = 250001
METRICS = ("restaurants_per_1000", "avg_price_range", "avg_weekly_hours", "avg_review_stars")
HOURS_PATTERN = r"^([01]?\d|2[0-3]):[0-5]?\d-([01]?\d|2[0-3]):[0-5]?\d$"


def is_open_restaurant():
    is_restaurant = F.array_contains(F.split("categories", r",\s*"), "Restaurants")
    return F.coalesce((F.col("is_open") == 1) & is_restaurant, F.lit(False))


def opening_minutes(value):
    """Minutes for one day's "H:M-H:M", or null if it is malformed."""
    parts = F.split(value, "[:-]")
    start = parts[0].try_cast("int") * 60 + parts[1].try_cast("int")
    end = parts[2].try_cast("int") * 60 + parts[3].try_cast("int")
    # A closing time at or before opening falls on the next day, so 0:0-0:0 is 24 hours.
    return F.when(value.rlike(HOURS_PATTERN), end - start + F.when(end <= start, 1440).otherwise(0))


def open_restaurants(business):
    price = F.try_variant_get("attributes", "$.RestaurantsPriceRange2", "int")
    days = F.map_values(F.try_variant_get("hours", "$", "map<string,string>"))
    # Unlisted days add nothing. No hours at all, or a malformed day, leaves the week unknown.
    minutes = F.aggregate(days, F.lit(0), lambda total, day: total + opening_minutes(day))
    return business.filter(is_open_restaurant()).select(
        "business_id",
        F.col("postal_code").alias("zcta"),
        F.when(price.between(1, 4), price).alias("price_range"),
        F.when(F.size(days) > 0, minutes / 60).alias("weekly_hours"),
    )


def zip_metrics(business, reviews, acs):
    restaurants = open_restaurants(business)
    # Negative estimates are Census missing-value codes. Top-coded 250001 stays in.
    valid_acs = acs.filter((F.col("median_household_income") >= 0) & (F.col("population") > 0))
    zips = (
        restaurants.groupBy("zcta").agg(
            F.count("*").alias("restaurant_count"),
            F.avg("price_range").alias("avg_price_range"),
            F.count("price_range").alias("priced_restaurant_count"),
            F.avg("weekly_hours").alias("avg_weekly_hours"),
            F.count("weekly_hours").alias("restaurants_with_hours_count"),
        )
        .filter(F.col("restaurant_count") >= MIN_RESTAURANTS)
        .join(valid_acs, "zcta")
    )
    stars = (
        reviews.filter(F.col("year").between(2017, 2019)).select("business_id", "stars")
        .join(restaurants.select("business_id", "zcta"), "business_id")
        .groupBy("zcta").agg(
            F.avg("stars").alias("avg_review_stars"),
            F.count("stars").alias("review_count"),
        )
    )
    return zips.join(stars, "zcta", "left").select(
        "zcta", "median_household_income", "population", "restaurant_count",
        (1000 * F.col("restaurant_count") / F.col("population")).alias("restaurants_per_1000"),
        "avg_price_range", "priced_restaurant_count",
        "avg_weekly_hours", "restaurants_with_hours_count",
        "avg_review_stars", F.coalesce("review_count", F.lit(0)).alias("review_count"),
    )


def income_correlation(metric):
    """Pearson r, or null when either side is constant. ANSI mode makes corr() fail there."""
    income = F.when(F.col(metric).isNotNull(), F.col("median_household_income"))
    return F.try_divide(F.covar_pop(income, metric), F.stddev_pop(income) * F.stddev_pop(metric))


def income_correlations(zips):
    ranks = {
        "highest_10": F.expr("row_number() OVER (ORDER BY median_household_income DESC, zcta)"),
        "lowest_10": F.expr("row_number() OVER (ORDER BY median_household_income, zcta)"),
    }
    ranked = zips.select("median_household_income", *METRICS, *(rank.alias(name) for name, rank in ranks.items()))
    groups = F.array_compact(F.array(
        F.lit("all"), *(F.when(F.col(name) <= GROUP_SIZE, F.lit(name)) for name in ranks),
    ))
    return ranked.withColumn("zip_group", F.explode(groups)).groupBy("zip_group").agg(
        F.count("*").alias("zip_count"),
        *(income_correlation(metric).alias(f"corr_income_{metric}") for metric in METRICS),
    ).orderBy("zip_group")


def postal_code_audit(business, acs):
    """Assign every business postal code one matching outcome."""
    codes = business.groupBy("postal_code").agg(
        F.count("*").alias("businesses"),
        F.count_if(is_open_restaurant()).alias("open_restaurants"),
    ).join(acs, F.col("postal_code") == F.col("zcta"), "left")
    income, population = F.col("median_household_income"), F.col("population")
    outcome = (
        F.when(F.coalesce(F.trim("postal_code"), F.lit("")) == "", "missing_code")
        .when(~F.col("postal_code").rlike(r"^\d{5}$"), "not_five_digits")
        .when(F.col("zcta").isNull(), "not_in_acs")
        .when(F.coalesce(income < 0, F.lit(True)) | F.coalesce(population < 0, F.lit(True)), "acs_no_estimate")
        .when(population == 0, "acs_zero_population")
        .otherwise("matched")
    )
    candidate = F.col("open_restaurants") >= MIN_RESTAURANTS
    return codes.withColumn("outcome", outcome).groupBy("outcome").agg(
        F.sum("businesses").alias("businesses"),
        F.sum("open_restaurants").alias("open_restaurants"),
        F.count("*").alias("codes"),
        F.count_if(F.col("open_restaurants") > 0).alias("codes_with_open_restaurants"),
        F.count_if(candidate).alias("codes_with_20_open_restaurants"),
        F.count_if(candidate & (income == TOP_CODED_INCOME)).alias("eligible_codes_at_250001"),
    ).orderBy("outcome")


def input_audit(business, acs):
    income, population = F.col("median_household_income"), F.col("population")
    acs_summary = acs.agg(
        F.count("*").alias("acs_rows"),
        F.count_distinct("zcta").alias("distinct_zctas"),
        F.count_if((income < 0) | (population < 0)).alias("acs_rows_with_special_codes"),
        F.count_if(population == 0).alias("acs_rows_with_zero_population"),
        F.count_if((population == 0) & (income < 0)).alias("acs_rows_with_both"),
        F.count_if(income == TOP_CODED_INCOME).alias("acs_rows_at_250001"),
    )
    days = F.map_values(F.try_variant_get("hours", "$", "map<string,string>"))
    price = F.try_variant_get("attributes", "$.RestaurantsPriceRange2", "string")
    restaurants = business.filter(is_open_restaurant())
    restaurant_summary = restaurants.agg(
        F.count("*").alias("open_restaurants"),
        F.count_distinct("business_id").alias("distinct_open_restaurants"),
        F.count_if(F.coalesce(~price.isin("1", "2", "3", "4"), F.lit(True))).alias("without_valid_price"),
        F.count_if(days.isNull() | (F.size(days) == 0)).alias("without_hours"),
        F.count_if(F.exists(days, lambda day: opening_minutes(day).isNull())).alias("with_malformed_hours"),
        F.sum(F.size(days)).alias("listed_days"),
        F.count_if(F.forall(days, lambda day: day == "0:0-0:0") & (F.size(days) == 7)).alias("open_24_7"),
        F.schema_of_variant_agg("hours").alias("hours_schema"),
    )
    # Keep one row for an empty hours object so it contributes zero to the tally.
    hours = restaurants.select(F.when(days.isNotNull(), F.col("hours")).alias("listed_hours"))
    entries = business.sparkSession.tvf.variant_explode(F.col("listed_hours").outer())
    midnight_days = hours.lateralJoin(entries, how="left").agg(
        F.sum(F.when(
            F.col("listed_hours").isNotNull(),
            F.col("value").try_cast("string").eqNullSafe(F.lit("0:0-0:0")).cast("long"),
        )).alias("days_at_0_0_0_0"),
    )
    return acs_summary.crossJoin(restaurant_summary).crossJoin(midnight_days)


def main():
    parser = argparse.ArgumentParser(description="Q5 ZIP code income and restaurant statistics")
    parser.add_argument("--audit", action="store_true", help="Record exclusions and input coverage after the query")
    args = parser.parse_args()
    run_dir = os.environ.get("ADVDB_RUN_DIR")
    spark = (
        SparkSession.builder.appName("Q5: income correlations")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        business, reviews, acs = [
            spark.read.parquet(str(PARQUET_DIR / name)) for name in ("business", "reviews", "acs")
        ]
        zips = zip_metrics(business, reviews, acs)
        # The correlation action covers the whole query, so time that one.
        outputs = [
            ("q5-correlations", income_correlations(zips)),
            ("q5-zips", zips.orderBy("zcta")),
        ]
        if args.audit:
            outputs += [
                ("q5-postal-codes", postal_code_audit(business, acs)),
                ("q5-inputs", input_audit(business, acs)),
            ]
        context = spark.sparkContext
        conf = context.getConf()
        for name, query in outputs:
            context.setJobGroup(name, name)
            started = perf_counter()
            rows = query.collect()
            action_seconds = perf_counter() - started
            write_artifacts(name, run_dir, query, rows, {
                "application_id": context.applicationId,
                "master": context.master,
                "executor_cores": conf.get("spark.executor.cores"),
                "executor_memory": conf.get("spark.executor.memory"),
                "total_executor_cores": conf.get("spark.cores.max"),
                "aqe": spark.conf.get("spark.sql.adaptive.enabled") == "true",
                "row_count": len(rows),
                "action_seconds": action_seconds,
            })
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
