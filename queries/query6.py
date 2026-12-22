import os
from time import perf_counter

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import ArrayType, FloatType

from benchmark_q0 import write_artifacts
from config import PARQUET_DIR


SEEDS = ("pizza", "sushi", "coffee", "vegan", "museum")
WORD_SIMILARITY = "vector_cosine_similarity(q.vec, g.vec)"
CATEGORY_SIMILARITY = "vector_cosine_similarity(q.vec, c.vec)"
# The name breaks cosine ties, including at the top-k boundary.
WORD_NEAREST_JOIN = f"""
    JOIN q6_glove g EXACT NEAREST 11 BY SIMILARITY struct({WORD_SIMILARITY}, g.word)
"""


def category_vectors(business, glove):
    categories = (
        business.select("business_id", F.explode(F.split("categories", ",")).alias("category"))
        .withColumn("category", F.regexp_replace("category", r"(?U)^\s+|\s+$", ""))
        .filter(F.col("category") != "")
        .groupBy("category")
        .agg(F.count_distinct("business_id").alias("business_count"))
    )
    tokens = categories.withColumn(
        "word",
        F.explode_outer(F.regexp_extract_all(F.lower("category"), F.lit(r"\p{L}+"), 0)),
    )
    # Missing tokens have null vectors. vector_avg skips them and returns null for an all-null group.
    return tokens.join(glove, "word", "left").groupBy("category", "business_count").agg(
        F.expr("vector_avg(vec)").alias("vec")
    )


def nearest_words(spark):
    return spark.sql(f"""
        WITH candidates AS (
            SELECT q.word, g.word AS neighbor, {WORD_SIMILARITY} AS similarity
            FROM q6_seeds q
            {WORD_NEAREST_JOIN}
            WHERE g.word <> q.word
        ), ranked AS (
            SELECT word, row_number() OVER (
                PARTITION BY word ORDER BY similarity DESC, neighbor DESC
            ) AS rank, neighbor, similarity
            FROM candidates
        )
        SELECT word, rank, neighbor, similarity
        FROM ranked WHERE rank <= 10
        ORDER BY word, rank
    """)


def nearest_categories(spark):
    return spark.sql(f"""
        SELECT q.word, row_number() OVER (
            PARTITION BY q.word ORDER BY {CATEGORY_SIMILARITY} DESC, c.category DESC
        ) AS rank, c.category, {CATEGORY_SIMILARITY} AS similarity, c.business_count
        FROM q6_seeds q
        JOIN (SELECT * FROM q6_categories WHERE vec IS NOT NULL) c
            EXACT NEAREST 5 BY SIMILARITY struct({CATEGORY_SIMILARITY}, c.category)
        ORDER BY word, rank
    """)


def compare_pizza(spark, nearest_join):
    return spark.sql(f"""
        SELECT g.word AS neighbor, {WORD_SIMILARITY} AS similarity
        FROM (SELECT * FROM q6_seeds WHERE word = 'pizza') q
        {nearest_join}
        WHERE g.word <> q.word
        ORDER BY similarity DESC, neighbor DESC
        LIMIT 10
    """)


def main():
    spark = SparkSession.builder.appName("Q6: GloVe nearest neighbors").getOrCreate()
    try:
        business = spark.read.parquet(str(PARQUET_DIR / "business")).select("business_id", "categories")
        glove = spark.read.parquet(str(PARQUET_DIR / "glove")).select("word", "vec")
        vector_type = glove.schema["vec"].dataType
        if not isinstance(vector_type, ArrayType) or not isinstance(vector_type.elementType, FloatType):
            raise TypeError("Q6 expects the Q0 GloVe vec column to be ARRAY<FLOAT>")

        glove.createOrReplaceTempView("q6_glove")
        glove.filter(F.col("word").isin(*SEEDS)).createOrReplaceTempView("q6_seeds")
        categories = category_vectors(business, glove).cache()
        categories.createOrReplaceTempView("q6_categories")
        coverage = categories.agg(
            F.count("*").alias("category_count"),
            F.count("vec").alias("embedded_count"),
            F.count_if(F.col("vec").isNull()).alias("unembedded_count"),
        )
        outputs = {
            "q6-words": nearest_words(spark),
            "q6-pizza-nearest": compare_pizza(spark, WORD_NEAREST_JOIN),
            "q6-pizza-order-limit": compare_pizza(spark, "CROSS JOIN q6_glove g"),
            "q6-categories": nearest_categories(spark),
            "q6-category-coverage": coverage,
        }
        run_dir = os.environ.get("ADVDB_RUN_DIR")
        context = spark.sparkContext
        conf = context.getConf()
        for name, query in outputs.items():
            context.setJobGroup(name, name)
            started = perf_counter()
            rows = query.collect()
            action_seconds = perf_counter() - started
            write_artifacts(name, run_dir, query, rows, {
                "application_id": context.applicationId,
                "spark_version": spark.version,
                "master": context.master,
                "executor_cores": conf.get("spark.executor.cores"),
                "executor_memory": conf.get("spark.executor.memory"),
                "total_executor_cores": conf.get("spark.cores.max"),
                "event_log_dir": conf.get("spark.eventLog.dir"),
                "row_count": len(rows),
                "action_seconds": action_seconds,
            })
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
