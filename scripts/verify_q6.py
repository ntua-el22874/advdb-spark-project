import argparse
import json
import math
from collections import defaultdict
from heapq import heappush, heapreplace, nlargest
from itertools import groupby
from operator import mul
from pathlib import Path


SEEDS = ("pizza", "sushi", "coffee", "vegan", "museum")
TOLERANCE = 1e-6
FIXTURE_WORDS = {
    "pizza": (1, 0), "sushi": (0, 1), "coffee": (-1, 0), "vegan": (0, -1), "museum": (1, 1),
    "pie": (8, 1), "slices": (4, 1), "cheese": (3, 1), "blend": (2, 1), "art": (1, 2),
    "tea": (-2, 1), "café": (-4, 1), "gallery": (1, 4), "roll": (1, 5), "bean": (-5, -1),
    "greens": (1, -4), "broth": (-1, 5), "24": (-1, -1),
}
FIXTURE_BUSINESSES = [
    ("b1", "Pizza, Pizza, Pizza 24/7 ZZQNOPE, COFFEE & Tea"),
    ("b2", "Pizza, COFFEE & Tea, Sushi-Roll, Café"),
    ("b3", "Vegan/Greens, Museum + Art, Café-COFFEE, Pizza Pizza Tea"),
    ("b4", "Sushi-Roll, ZZQNOPE 123, 123 !"),
    ("b5", " , "),
    ("b6", None),
]
# The explicit sums and divisors show which token occurrences contribute to each mean.
FIXTURE_CATEGORIES = {
    "Pizza": ((1, 0), 2),
    "Pizza 24/7 ZZQNOPE": ((1, 0), 1),
    "COFFEE & Tea": ((-3 / 2, 1 / 2), 2),
    "Sushi-Roll": ((1 / 2, 6 / 2), 2),
    "Café": ((-4, 1), 1),
    "Vegan/Greens": ((1 / 2, -5 / 2), 1),
    "Museum + Art": ((2 / 2, 3 / 2), 1),
    "Café-COFFEE": ((-5 / 2, 1 / 2), 1),
    "Pizza Pizza Tea": ((0, 1 / 3), 1),
}


def write_fixture(data_dir):
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("Q6: write Parquet fixture").getOrCreate()
    try:
        words = [(word, list(map(float, vec))) for word, vec in FIXTURE_WORDS.items()]
        spark.createDataFrame(words, "word STRING, vec ARRAY<FLOAT>").write.parquet(
            str(data_dir / "parquet" / "glove")
        )
        spark.createDataFrame(FIXTURE_BUSINESSES, "business_id STRING, categories STRING").write.parquet(
            str(data_dir / "parquet" / "business")
        )
    finally:
        spark.stop()


def reference_categories(raw_dir):
    counts = defaultdict(set)
    with (raw_dir / "yelp_academic_dataset_business.json").open(encoding="utf-8") as source:
        for line in source:
            row = json.loads(line)
            for value in (row["categories"] or "").split(","):
                if category := value.strip():
                    counts[category].add(row["business_id"])
    return counts


def glove_rows(raw_dir):
    with (raw_dir / "glove.6B.100d.txt").open(encoding="utf-8") as source:
        for line in source:
            word, values = line.split(maxsplit=1)
            yield word, values


def reference_words(raw_dir, wanted):
    return {
        word: tuple(map(float, values.split()))
        for word, values in glove_rows(raw_dir)
        if word in wanted
    }


def best_words(words, seeds):
    seed_norms = {seed: math.hypot(*seeds[seed]) for seed in SEEDS}
    best = {seed: [] for seed in SEEDS}
    for word, vec in words:
        norm = math.hypot(*vec)
        for seed, top in best.items():
            if word == seed:
                continue
            match = (sum(map(mul, vec, seeds[seed])) / (norm * seed_norms[seed]), word)
            if len(top) < 10:
                heappush(top, match)
            elif match > top[0]:
                heapreplace(top, match)
    return {seed: sorted(top, reverse=True) for seed, top in best.items()}


def reference_from_raw(raw_dir):
    counts = reference_categories(raw_dir)
    tokens = {
        name: ["".join(chars) for letters, chars in groupby(name.lower(), str.isalpha) if letters]
        for name in counts
    }
    wanted = set(SEEDS).union(token for words in tokens.values() for token in words)
    vectors = reference_words(raw_dir, wanted)
    categories = {}
    for name, words in tokens.items():
        present = [vectors[word] for word in words if word in vectors]
        if present:
            mean = tuple(sum(axis) / len(present) for axis in zip(*present))
            categories[name] = (mean, len(counts[name]))
    words = ((word, tuple(map(float, values.split()))) for word, values in glove_rows(raw_dir))
    return best_words(words, vectors), vectors, categories, sorted(counts.keys() - categories.keys())


def check_ranks(actual, expected, label):
    assert len(actual) == sum(map(len, expected.values())), label
    for seed, best in expected.items():
        rows = [row for row in actual if row["word"] == seed]
        assert [row["rank"] for row in rows] == list(range(1, len(best) + 1)), (label, seed, rows)
        assert len({row[label] for row in rows}) == len(best), (label, seed, rows)
        assert {row[label] for row in rows} == {name for _, name in best}, (label, seed, rows, best)
        expected_scores = {name: score for score, name in best}
        for row, (rank_score, _) in zip(rows, best):
            assert math.isclose(row["similarity"], expected_scores[row[label]], abs_tol=TOLERANCE), row
            assert math.isclose(row["similarity"], rank_score, abs_tol=TOLERANCE), row


def check(run_dir, raw_dir):
    def rows(name):
        return json.loads((run_dir / f"q6-{name}.rows.json").read_text(encoding="utf-8"))

    if raw_dir:
        expected_words, vectors, categories, unembedded = reference_from_raw(raw_dir)
    else:
        vectors = FIXTURE_WORDS
        expected_words = best_words(vectors.items(), vectors)
        categories = FIXTURE_CATEGORIES
        unembedded = ["123 !", "ZZQNOPE 123"]

    expected_categories = {
        seed: nlargest(5, (
            (sum(map(mul, vectors[seed], vec)) / (math.hypot(*vectors[seed]) * math.hypot(*vec)), name)
            for name, (vec, _) in categories.items()
        ))
        for seed in SEEDS
    }
    words = rows("words")
    check_ranks(words, expected_words, "neighbor")
    assert all(row["word"] != row["neighbor"] for row in words)
    nearest = rows("pizza-nearest")
    baseline = rows("pizza-order-limit")
    assert nearest == baseline == [
        {"neighbor": row["neighbor"], "similarity": row["similarity"]}
        for row in words if row["word"] == "pizza"
    ], (nearest, baseline)

    category_rows = rows("categories")
    check_ranks(category_rows, expected_categories, "category")
    assert all(row["business_count"] == categories[row["category"]][1] for row in category_rows)
    assert rows("category-coverage") == [{
        "category_count": len(categories) + len(unembedded),
        "embedded_count": len(categories),
        "unembedded_count": len(unembedded),
    }]
    print(f"Verified {len(words)} word ranks and {len(category_rows)} category ranks with business counts.")
    print(f"Pizza: both plans returned the same {len(nearest)} words in order with identical cosine scores.")
    print(f"Embedded {len(categories)} categories. Unembedded ({len(unembedded)}): {', '.join(unembedded)}")


def main():
    parser = argparse.ArgumentParser(description="Write or check the Q6 fixture and verify the full output")
    commands = parser.add_subparsers(dest="command", required=True)
    fixture = commands.add_parser("fixture")
    fixture.add_argument("data_dir", type=Path)
    verify = commands.add_parser("check")
    verify.add_argument("run_dir", type=Path)
    verify.add_argument("--raw-dir", type=Path, help="Check against full raw inputs instead of the fixture")
    args = parser.parse_args()
    if args.command == "fixture":
        write_fixture(args.data_dir)
    else:
        check(args.run_dir, args.raw_dir)


if __name__ == "__main__":
    main()
