"""Prepare hand-calculated Q5 input or verify a saved, audited runner directory."""

import argparse
import json
import re
from math import fsum, isclose, sqrt
from pathlib import Path


METRICS = ("restaurants_per_1000", "avg_price_range", "avg_weekly_hours", "avg_review_stars")

# Eligible fixture ZIPs as (zcta, k), with income 25000k + 1, so k=10 is the top code 250001.
# The k=2 pair ties for the last highest-income place and the k=9 pair for the last
# lowest-income place. In both pairs only the smaller zcta belongs in the group.
ELIGIBLE = [
    ("08001", 1), ("08002", 2), ("19002", 2), ("19003", 3), ("19004", 4), ("19005", 5),
    ("19006", 6), ("19007", 7), ("19008", 8), ("08009", 9), ("19009", 9), ("19010", 10),
]


def create_fixture(root):
    businesses, reviews = [], []

    def add(zcta, count, **fields):
        for _ in range(count):
            businesses.append({
                "business_id": f"b{len(businesses)}", "postal_code": zcta, "is_open": 1, "stars": 3.0,
                "categories": "Food, Restaurants", "attributes": {"RestaurantsPriceRange2": "1"},
                "hours": {"Monday": "9:0-17:0"}, **fields,
            })
        return businesses[-1]["business_id"]

    def review(business_id, stars, date="2018-06-01 12:00:00"):
        reviews.append(dict(review_id=f"r{len(reviews)}", user_id="u", business_id=business_id,
                            stars=stars, useful=0, funny=0, cool=0, text="", date=date))

    for zcta, _ in ELIGIBLE:
        if zcta == "08001":
            # Year boundaries. Included stars are 5, 5, 5, 1: 4.0 per review, 3.0 per restaurant.
            first = add(zcta, 1)
            review(first, 1, "2016-12-31 23:59:59")
            review(first, 5, "2017-01-01 00:00:00")
            review(first, 5)
            review(first, 5, "2019-12-31 23:59:59")
            review(first, 1, "2020-01-01 00:00:00")
            review(add(zcta, 19), 1)
        elif zcta == "08002":
            # Only the valid prices 2 and 4 count, so the average is 3.
            for attributes in ({"RestaurantsPriceRange2": "2"}, {"RestaurantsPriceRange2": "4"},
                               {"RestaurantsPriceRange2": "5"}, {"RestaurantsPriceRange2": "None"},
                               {"WiFi": "u'free'"}):
                add(zcta, 1, attributes=attributes)
            review(add(zcta, 15, attributes=None), 2)
        elif zcta == "08009":
            # Weekly hours are 8 + 24 = 32, 7 * 24 = 168, and 2.5, so the average is 67.5.
            week = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")
            add(zcta, 1, hours={"Friday": "18:0-2:0", "Saturday": "0:0-0:0"})
            add(zcta, 1, hours={day: "0:0-0:0" for day in week})
            add(zcta, 1, hours={"Monday": "11:30-14:0"})
            review(add(zcta, 17, hours=None), 2)
        elif zcta == "19005":
            review(add(zcta, 40), 2)
            # Closed and non-restaurant businesses must not affect any metric.
            for fields in ({"is_open": 0}, {"categories": "Restaurant Supplies"}, {"categories": None}):
                review(add(zcta, 1, attributes={"RestaurantsPriceRange2": "4"}, hours=None, **fields), 5)
        else:
            review(add(zcta, 20), 2)

    # One open restaurant short of the threshold.
    add("19011", 19)
    add("19011", 1, is_open=0)
    add("19011", 1, categories="Shopping")
    # Postal codes without a usable ZCTA.
    for code, count in (("T6T 0G1", 20), ("8002", 20), ("99998", 20), ("", 1), (None, 1),
                        ("19020", 20), ("19021", 20), ("19022", 20)):
        review(add(code, count), 5)

    populations = {"19005": 40000, "19010": 10000}
    acs = [(zcta, 25000 * k + 1, populations.get(zcta, 20000)) for zcta, k in ELIGIBLE] + [
        ("19011", 300, 20000),
        ("19020", -666666666, 20000),
        ("19021", 50000, -888888888),
        ("19022", 50000, 0),
        ("00601", 250001, 100),
    ]
    raw = root / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    for name, rows in (("business", businesses), ("review", reviews), ("user", [dict(user_id="u")])):
        with (raw / f"yelp_academic_dataset_{name}.json").open("x", encoding="utf-8") as output:
            for row in rows:
                output.write(json.dumps(row) + "\n")
    with (raw / "acs_zcta.csv").open("x", encoding="utf-8") as output:
        output.write("zcta;median_household_income;population\n")
        output.writelines(f"{zcta};{income};{population}\n" for zcta, income, population in acs)


def expected_fixture():
    zips = []
    for zcta, k in sorted(ELIGIBLE):
        count = 40 if zcta == "19005" else 20
        population = {"19005": 40000, "19010": 10000}.get(zcta, 20000)
        zips.append({
            "zcta": zcta, "median_household_income": 25000 * k + 1, "population": population,
            "restaurant_count": count,
            "restaurants_per_1000": 2.0 if zcta == "19010" else 1.0,
            "avg_price_range": 3.0 if zcta == "08002" else 1.0,
            "priced_restaurant_count": 2 if zcta == "08002" else count,
            "avg_weekly_hours": 67.5 if zcta == "08009" else 8.0,
            "restaurants_with_hours_count": 3 if zcta == "08009" else count,
            "avg_review_stars": 4.0 if zcta == "08001" else 2.0,
            "review_count": 4 if zcta == "08001" else 1,
        })
    # Each metric is constant except in one ZIP, so with d = k - mean(k) for that ZIP
    # r = d / sqrt(Sxx * (n - 1) / n). For all ZIPs mean(k) = 5.5 and Sxx = 107.
    # Highest: k = 10,9,9,8,7,6,5,4,3,2, mean 6.3. Lowest: k = 1,2,2,3,4,5,6,7,8,9,
    # mean 4.7. Both have Sxx = 68.1, so Sxx * 9 / 10 = 61.29. The varying ZIP is k=10
    # for density, 2 for price, 9 for hours, and 1 for stars. A group without
    # that ZIP has a constant metric and an undefined (null) correlation.
    all_scale, ten_scale = sqrt(107 * 11 / 12), sqrt(61.29)
    correlations = [
        ("all", 12, 4.5 / all_scale, -3.5 / all_scale, 3.5 / all_scale, -4.5 / all_scale),
        ("highest_10", 10, 3.7 / ten_scale, -4.3 / ten_scale, 2.7 / ten_scale, None),
        ("lowest_10", 10, None, -2.7 / ten_scale, 4.3 / ten_scale, -3.7 / ten_scale),
    ]
    keys = ("zip_group", "zip_count", *(f"corr_income_{metric}" for metric in METRICS))
    # outcome: businesses, open restaurants, codes, codes with any, codes with 20, at 250001
    outcomes = {
        "acs_no_estimate": (40, 40, 2, 2, 2, 0),
        "acs_zero_population": (20, 20, 1, 1, 1, 0),
        "matched": (284, 279, 13, 13, 12, 1),
        "missing_code": (2, 2, 2, 2, 0, 0),
        "not_five_digits": (40, 40, 2, 2, 2, 0),
        "not_in_acs": (20, 20, 1, 1, 1, 0),
    }
    return zips, [dict(zip(keys, row)) for row in correlations], outcomes


def same(actual, expected):
    if isinstance(actual, float) and isinstance(expected, float):
        return isclose(actual, expected, rel_tol=1e-9, abs_tol=1e-9)
    return actual == expected


def check_rows(actual, expected):
    assert len(actual) == len(expected), (len(actual), len(expected))
    for row, reference in zip(actual, expected):
        assert row.keys() == reference.keys(), (row, reference)
        for key, value in reference.items():
            assert same(row[key], value), (key, row, reference)


def pearson(pairs):
    pairs = [(x, y) for x, y in pairs if y is not None]
    if not pairs:
        return None
    mean_x = fsum(x for x, _ in pairs) / len(pairs)
    mean_y = fsum(y for _, y in pairs) / len(pairs)
    sxx = fsum((x - mean_x) ** 2 for x, _ in pairs)
    syy = fsum((y - mean_y) ** 2 for _, y in pairs)
    return fsum((x - mean_x) * (y - mean_y) for x, y in pairs) / sqrt(sxx * syy) if sxx * syy else None


def verify(directory, fixture):
    def read(name, kind="rows"):
        return json.loads((directory / f"{name}.{kind}.json").read_text(encoding="utf-8"))

    names = ("q5-correlations", "q5-zips", "q5-postal-codes", "q5-inputs")
    app_ids = {read(name, "metrics")["application_id"] for name in names}
    assert len(app_ids) == 1, app_ids
    correlations, zips = read("q5-correlations"), read("q5-zips")
    outcomes = {row["outcome"]: row for row in read("q5-postal-codes")}
    inputs, = read("q5-inputs")

    plan = (directory / "q5-correlations.plan.txt").read_text(encoding="utf-8")
    pruning = [line for line in plan.splitlines() if line.startswith("PartitionFilters:") and "year" in line]
    assert pruning, "The reviews scan has no year partition filter"
    for line in pruning:
        assert re.search(r"year#\d+ >= 2017", line) and re.search(r"year#\d+ <= 2019", line), line

    codes = [row["zcta"] for row in zips]
    assert codes == sorted(set(codes)), codes
    for row in zips:
        assert re.fullmatch(r"\d{5}", row["zcta"]) and row["restaurant_count"] >= 20, row
        assert row["median_household_income"] >= 0 and row["population"] > 0, row
        assert same(row["restaurants_per_1000"], 1000 * row["restaurant_count"] / row["population"]), row
        for key, low, high in (("avg_price_range", 1, 4), ("avg_weekly_hours", 0, 168), ("avg_review_stars", 1, 5)):
            assert row[key] is None or low <= row[key] <= high, row
    # Rebuild the groups and correlations from the ZIP rows without Spark.
    groups = {
        "all": zips,
        "highest_10": sorted(zips, key=lambda row: (-row["median_household_income"], row["zcta"]))[:10],
        "lowest_10": sorted(zips, key=lambda row: (row["median_household_income"], row["zcta"]))[:10],
    }
    check_rows(correlations, [{
        "zip_group": name, "zip_count": len(rows),
        **{f"corr_income_{metric}": pearson([(row["median_household_income"], row[metric]) for row in rows])
           for metric in METRICS},
    } for name, rows in groups.items()])

    assert outcomes["matched"]["codes_with_20_open_restaurants"] == len(zips), outcomes
    assert sum(row["open_restaurants"] for row in outcomes.values()) == inputs["open_restaurants"], inputs
    assert inputs["open_restaurants"] == inputs["distinct_open_restaurants"], inputs
    assert inputs["acs_rows"] == inputs["distinct_zctas"], inputs
    top_coded = sum(row["median_household_income"] == 250001 for row in zips)
    assert top_coded == outcomes["matched"]["eligible_codes_at_250001"], outcomes

    if fixture:
        expected_zips, expected_correlations, expected_outcomes = expected_fixture()
        check_rows(zips, expected_zips)
        check_rows(correlations, expected_correlations)
        actual = {name: tuple(list(row.values())[1:]) for name, row in outcomes.items()}
        assert actual == expected_outcomes, actual
        assert (inputs["acs_rows"], inputs["acs_rows_with_special_codes"],
                inputs["acs_rows_with_zero_population"], inputs["acs_rows_at_250001"]) == (17, 2, 1, 2), inputs
        print("Matched the hand-calculated fixture")

    print(f"{app_ids.pop()} {directory}")
    print(*pruning, sep="\n")
    for name, rows in groups.items():
        print(name, len(rows), [row["zcta"] for row in rows] if name != "all" else "")
    print("ZIPs with a missing metric", [row["zcta"] for row in zips if any(row[m] is None for m in METRICS)])
    for data in (correlations, list(outcomes.values()), inputs):
        print(json.dumps(data, indent=2))
    print("Q5 verification passed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    fixture = commands.add_parser("fixture")
    fixture.add_argument("data_dir", type=Path)
    check = commands.add_parser("check")
    check.add_argument("run_dir", type=Path)
    check.add_argument("--fixture", action="store_true")
    args = parser.parse_args()
    if args.command == "fixture":
        create_fixture(args.data_dir)
    else:
        verify(args.run_dir, args.fixture)


if __name__ == "__main__":
    main()
