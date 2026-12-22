"""Prepare hand-calculated Q3 input or verify saved runner artifacts."""

import argparse
import json
from pathlib import Path

from verify_q1 import check_rows


def create_fixture(root):
    tables = {
        "user": [
            dict(user_id="mixed", yelping_since="2018-01-01", elite="2019,20,20,2021"),
            dict(user_id="elite", yelping_since="2019-01-01", elite="20,20"),
            dict(user_id="ordinary", yelping_since="2019-03-01", elite=None),
            dict(user_id="silent", yelping_since="2019-02-01", review_count=9),
            dict(user_id="only_silent", yelping_since="2020-01-01", elite="2020"),
            dict(user_id="later", yelping_since="2021-01-01", elite=" 2021 "),
        ],
        "business": [
            dict(business_id="b", stars=4.0),
            dict(business_id="c", stars=2.5),
        ],
        "review": [
            dict(review_id="1", user_id="elite", business_id="b", date="2020-04-01", stars=5),
            dict(review_id="2", user_id="elite", business_id="c", date="2021-04-01", stars=2),
            dict(review_id="3", user_id="ordinary", business_id="b", date="2020-06-01", stars=3),
            dict(review_id="4", user_id="later", business_id="missing", date="2021-06-01", stars=4),
            dict(review_id="5", user_id="missing", business_id="b", date="2021-06-01", stars=1),
            dict(review_id="6", user_id="mixed", business_id="b", date="2019-04-01", stars=3),
            dict(review_id="7", user_id="mixed", business_id="b", date="2020-04-01", stars=5),
            dict(review_id="8", user_id="mixed", business_id="b", date="2021-04-01", stars=4),
            dict(review_id="9", user_id="mixed", business_id="b", date="2022-04-01", stars=2),
        ],
    }
    raw = root / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    for name, rows in tables.items():
        with (raw / f"yelp_academic_dataset_{name}.json").open("x", encoding="utf-8") as output:
            for row in rows:
                output.write(json.dumps(row) + "\n")


def read(directory, name):
    return json.loads((directory / f"{name}.json").read_text(encoding="utf-8"))


def verify_audit(directory):
    rows = read(directory, "q3.rows")
    metrics = read(directory, "q3.metrics")
    audit_metrics = read(directory, "q3-audit.metrics")
    audit, = read(directory, "q3-audit.rows")
    assert rows and metrics["row_count"] == len(rows), metrics
    assert metrics["api"] == "dataframe" and metrics.get("hint", "default") == "default", metrics
    assert metrics["application_id"] and metrics["application_id"] == audit_metrics["application_id"], audit_metrics
    assert audit["user_rows"] == audit["distinct_user_ids"], audit
    assert audit["business_rows"] == audit["distinct_business_ids"], audit
    assert audit["review_rows_after_lookup"] == audit["distinct_review_ids"], audit
    total = sum(row["review_count"] for row in rows)
    assert total == audit["review_rows_after_lookup"] - audit["reviews_without_author"], audit
    never = sum(row["never_reviewed_user_count"] for row in rows)
    assert never == audit["user_rows"] - audit["users_with_reviews"], audit
    return audit, total, never


def verify(dataframe, sql, fixture):
    results = []
    metrics = []
    for api, directory in (("dataframe", dataframe), ("sql", sql)):
        run = read(directory, "q3.metrics")
        rows = read(directory, "q3.rows")
        assert run["api"] == api and run["application_id"], run
        assert run["row_count"] == len(rows), run
        assert "Physical Plan" in (directory / "q3.plan.txt").read_text(encoding="utf-8")
        years = [row["signup_year"] for row in rows]
        assert years == sorted(set(years), key=lambda year: (year is not None, year)), years
        results.append(rows)
        metrics.append(run)
        print(f"{api} {run['application_id']} {directory}")

    check_rows(*results)
    if fixture:
        expected = [
            dict(signup_year=2018, review_count=4, avg_review_stars=3.5,
                 avg_review_minus_business_stars=-0.5, elite_review_percentage=75.0,
                 never_reviewed_user_count=0),
            dict(signup_year=2019, review_count=3, avg_review_stars=10 / 3,
                 avg_review_minus_business_stars=-0.5 / 3, elite_review_percentage=100 / 3,
                 never_reviewed_user_count=1),
            dict(signup_year=2020, review_count=0, avg_review_stars=None,
                 avg_review_minus_business_stars=None, elite_review_percentage=None,
                 never_reviewed_user_count=1),
            dict(signup_year=2021, review_count=1, avg_review_stars=4.0,
                 avg_review_minus_business_stars=None, elite_review_percentage=100.0,
                 never_reviewed_user_count=0),
        ]
        for rows in results:
            check_rows(rows, expected)
        print("Both APIs matched the hand-calculated fixture")
    else:
        assert metrics[0]["application_id"] != metrics[1]["application_id"], metrics
        for run in metrics:
            assert run["master"].startswith("spark://"), run
            assert (run["executor_cores"], run["executor_memory"], run["total_executor_cores"]) == ("1", "2g", "4"), run
        audit, total, never = verify_audit(dataframe)
        print(f"Full-data parity across {len(results[0])} cohorts, {total:,} reviews, and {never:,} users without reviews")
        print(json.dumps(audit, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    fixture = commands.add_parser("fixture")
    fixture.add_argument("data_dir", type=Path)
    baseline = commands.add_parser("baseline", help="Validate an audited DataFrame baseline")
    baseline.add_argument("run_dir", type=Path)
    check = commands.add_parser("check")
    check.add_argument("dataframe_dir", type=Path)
    check.add_argument("sql_dir", type=Path)
    check.add_argument("--fixture", action="store_true")
    args = parser.parse_args()
    if args.command == "fixture":
        create_fixture(args.data_dir)
    elif args.command == "baseline":
        verify_audit(args.run_dir)
    else:
        verify(args.dataframe_dir, args.sql_dir, args.fixture)


if __name__ == "__main__":
    main()
