"""Salting has to be correct before it is worth timing.

A join that runs faster because it quietly drops or duplicates rows is not an
optimisation, and a benchmark that never checks would happily report the
speedup. These pin the property that makes the timing meaningful: the salted
join returns exactly the rows the plain join returns.
"""

import pytest
from pyspark.sql import functions as F

from bench.experiments import salted_join


@pytest.fixture
def skewed(spark):
    """One account owning most of both sides — a merchant-shaped hot key."""
    arrivals = spark.createDataFrame(
        [("HOT", f"in{i}", float(i)) for i in range(40)] + [("COLD", "in-c", 5.0)],
        "account string, in_txn string, in_amount double",
    )
    departures = spark.createDataFrame(
        [("HOT", f"out{i}", float(i)) for i in range(30)] + [("COLD", "out-c", 5.0)],
        "account string, out_txn string, out_amount double",
    )
    return arrivals, departures


def _rows(df):
    return sorted(
        (r.account, r.in_txn, r.out_txn) for r in df.select("account", "in_txn", "out_txn").collect()
    )


class TestSaltedJoinIsTheSameJoin:
    def test_it_returns_exactly_the_plain_join_rows(self, skewed):
        arrivals, departures = skewed
        plain = arrivals.join(departures, "account")
        assert _rows(salted_join(arrivals, departures, "account", "in_txn", 8)) == _rows(plain)

    def test_it_holds_under_a_filter_applied_after_the_join(self, skewed):
        """The real R2 join is followed by a range predicate on the pair."""
        arrivals, departures = skewed
        predicate = F.col("out_amount") >= F.col("in_amount")
        plain = arrivals.join(departures, "account").where(predicate)
        salted = salted_join(arrivals, departures, "account", "in_txn", 8).where(predicate)
        assert _rows(salted) == _rows(plain)
        assert plain.count() > 0, "fixture must actually produce matches"

    def test_one_bucket_is_the_plain_join(self, skewed):
        arrivals, departures = skewed
        assert _rows(salted_join(arrivals, departures, "account", "in_txn", 1)) == _rows(
            arrivals.join(departures, "account")
        )

    def test_no_salt_column_leaks_into_the_output(self, skewed):
        arrivals, departures = skewed
        assert not [c for c in salted_join(*skewed, "account", "in_txn", 4).columns if "salt" in c.lower()]

    def test_the_salt_is_deterministic_not_random(self, skewed):
        """`rand()` would re-draw on retry and could duplicate or drop rows.

        Deriving the bucket from a stable column keeps a re-executed task
        landing in the same bucket as the first attempt.
        """
        arrivals, departures = skewed
        first = _rows(salted_join(arrivals, departures, "account", "in_txn", 8))
        second = _rows(salted_join(arrivals, departures, "account", "in_txn", 8))
        assert first == second

    def test_it_actually_spreads_the_hot_key(self, skewed):
        """Otherwise the join is correct but pointless."""
        arrivals, _ = skewed
        from bench.experiments import _with_salt

        buckets = {r._salt for r in _with_salt(arrivals, "in_txn", 8).select("_salt").distinct().collect()}
        assert len(buckets) > 1, "every row landed in one bucket; salting would change nothing"


class TestTheMaskingArmsAreComparable:
    def test_they_compute_the_identical_hash(self, spark, tmp_path):
        """Timing two arms that compute different things measures nothing.

        The UDF arm is only a fair comparison if it produces byte-identical
        output to `sha2`; a different encoding or salt order would turn the
        benchmark into a comparison of two unrelated functions that happens to
        favour whichever one does less work.
        """
        import hashlib

        from bench.experiments import masking

        salt = "compare-salt"
        rows = [("T0", "ACC000001"), ("T1", "ACC000002"), ("T2", None)]
        lake = tmp_path / "lake"
        spark.createDataFrame(rows, "txn_id string, orig_account string").write.format("delta").mode(
            "overwrite"
        ).save(str(lake / "silver" / "transactions"))

        native = {r.txn_id: r.hashed for r in masking(spark, str(lake), salt, native=True).collect()}
        udf = {r.txn_id: r.hashed for r in masking(spark, str(lake), salt, native=False).collect()}

        assert native == udf
        assert native["T0"] == hashlib.sha256((salt + "ACC000001").encode()).hexdigest()
        assert native["T2"] is None, "a null identifier must stay null, not hash the string 'None'"


class TestSaltedAggregationIsTheSameAggregation:
    """Two-stage aggregation is the other half of salting, and the commoner half.

    You cannot replicate the small side of a `groupBy` — there isn't one. The
    technique instead aggregates per (key, salt), then folds the partials
    together. It only counts as an optimisation if the folded answer equals the
    plain one.
    """

    @pytest.fixture
    def hot_key_lake(self, spark, tmp_path):
        # 80/20, the shape `txn_type` actually has: PAYMENT is 78.65% of Silver.
        rows = [(f"T{i}", "PAYMENT" if i % 5 else "DEBIT", float(i % 97)) for i in range(500)]
        lake = tmp_path / "lake"
        spark.createDataFrame(rows, "txn_id string, txn_type string, amount double").write.format(
            "delta"
        ).mode("overwrite").save(str(lake / "silver" / "transactions"))
        return str(lake)

    def _as_dict(self, df):
        return {r.txn_type: (r.n, r.total) for r in df.collect()}

    def test_salted_and_plain_agree(self, spark, hot_key_lake):
        from bench.experiments import type_aggregation

        plain = self._as_dict(type_aggregation(spark, hot_key_lake))
        salted = self._as_dict(type_aggregation(spark, hot_key_lake, salt_buckets=16))

        assert plain.keys() == salted.keys()
        for key in plain:
            assert plain[key][0] == salted[key][0], f"row count differs for {key}"
            # Floating-point addition is not associative, so re-ordering the
            # sum can move the last bits. Exact equality would be the wrong
            # assertion here, and pretending otherwise would make this test
            # flaky rather than strict.
            assert plain[key][1] == pytest.approx(salted[key][1], rel=1e-12)

    def test_the_hot_key_really_dominates_the_fixture(self, spark, hot_key_lake):
        from bench.experiments import type_aggregation

        counts = self._as_dict(type_aggregation(spark, hot_key_lake))
        assert counts["PAYMENT"][0] / sum(v[0] for v in counts.values()) > 0.75
