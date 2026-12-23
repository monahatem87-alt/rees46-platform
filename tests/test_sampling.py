from jobs.common.sampling import add_event_date, sample_users


def _events(spark):
    rows = []
    for user in range(1, 401):
        rows += [(f"2019-10-0{1 + user % 3} 10:00:00 UTC", "view", user),
                 (f"2019-10-0{1 + user % 3} 10:05:00 UTC", "cart", user),
                 (f"2019-10-0{1 + user % 3} 10:09:00 UTC", "purchase", user)]
    rows.append(("2019-10-01 11:00:00 UTC", "view", None))
    return spark.createDataFrame(rows, "event_time string, event_type string, user_id long")


def test_sample_keeps_whole_users(spark):
    sample = sample_users(_events(spark), modulus=4)
    per_user = {r["user_id"]: r["count"] for r in sample.groupBy("user_id").count().collect()}
    # every kept user keeps all 3 events: the funnel stays complete
    assert per_user and all(c == 3 for c in per_user.values())


def test_sample_share_is_about_one_in_modulus(spark):
    kept = sample_users(_events(spark), modulus=4).select("user_id").distinct().count()
    assert 60 <= kept <= 140  # ~100 of 400 users


def test_sample_is_deterministic(spark):
    df = _events(spark)
    first = {r[0] for r in sample_users(df, 4).select("user_id").distinct().collect()}
    second = {r[0] for r in sample_users(df, 4).select("user_id").distinct().collect()}
    assert first == second


def test_sample_drops_null_users_and_modulus_one_keeps_all(spark):
    df = _events(spark)
    assert sample_users(df, 4).where("user_id is null").count() == 0
    assert sample_users(df, 1).count() == df.count()


def test_add_event_date(spark):
    df = spark.createDataFrame([("2019-10-31 23:59:59 UTC",)], "event_time string")
    assert add_event_date(df).first()["event_date"] == "2019-10-31"
