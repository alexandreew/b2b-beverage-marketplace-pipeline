import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from pipeline.spark import get_spark  # noqa: E402

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def spark():
    session = get_spark("smoke-test")
    yield session
    session.stop()


def test_delta_write_read_and_merge(spark, tmp_path):
    from delta.tables import DeltaTable

    path = str(tmp_path / "t")
    spark.createDataFrame([(1, "a"), (2, "b")], "id int, v string").write.format("delta").save(path)

    updates = spark.createDataFrame([(2, "B"), (3, "c")], "id int, v string")
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(updates.alias("u"), "t.id = u.id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    rows = {r.id: r.v for r in spark.read.format("delta").load(path).collect()}
    assert rows == {1: "a", 2: "B", 3: "c"}
    assert DeltaTable.forPath(spark, path).history().count() == 2
