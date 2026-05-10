import pytest
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from transforms import check_quality


@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .appName("test") \
        .master("local") \
        .config("spark.driver.host", "localhost") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .getOrCreate()

def test_dq_drops_nulls(spark):
    data = [("bitcoin", 50000.0, 1.0), (None, 50000.0, 1.0)]
    df = spark.createDataFrame(data, ["coin", "price_usd", "ts"])
    result = check_quality(df, "test")
    assert result.count() == 1

def test_dq_drops_zero_price(spark):
    data = [("bitcoin", 0.0, 1.0), ("ethereum", 2000.0, 1.0)]
    df = spark.createDataFrame(data, ["coin", "price_usd", "ts"])
    result = check_quality(df, "test")
    assert result.count() == 1

def test_dq_passes_valid_data(spark):
    data = [("bitcoin", 50000.0, 1.0), ("ethereum", 2000.0, 1.0)]
    df = spark.createDataFrame(data, ["coin", "price_usd", "ts"])
    result = check_quality(df, "test")
    assert result.count() == 2