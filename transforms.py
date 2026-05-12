from pyspark.sql.functions import col, count, when

def check_quality(df, layer):
    stats = df.agg(
        count("*").alias("total"),
        count(when(col("coin").isNull() | col("price_usd").isNull(), 1)).alias("nulls"),
        count(when((col("price_usd") <= 0) | (col("price_usd") > 10_000_000), 1)).alias("out_of_range")
    ).collect()[0]

    print(f"\n[DQ {layer}] total={stats.total} nulls={stats.nulls} out_of_range={stats.out_of_range}")
    if stats.nulls > 0:
        print(f"  WARNING: {stats.nulls} null records dropped")
    if stats.out_of_range > 0:
        print(f"  WARNING: {stats.out_of_range} out-of-range records dropped")

    return df.filter(
        col("coin").isNotNull() &
        col("price_usd").isNotNull() &
        (col("price_usd") > 0) &
        (col("price_usd") <= 10_000_000)
    )
