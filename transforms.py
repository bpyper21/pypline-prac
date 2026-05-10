from pyspark.sql.functions import col

def check_quality(df, layer):
    total = df.count()
    nulls = df.filter(col("coin").isNull() | col("price_usd").isNull()).count()
    out_of_range = df.filter((col("price_usd") <= 0) | (col("price_usd") > 10_000_000)).count()

    print(f"\n[DQ {layer}] total={total} nulls={nulls} out_of_range={out_of_range}")

    if nulls > 0:
        print(f"  WARNING: {nulls} null records dropped")
    if out_of_range > 0:
        print(f"  WARNING: {out_of_range} out-of-range records dropped")

    return df.filter(
        col("coin").isNotNull() &
        col("price_usd").isNotNull() &
        (col("price_usd") > 0) &
        (col("price_usd") <= 10_000_000)
    )