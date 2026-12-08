from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="gold_request_types_by_district",
    comment="Request counts per district and community, one column per request category"
)
def gold_request_types_by_district():
    return (
        spark.read.table("silver_requests")
        .where(F.col("description").isNotNull())
        .withColumn("category_col", 
                    F.regexp_replace("description", "[^A-Za-z0-9]+", "_"))
        .groupBy("community", "district")
        .pivot("category_col")
        .count()
        .na.fill(0)
    )