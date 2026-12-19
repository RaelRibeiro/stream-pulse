from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as f
from pulse import parse


def read_record(pair):
    line, position = pair
    try:
        return [(*parse(line), position)]
    except (ValueError, OverflowError):
        return []


if __name__ == "__main__":
    spark = SparkSession.builder.appName("Pulse replay audit").getOrCreate()
    try:
        records = spark.sparkContext.textFile(Path("sales.jsonl").resolve().as_uri()).zipWithIndex().flatMap(read_record)
        df = spark.createDataFrame(records, "id string, shop string, stamp string, cents long, position long")
        first = df.groupBy("id").agg(f.min_by(f.struct("shop", "stamp", "cents"), "position").alias("sale"))
        result = first.select("sale.*").withColumn("hour", f.substring("stamp", 1, 13))
        result.groupBy("shop", "hour").agg(f.sum("cents").alias("gross_cents")).orderBy("shop", "hour").show()
    finally:
        spark.stop()
