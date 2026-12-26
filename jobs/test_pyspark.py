from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("test-pyspark-yarn").getOrCreate()

df = spark.read.text("hdfs://master:8020/user/praktikan/t.txt")
print("JUMLAH BARIS:", df.count())

agg = (spark.range(1_000_000)
       .selectExpr("id % 10 as k", "id as v")
       .groupBy("k").sum("v"))
agg.orderBy("k").show(3)

spark.stop()