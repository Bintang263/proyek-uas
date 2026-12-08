from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Tes-Tulis-HDFS").getOrCreate()

data = [("Bintang", "Infrastruktur"), ("Apis", "Data"),
        ("Nia", "Analisis"), ("Awa", "Bisnis")]
df = spark.createDataFrame(data, ["nama", "peran"])

path = "hdfs://namenode:8020/user/hadoop/tes"
df.write.mode("overwrite").parquet(path)

hasil = spark.read.parquet(path)
hasil.show()
print("Jumlah baris terbaca dari HDFS:", hasil.count())

spark.stop()
