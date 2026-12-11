from pyspark.sql import SparkSession
from pyspark.sql import functions as F


CLEAN_PATH = "hdfs://namenode:8020/user/hadoop/clean/buku_bersih"


def main():
    spark = (
        SparkSession.builder
        .appName("UAS_BigData_EDA_Buku")
        .getOrCreate()
    )

    sdf = spark.read.parquet(CLEAN_PATH)

    total_rows = sdf.count()
    print("=" * 65)
    print("1. RINGKASAN DATASET BERSIH (HDFS)")
    print("=" * 65)
    print(f"Total Record        : {total_rows:,}")
    print(f"Jumlah Partisi      : {sdf.rdd.getNumPartitions()}")
    print(f"Lokasi Parquet HDFS : {CLEAN_PATH}")

    # Statistik kompleksitas subjek per buku
    subject_stats = (
        sdf.withColumn(
            "num_subjects",
            F.when(F.col("subject_list").isNull(), 0).otherwise(F.size("subject_list")),
        )
        .select(
            F.avg("num_subjects").alias("rata_rata_subjek"),
            F.max("num_subjects").alias("maks_subjek"),
            F.expr("percentile_approx(num_subjects, 0.5)").alias("median_subjek"),
        )
        .collect()[0]
    )
    print(
        f"Statistik Subjek    : Rata-rata = {subject_stats['rata_rata_subjek']:.2f} | "
        f"Median = {subject_stats['median_subjek']} | Maks = {subject_stats['maks_subjek']}"
    )

    # Top 10 Bahasa
    print("\n" + "=" * 65)
    print("2. TOP 10 BAHASA BUKU")
    print("=" * 65)
    (
        sdf.groupBy("language")
        .count()
        .withColumn("persentase (%)", F.round((F.col("count") / total_rows) * 100, 2))
        .orderBy(F.desc("count"))
        .limit(10)
        .show(truncate=False)
    )

    # Top 15 Topik Utama
    print("\n" + "=" * 65)
    print("3. TOP 15 TOPIK UTAMA TERBANYAK (MAIN TOPICS)")
    print("=" * 65)
    (
        sdf.select(F.explode("main_topics").alias("topic"))
        .groupBy("topic")
        .count()
        .withColumn("persentase_buku (%)", F.round((F.col("count") / total_rows) * 100, 2))
        .orderBy(F.desc("count"))
        .limit(15)
        .show(15, truncate=False)
    )

    # Top 15 Penerbit Paling Produktif
    print("\n" + "=" * 65)
    print("4. TOP 15 PENERBIT PALING PRODUKTIF")
    print("=" * 65)
    (
        sdf.filter(F.col("book_publisher") != "Unknown")
        .groupBy("book_publisher")
        .count()
        .withColumn("persentase_buku (%)", F.round((F.col("count") / total_rows) * 100, 2))
        .orderBy(F.desc("count"))
        .limit(15)
        .show(15, truncate=False)
    )

    # Top 10 Penulis Paling Produktif
    print("\n" + "=" * 65)
    print("5. TOP 10 PENULIS PALING PRODUKTIF")
    print("=" * 65)
    (
        sdf.filter(~F.col("author").isin(["Unknown", "Anonymous"]))
        .groupBy("author")
        .count()
        .withColumn("persentase_buku (%)", F.round((F.col("count") / total_rows) * 100, 2))
        .orderBy(F.desc("count"))
        .limit(10)
        .show(10, truncate=False)
    )

    # Distribusi Publikasi per Dekade (1950 - 2024)
    print("\n" + "=" * 65)
    print("6. DISTRIBUSI PUBLIKASI PER DEKADE (1950 - 2024)")
    print("=" * 65)
    (
        sdf.filter((F.col("publication_date") >= 1950) & (F.col("publication_date") <= 2024))
        .withColumn("dekade", F.concat((F.floor(F.col("publication_date") / 10) * 10).cast("int"), F.lit("-an")))
        .groupBy("dekade")
        .count()
        .withColumn("persentase_buku (%)", F.round((F.col("count") / total_rows) * 100, 2))
        .orderBy("dekade")
        .show(20, truncate=False)
    )

    # Top 10 Tahun Publikasi Tertinggi
    print("\n" + "=" * 65)
    print("7. TOP 10 TAHUN DENGAN JUMLAH PUBLIKASI TERTINGGI")
    print("=" * 65)
    (
        sdf.filter((F.col("publication_date") >= 1950) & (F.col("publication_date") <= 2024))
        .groupBy("publication_date")
        .count()
        .orderBy(F.desc("count"))
        .limit(10)
        .show(10, truncate=False)
    )

    spark.stop()


if __name__ == "__main__":
    main()
