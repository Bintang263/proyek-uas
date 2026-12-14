from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:8020/user/hadoop"

def simpan(hasil, nama):
    """Simpan hasil analisis: Parquet (wajib rubrik) + CSV (untuk grafik)."""
    hasil.write.mode("overwrite").parquet(f"{HDFS}/output/{nama}")
    (hasil.coalesce(1).write.mode("overwrite")
          .option("header", True).csv(f"{HDFS}/output_csv/{nama}"))
    print(f"[OK] {nama} tersimpan")

spark = SparkSession.builder.appName("UAS-Analisis-Nia").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(f"{HDFS}/clean/buku_bersih")
df.printSchema()
total = df.count()
print("Total buku:", total)

# ===== Q1 =====
# Q1: Bagaimana pola distribusi jumlah publikasi buku berdasarkan tahun dan dekade?

# 1. Siapkan data: buang tahun kosong, tambah kolom dekade
buku_bertahun = (df
    .filter(F.col("publication_date").isNotNull())
    .withColumn("dekade", (F.floor(F.col("publication_date") / 10) * 10).cast("int")))

# 2. Jumlah buku per tahun
per_tahun = (buku_bertahun
    .groupBy("publication_date")
    .count()
    .withColumnRenamed("count", "jumlah_buku")
    .orderBy("publication_date"))

# 3. Jumlah buku per dekade + persentasenya
per_dekade = (buku_bertahun
    .groupBy("dekade")
    .count()
    .withColumnRenamed("count", "jumlah_buku")
    .withColumn("persen", F.round(F.col("jumlah_buku") * 100 / total, 2))
    .orderBy("dekade"))

# 4. Tampilkan
print("\n=== Q1: Jumlah buku per dekade ===")
per_dekade.show(50)

print("=== Q1: 10 tahun dengan buku terbanyak ===")
per_tahun.orderBy(F.desc("jumlah_buku")).show(10)

print("=== Q1: Jumlah buku per tahun (2010 ke atas) ===")
per_tahun.filter(F.col("publication_date") >= 2010).show(20)

simpan(per_tahun, "q1_per_tahun")
simpan(per_dekade, "q1_per_dekade")

# ===== Q2 =====
# Q2: Bagaimana distribusi jumlah publikasi berdasarkan penerbit,
#     dan siapa sepuluh penerbit dengan jumlah publikasi terbanyak?

# Daftarkan DataFrame sebagai "tabel" bernama buku supaya bisa ditanya pakai SQL
df.createOrReplaceTempView("buku")

# 2a. Gambaran umum penerbit
ringkasan_penerbit = spark.sql("""
    SELECT COUNT(DISTINCT book_publisher) AS jumlah_penerbit,
           COUNT(*)                       AS jumlah_buku
    FROM buku
    WHERE book_publisher <> 'Unknown'
""")
print("\n=== Q2: Ringkasan penerbit ===")
ringkasan_penerbit.show()

# 2b. Sepuluh penerbit teratas
penerbit_teratas = spark.sql(f"""
    SELECT book_publisher                          AS penerbit,
           COUNT(*)                                AS jumlah_buku,
           ROUND(COUNT(*) * 100.0 / {total}, 2)    AS persen
    FROM buku
    WHERE book_publisher <> 'Unknown'
    GROUP BY book_publisher
    ORDER BY jumlah_buku DESC
    LIMIT 10
""")
print("=== Q2: 10 penerbit teratas ===")
penerbit_teratas.show(truncate=False)

# 2c. Sebaran penerbit: berapa yang kecil, menengah, besar
sebaran_penerbit = spark.sql("""
    WITH per_penerbit AS (
        SELECT book_publisher, COUNT(*) AS n
        FROM buku
        WHERE book_publisher <> 'Unknown'
        GROUP BY book_publisher
    )
    SELECT CASE WHEN n = 1     THEN '1 buku'
                WHEN n <= 10   THEN '2-10 buku'
                WHEN n <= 100  THEN '11-100 buku'
                WHEN n <= 1000 THEN '101-1.000 buku'
                ELSE '>1.000 buku' END              AS kelompok,
           MIN(n)                                   AS urutan,
           COUNT(*)                                 AS jumlah_penerbit,
           SUM(n)                                   AS jumlah_buku
    FROM per_penerbit
    GROUP BY 1
    ORDER BY urutan
""")
print("=== Q2: Sebaran penerbit ===")
sebaran_penerbit.show(truncate=False)

simpan(penerbit_teratas, "q2_penerbit_teratas")
simpan(sebaran_penerbit, "q2_sebaran_penerbit")

# ===== Q3 =====
# Q3: Bagaimana pola distribusi subjek buku berdasarkan frekuensi kemunculan
#     setiap kategori subjek, dan subjek apa yang paling dominan?

# Hanya buku yang punya subjek (main_topics tidak null)
punya_subjek = df.filter(F.col("main_topics").isNotNull())
n_bersubjek = punya_subjek.count()
print(f"\nBuku dengan subjek: {n_bersubjek} dari {total} ({n_bersubjek * 100 / total:.2f}%)")

# Pecah: 1 baris per (buku, topik)
topik = punya_subjek.select(F.explode("main_topics").alias("topik"))

# Hitung berapa buku untuk setiap topik
frek_topik = (topik.groupBy("topik")
                   .agg(F.count("*").alias("jumlah_buku"))
                   .cache())
print("Jumlah topik unik:", frek_topik.count())

# 3a. 15 topik paling dominan
topik_teratas = (frek_topik
    .withColumn("persen_buku_bersubjek", F.round(F.col("jumlah_buku") * 100 / n_bersubjek, 2))
    .orderBy(F.desc("jumlah_buku"))
    .limit(15))
print("=== Q3: 15 topik teratas ===")
topik_teratas.show(truncate=False)

# 3b. Sebaran topik berdasarkan frekuensinya
n = F.col("jumlah_buku")
sebaran_topik = (frek_topik
    .withColumn("kelompok", F.when(n == 1, "1 buku")
                             .when(n <= 10, "2-10 buku")
                             .when(n <= 100, "11-100 buku")
                             .when(n <= 1000, "101-1.000 buku")
                             .otherwise(">1.000 buku"))
    .groupBy("kelompok")
    .agg(F.min("jumlah_buku").alias("urutan"),
         F.count("*").alias("jumlah_topik"),
         F.sum("jumlah_buku").alias("jumlah_kemunculan"))
    .orderBy("urutan"))
print("=== Q3: Sebaran topik ===")
sebaran_topik.show(truncate=False)

simpan(topik_teratas, "q3_topik_teratas")
simpan(sebaran_topik, "q3_sebaran_topik")

# ===== Q4 =====
# Q4: Bagaimana karakteristik distribusi bahasa buku berdasarkan
#     jumlah dan proporsi publikasi setiap bahasa?

per_bahasa = (df.groupBy("language")
                .agg(F.count("*").alias("jumlah_buku"))
                .withColumn("persen", F.round(F.col("jumlah_buku") * 100 / total, 2))
                .orderBy(F.desc("jumlah_buku"))
                .cache())

print("\nJumlah bahasa unik:", per_bahasa.count())

# 4a. 10 bahasa teratas (termasuk Inggris)
bahasa_teratas = per_bahasa.limit(10)
print("=== Q4: 10 bahasa teratas ===")
bahasa_teratas.show()

# 4b. Inggris vs non-Inggris
inggris_vs_lain = (df
    .withColumn("kelompok", F.when(F.col("language") == "eng", "Inggris")
                             .when(F.col("language") == "unknown", "Tidak diketahui")
                             .otherwise("Bahasa lain"))
    .groupBy("kelompok")
    .agg(F.count("*").alias("jumlah_buku"))
    .withColumn("persen", F.round(F.col("jumlah_buku") * 100 / total, 2))
    .orderBy(F.desc("jumlah_buku")))
print("=== Q4: Inggris vs bahasa lain ===")
inggris_vs_lain.show()

# 4c. Bahasa yang sedikit sekali bukunya (kurang dari 100 buku)
print("Bahasa dengan < 100 buku:", per_bahasa.filter(F.col("jumlah_buku") < 100).count())

simpan(bahasa_teratas, "q4_bahasa_teratas")
simpan(inggris_vs_lain, "q4_inggris_vs_lain")

spark.stop()