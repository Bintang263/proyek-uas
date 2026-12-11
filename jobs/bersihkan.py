from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, IntegerType, StringType


INPUT_PATH = "hdfs://namenode:8020/user/hadoop/raw/"
OUTPUT_PATH = "hdfs://namenode:8020/user/hadoop/clean/buku_bersih"


def normalize_empty_to_null(col_name: str):
    """Trim whitespace and convert empty/placeholder strings to NULL."""
    cleaned = F.trim(F.col(col_name))
    return (
        F.when(
            cleaned.isNull()
            | (cleaned == "")
            | (cleaned == "-")
            | (F.lower(cleaned).isin("null", "none", "nan")),
            F.lit(None),
        )
        .otherwise(cleaned)
    )


def clean_publisher_col(col_name: str):
    """Standardize publisher names without merging distinct imprints."""
    c = F.col(col_name)
    # 1. Buang awalan tanda baca atau "Imprint:" (case-insensitive)
    c = F.regexp_replace(c, r"^(?:[\s:;\-.,/]+|(?i:imprint)\s*:?\s*)+", "")
    # 2. Perbaiki "Mc Graw-Hill" -> "McGraw-Hill" (dan pola Mc + spasi + huruf kapital)
    c = F.regexp_replace(c, r"\bMc\s+(?=\p{Lu})", "Mc")
    # 3. Pisahkan kata yang tergabung (PenguinBooks -> Penguin Books), jaga awalan Mc/Mac
    c = F.regexp_replace(c, r"(?<!\bMc)(?<!\bMac)(?<=\p{Ll})(?=\p{Lu})", " ")
    # 4. Seragamkan spasi di sekitar '&' (Mills&Boon -> Mills & Boon)
    c = F.regexp_replace(c, r"\s*&\s*", " & ")
    # 5. Rapikan spasi berlebih
    c = F.trim(F.regexp_replace(c, r"\s+", " "))
    # 6. Perbaiki salah ketik "Palgrave Macmillian" -> "Palgrave Macmillan"
    c = F.regexp_replace(c, r"\bPalgrave Macmillian\b", "Palgrave Macmillan")

    return (
        F.when(F.col(col_name).isNull() | (c == ""), F.lit("Unknown"))
        .otherwise(c)
    )


def find_inverted_qualifiers(df_with_raw_parts) -> list[str]:
    """Find single-word qualifiers that appear after commas far more often than at position 0."""
    non_null = df_with_raw_parts.filter(F.col("_raw_parts").isNotNull())

    first_counts = (
        non_null
        .select(F.trim(F.col("_raw_parts").getItem(0)).alias("token"))
        .groupBy("token")
        .agg(F.count("*").alias("first_count"))
    )

    after_counts = (
        non_null
        .select(F.explode(F.slice(F.col("_raw_parts"), 2, F.size(F.col("_raw_parts")))).alias("token"))
        .withColumn("token", F.trim(F.col("token")))
        .filter(F.col("token").rlike(r"^[^\s]+$"))
        .groupBy("token")
        .agg(F.count("*").alias("after_count"))
    )

    qualifiers_df = (
        after_counts
        .join(first_counts, on="token", how="left")
        .fillna(0, subset=["first_count"])
        .filter((F.col("after_count") >= 50) & (F.col("after_count") > F.col("first_count") * 5))
        .select("token")
    )

    return [row["token"] for row in qualifiers_df.collect()]


def main():
    spark = (
        SparkSession.builder
        .appName("UAS_BigData_Bersihkan_Buku")
        .getOrCreate()
    )

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("multiLine", "true")
        .option("quote", '"')
        .option("escape", '"')
        .csv(INPUT_PATH)
    )

    # 1. Ubah nama kolom menjadi snake_case (contoh: "BNB id" -> "BNB_id")
    for old_name in df.columns:
        new_name = old_name.strip().replace(" ", "_")
        if new_name != old_name:
            df = df.withColumnRenamed(old_name, new_name)

    # 2. Normalisasi string kosong / placeholder menjadi NULL
    text_cols = [
        "book",
        "author",
        "ISBN",
        "BNB_id",
        "language",
        "book_publisher",
        "book_subject",
    ]
    for col_name in text_cols:
        if col_name in df.columns:
            df = df.withColumn(col_name, normalize_empty_to_null(col_name))

    # 3. Hapus duplikat berdasarkan BNB_id (pastikan BNB_id valid)
    df = df.filter(F.col("BNB_id").isNotNull()).dropDuplicates(["BNB_id"])

    # 4. Bersihkan tahun anomali (< 1450) dan ubah publication_date ke bilangan bulat (int)
    pub_int = F.col("publication_date").cast("double").cast(IntegerType())
    df = df.withColumn(
        "publication_date",
        F.when(pub_int < 1450, F.lit(None).cast(IntegerType())).otherwise(pub_int),
    )

    # 5. Rapikan kolom language menjadi lowercase dan tangani nilai kosong
    df = df.withColumn(
        "language",
        F.coalesce(F.lower(F.col("language")), F.lit("unknown")),
    )

    # 6. Tangani nilai kosong untuk book, author, ISBN, dan rapikan book_publisher
    #    (baris dengan book_publisher atau book_subject kosong TIDAK dibuang;
    #     book_subject yang kosong dibiarkan NULL)
    df = df.fillna({
        "book": "Unknown Title",
        "author": "Unknown",
        "ISBN": "Unknown",
    })
    df = df.withColumn("book_publisher", clean_publisher_col("book_publisher"))

    # 7. Pisahkan book_subject:
    #    - Gunakan \p{Lu} agar huruf kapital beraksen (mis. Ṣaqqārah) ikut dikenali
    #    - Gabungkan kembali kata keterangan satu kata yang dibalik setelah koma (mis. "Short stories, English")
    #    - Pisahkan subtopik hanya jika '-' diikuti huruf kapital (\p{Lu}) agar rentang tahun (1939-1945) tidak terpotong
    #    - Hilangkan duplikat topik dalam satu buku (array_distinct)
    #    - Biarkan NULL jika book_subject kosong
    df = df.withColumn(
        "_raw_parts",
        F.when(
            F.col("book_subject").isNotNull(),
            F.split(F.col("book_subject"), r",\s*(?=\p{Lu})"),
        ),
    )

    qualifiers = find_inverted_qualifiers(df)
    print(f"Jumlah kata keterangan terbalik yang digabung kembali: {len(qualifiers)}")

    qualifiers_col = (
        F.array([F.lit(w) for w in qualifiers])
        if qualifiers
        else F.array().cast(ArrayType(StringType()))
    )

    df = df.withColumn(
        "subject_list",
        F.when(
            F.col("_raw_parts").isNotNull(),
            F.aggregate(
                F.col("_raw_parts"),
                F.array().cast(ArrayType(StringType())),
                lambda acc, x: F.when(
                    (F.size(acc) == 0) | (~F.array_contains(qualifiers_col, F.trim(x))),
                    F.concat(acc, F.array(F.trim(x))),
                ).otherwise(
                    F.concat(
                        F.slice(acc, 1, F.size(acc) - 1),
                        F.array(F.concat_ws(", ", F.element_at(acc, -1), F.trim(x))),
                    )
                ),
            ),
        ),
    ).drop("_raw_parts")

    df = df.withColumn(
        "main_topics",
        F.when(
            F.col("subject_list").isNotNull(),
            F.array_distinct(
                F.transform(
                    F.col("subject_list"),
                    lambda s: F.trim(F.split(s, r"-(?=\p{Lu})", 2).getItem(0)),
                )
            ),
        ),
    )

    # Simpan hasil bersih ke HDFS dalam format Parquet
    df.write.mode("overwrite").parquet(OUTPUT_PATH)

    print("Schema hasil pembersihan:")
    df.printSchema()
    print(f"Total baris bersih: {df.count():,}")

    spark.stop()


if __name__ == "__main__":
    main()
