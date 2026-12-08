# Proyek UAS Analisis Big Data: Docker, Hadoop, dan Spark

Pipeline big data dengan klaster Hadoop (HDFS + YARN) dan Spark standalone yang dijalankan dengan Docker Compose.
Dataset: WorkWithData/books (Hugging Face), lisensi CC-BY-4.0.

## Kebutuhan
- Docker Desktop (Windows/macOS) atau Docker Engine + plugin Compose (Linux)
- RAM minimal 8 GB (disarankan), ruang disk kosong 20 GB
- Memori Docker minimal 4 GB (Windows: atur di file `%USERPROFILE%\.wslconfig`)

## Struktur folder
```
proyek-uas/
|-- docker-compose.yml   # 6 service: namenode, datanode, resourcemanager, nodemanager, spark-master, spark-worker
|-- config               # konfigurasi Hadoop (format NAMA-FILE.XML_properti=nilai)
|-- data/                # dataset mentah (tidak diunggah ke Git)
`-- jobs/                # skrip PySpark
```

## 1. Menjalankan klaster
```
docker compose up -d
docker compose ps
```
Tunggu sekitar 30 detik sampai semua service siap.

| Layanan | Alamat |
|---|---|
| HDFS NameNode | http://localhost:9870 (Live Nodes harus 1) |
| YARN ResourceManager | http://localhost:8088 |
| Spark Master | http://localhost:8080 (1 worker ALIVE) |

## 2. Uji YARN dengan MapReduce
```
docker compose exec resourcemanager yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.2.jar pi 10 15
```

## 3. Memasukkan data ke HDFS
Letakkan dataset di folder `data/`, lalu:
```
docker compose exec namenode hdfs dfs -mkdir -p /user/hadoop/raw
docker compose exec namenode hdfs dfs -put /data/books.csv /user/hadoop/raw/
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/raw
```

## 4. Menjalankan job Spark
Skrip diletakkan di folder `jobs/`, lalu:
```
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 512m /opt/jobs/nama_skrip.py
```
Tes koneksi Spark ke HDFS: `/opt/jobs/tes_hdfs.py`.

Mengambil hasil dari HDFS ke folder `data/`:
```
docker compose exec namenode hdfs dfs -get /user/hadoop/output/nama_hasil /data/
```

## 5. Menghentikan klaster
```
docker compose down
```
Data di HDFS ikut terhapus. Ulangi langkah 3 setiap kali klaster dibuat ulang.

## Penyesuaian untuk laptop RAM kecil
- YARN dibatasi 2 GB (`yarn.nodemanager.resource.memory-mb=2048`) dan setiap kontainer map/reduce 512 MB.
- Heap setiap service Hadoop dibatasi 512 MB (`HADOOP_HEAPSIZE_MAX`).
- Spark worker memakai memori 1 GB.
- Saat hanya memakai Spark, matikan YARN: `docker compose stop resourcemanager nodemanager`.
- Saat menjalankan MapReduce, matikan Spark: `docker compose stop spark-master spark-worker`.
- Nyalakan kembali dengan `docker compose start <nama-service>`.

## Kendala umum
| Gejala | Solusi |
|---|---|
| Container berstatus `Exited (137)` | Kehabisan memori. Naikkan memori Docker atau matikan service yang tidak dipakai |
| Live Nodes = 0 | Cek `docker compose logs datanode`, pastikan semua service memakai file `config` yang sama |
| `Permission denied` saat Spark menulis ke HDFS | Pastikan `HADOOP_USER_NAME: hadoop` ada di service Spark |
| `Connection refused` ke namenode:8020 | Tunggu beberapa detik setelah `docker compose up` |
| `port is already allocated` | Ubah port sisi kiri di docker-compose.yml, misalnya `"19870:9870"` |
| Unduh image timeout | Jalankan `docker pull <image>` satu per satu, ulangi bila gagal |
