# Proyek UAS Analisis Big Data: Docker, Hadoop, dan Spark

Pipeline big data dengan klaster Hadoop (HDFS + YARN) dan Spark standalone yang dijalankan dengan Docker Compose.
Dataset: https://huggingface.co/datasets/WorkWithData/books, lisensi CC-BY-4.0.

## Kebutuhan
- Docker Desktop (Windows/macOS) atau Docker Engine + plugin Compose (Linux)
- RAM minimal 8 GB (disarankan), ruang disk kosong 20 GB
- Memori Docker minimal 4 GB (Windows: atur di file `%USERPROFILE%\.wslconfig`)

## Struktur folder
```
proyek-uas/
|-- docker-compose.yml
|-- config
|-- data/
|   |-- books.csv
|   `-- output_csv/
|-- jobs/
|   |-- bersihkan.py
|   |-- analisis.py
|   |-- eda.py
|   |-- mapper.py
|   `-- reducer.py
|-- notebooks/
|   `-- visualisasi.ipynb
`-- grafik/
```
## 1. Menjalankan klaster
```powershell
docker compose up -d
docker compose ps
```

Dashboard:
| Layanan | Alamat |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| Spark Master | http://localhost:8080 |

## 2. Memasukkan dataset ke HDFS
Letakkan `books.csv` di folder `data/`.

```powershell
docker compose exec namenode hdfs dfs -mkdir -p /user/hadoop/raw
docker compose exec namenode hdfs dfs -put -f /data/books.csv /user/hadoop/raw/
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/raw
```

## 3. Membersihkan data
```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/jobs/bersihkan.py
```

Output: `/user/hadoop/clean/buku_bersih`

## 4. Menjalankan analisis Spark
```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/jobs/analisis.py
```

Output Parquet: `/user/hadoop/output/`

Output CSV: `/user/hadoop/output_csv/`

## 5. Menjalankan EDA
```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/jobs/eda.py
```

## 6. Menjalankan MapReduce
Pastikan `mapper.py` dan `reducer.py` berada di folder `jobs/`. Tambahkan mount berikut pada service `resourcemanager` di `docker-compose.yml` agar skrip dapat diakses saat mengirim job:

```yaml
volumes:
  - ./jobs:/opt/jobs
```

Jalankan Hadoop Streaming:
```powershell
docker compose exec resourcemanager bash -lc "yarn jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.2.jar -files /opt/jobs/mapper.py,/opt/jobs/reducer.py -mapper 'python3 mapper.py' -reducer 'python3 reducer.py' -input /user/hadoop/raw/books.csv -output /user/hadoop/mr_output/language"
```

Lihat hasil:
```powershell
docker compose exec namenode hdfs dfs -cat /user/hadoop/mr_output/language/part-*
```

## 7. Menyiapkan hasil untuk visualisasi
Ambil hasil CSV dari HDFS ke folder `data/output_csv/`:

```powershell
New-Item -ItemType Directory -Force .\data\output_csv
docker compose exec namenode hdfs dfs -get -f /user/hadoop/output_csv/* /data/output_csv/
```

Jalankan `notebooks/visualisasi.ipynb` dari folder `notebooks/`. Grafik tersimpan di folder `grafik/`.

## 8. Menghentikan klaster
```powershell
docker compose stop
```

Untuk menghapus container dan network:
```powershell
docker compose down
```

Data HDFS berada di penyimpanan container dan dapat hilang saat container dihapus. Ambil atau simpan hasil yang diperlukan sebelum menjalankan `docker compose down`.

## Kendala umum
| Gejala | Solusi |
|---|---|
| Container `Exited (137)` | Tambah memori Docker atau hentikan service yang tidak digunakan |
| Live Nodes = 0 | Periksa `docker compose logs datanode` |
| `Connection refused` ke `namenode:8020` | Tunggu sampai NameNode siap |
| `Permission denied` saat Spark menulis ke HDFS | Periksa `HADOOP_USER_NAME` pada service Spark |
| `port is already allocated` | Ganti port sisi kiri pada `docker-compose.yml` |
