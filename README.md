# Optimasi Kampanye Cross-Selling Personal Loan di Thera Bank (ETL Pipeline & Data Validation)

## Repository Outline
Repository ini disusun oleh **Rizqullah Anjar Pradana** dan memuat implementasi *end-to-end batch ETL pipeline*, validasi kualitas data, serta visualisasi analitik untuk kampanye *cross-selling* Personal Loan di Thera Bank dengan struktur direktori berikut:

```text
.
├── .env                          # Environment variables default untuk menjalankan stack lokal
├── .gitignore                    # Daftar folder/file lokal yang diabaikan Git
├── GX.ipynb                      # Notebook validasi data dengan 7 Expectations (Great Expectations)
├── README.md                     # Dokumentasi proyek, temuan analisis, metode, dan cara menjalankan
├── airflow_ES.yaml               # Docker Compose: Airflow, PostgreSQL, Elasticsearch, Kibana
├── ddl.sql                       # DDL (CREATE TABLE table_m3) dan DML (COPY) ke PostgreSQL
├── dags/
│   ├── dag.py                    # DAG Apache Airflow: fetch_psql >> clean_csv >> insert_to_elastic
│   ├── data_raw.csv              # Dataset mentah Bank Personal Loan dari Kaggle (5.000 baris x 14 kolom)
│   └── data_clean.csv            # Dataset hasil Data Cleaning dan transformasi label deskriptif
└── images/                       # Screenshot 8 panel dashboard Kibana (identitas, 6 plot & insight, kesimpulan)
```

## Problem Background
Mengonversi nasabah simpanan (*depositor*) menjadi nasabah pinjaman melalui *cross-selling* umumnya lebih murah daripada mengakuisisi nasabah baru, tetapi hanya efektif jika penawaran diarahkan ke nasabah yang tepat. Riset McKinsey tentang *omnichannel banking* menunjukkan bahwa bank global yang memakai penawaran personal di kanal digital (misalnya banner atau halaman penawaran *pre-approved*) menjual volume produk per nasabah yang jauh lebih tinggi. Studi cross-selling perbankan lain menunjukkan bahwa penawaran yang dipersonalisasi menurut profil nasabah menghasilkan respons dan profit jangka panjang yang lebih baik dibanding kampanye massal.

**Thera Bank** ingin mengubah basis nasabah deposan menjadi nasabah *Personal Loan* tanpa kehilangan dananya. Pada kampanye pemasaran tahun lalu terhadap **5.000 nasabah deposan**, tingkat konversi (*acceptance rate*) adalah **9,6%** (480 menerima, 4.520 menolak). Angka ini cukup sehat, tetapi sekitar **90,4%** kontak kampanye (dengan asumsi biaya per kontak sama) terserap pada nasabah yang menolak.

Sebagai **Data Analyst** di Thera Bank, project ini mengotomasi pipeline data kampanye dari **PostgreSQL** ke **Elasticsearch**, memvalidasi kualitas data dengan **Great Expectations**, dan menyajikan dashboard **Kibana** bagi **Divisi Retail Marketing**, **Divisi Consumer Lending**, dan **Tim CRM** untuk menyusun target marketing yang lebih tepat dan efisien.

## Project Output
1. **Automated Batch ETL Pipeline (`dags/dag.py`)**: DAG Airflow (`dag_id=Thera_DAG`, `start_date` 1 November 2024, `catchup=False`) dengan jadwal setiap hari Sabtu pukul 09:10–09:30 per 10 menit (`10-30/10 9 * * 6`). Pipeline mengambil data dari PostgreSQL, membersihkannya ke `dags/data_clean.csv`, lalu memuatnya secara massal ke Elasticsearch (index `table_m3`).
2. **Data Validation (`GX.ipynb`)**: 7 Expectations Great Expectations, dijalankan melalui Checkpoint dan didokumentasikan dengan Data Docs.
3. **Dashboard Kibana (`images/`)**: 8 panel (6 visualisasi berbeda jenis + 2 panel Markdown), masing-masing dengan narasi insight dan rekomendasi bisnis.

## Ringkasan Temuan
Dari 5.000 nasabah (konversi baseline 9,6%):
- **Income** adalah penentu utama: income < $100 ribu/tahun hanya berkonversi 1,1%, sedangkan income ≥ $100 ribu berkonversi 35,9% dan menyumbang 91,5% penerima.
- Pada income ≥ $100 ribu, **pendidikan** (Graduate/Advanced 77% vs Undergraduate 10,4%) dan **ukuran keluarga** (3–4 orang 75–77% vs 1–2 orang 20–22%) mempertajam target.
- **CD Account** adalah penguat (konversi 46,4% vs 7,2%), tetapi hanya dimiliki 6% nasabah.
- **Online Banking, kartu kredit, rekening sekuritas, dan usia** tidak berpengaruh berarti terhadap keputusan mengambil pinjaman.

Segmen prioritas yang direkomendasikan (income ≥ $100 ribu & Graduate/Advanced, ditambah income ≥ $100 ribu & Undergraduate & keluarga ≥ 3 orang) mencakup 561 nasabah (11% basis) dengan konversi 78% dan menjangkau sekitar 91% calon penerima. Rincian lengkap ada di panel kesimpulan pada folder `images`.

## Data
Dataset: [Bank Personal Loan Dataset - Kaggle](https://www.kaggle.com/datasets/ahmadrafiee/bank-personal-loan)

- **Jumlah baris**: 5.000 nasabah deposan.
- **Jumlah kolom**: 14 (8 numerikal: `id`, `age`, `experience`, `income`, `zip_code`, `family`, `ccavg`, `mortgage`; 6 kategorikal: `education`, `personal_loan`, `securities_account`, `cd_account`, `online`, `creditcard`).
- **Kondisi data mentah dan penanganannya**:
  - Tidak ada *missing values* maupun baris duplikat, namun `drop_duplicates()` dan `dropna()` tetap dijalankan di pipeline untuk menjaga konsistensi kualitas dan skema data.
  - Nama kolom dinormalisasi menjadi huruf kecil dengan `_` sebagai pemisah (`ZIP Code` → `zip_code`, `Personal Loan` → `personal_loan`, dst.).
  - Kolom `CCAvg` bertipe teks karena memakai `/` sebagai pemisah desimal (contoh `'1/60'`); diganti menjadi `.` lalu dikonversi ke `float`.
  - **52 baris** pada `Experience` bernilai negatif (-3 hingga -1). Nilainya dikoreksi dengan `abs()` dengan asumsi tanda negatif adalah kesalahan input, sehingga rentangnya menjadi 0–43 tahun. Kolom ini tidak dipakai langsung pada analisis (berkorelasi 0,99 dengan `age`).
  - Kolom ordinal dan biner diubah menjadi label deskriptif: `Education` → `Undergraduate`/`Graduate`/`Advanced/Professional`; `Personal Loan` → `Accepted`/`Rejected`; `Securities Account`, `CD Account`, `Online`, `CreditCard` → `Yes`/`No`.

## Method
Project ini menerapkan **Automated Batch ETL Pipeline** dan **Exploratory Data Analysis (EDA)**:

1. **Data Ingestion (RDBMS)**: data mentah dimuat ke tabel `table_m3` pada PostgreSQL (container Docker) dengan DDL `CREATE TABLE` dan DML `COPY`.
2. **Workflow Orchestration (Apache Airflow)**: DAG dengan 3 task berurutan `fetch_psql >> clean_csv >> insert_to_elastic`. Pengiriman 5.000 dokumen ke Elasticsearch memakai **bulk indexing** (`elasticsearch.helpers.bulk`) dengan `id` nasabah sebagai `_id` dokumen, sehingga proses bersifat *idempotent* (dijalankan berulang tidak menggandakan data).
3. **Data Quality Validation (Great Expectations)**: 7 Expectations pada data clean:
   - `expect_column_values_to_be_unique` (`id`)
   - `expect_column_values_to_be_between` (`experience`, 0–50)
   - `expect_column_values_to_be_in_set` (`education`)
   - `expect_column_values_to_be_in_type_list` (`ccavg`, float)
   - `expect_table_column_count_to_equal` (14 kolom)
   - `expect_column_pair_values_A_to_be_greater_than_B` (`age` > `experience`)
   - `expect_column_values_to_match_regex` (format `zip_code`)
4. **Visualisasi dan Insight (Kibana)**: 6 visualisasi berbeda jenis, yaitu horizontal bar (konversi menurut CD Account), vertical bar (rata-rata income & mortgage), donut (komposisi pendidikan penerima), line chart (rata-rata CCAvg per rentang income, interval 25), heatmap (konversi menurut pendidikan × ukuran keluarga), dan metric (konversi menurut kepemilikan produk lain), ditambah 2 panel Markdown (identitas & objective, kesimpulan & rekomendasi).

## Cara Menjalankan
1. File `.env` sudah tersedia dengan konfigurasi default untuk menjalankan seluruh service secara lokal (kredensial PostgreSQL, Airflow, dan alamat Elasticsearch dapat disesuaikan bila perlu).
2. Jalankan seluruh service container:
   ```bash
   docker compose -f airflow_ES.yaml up -d
   ```
3. Salin data mentah ke container PostgreSQL lalu buat tabel dan muat datanya memakai `ddl.sql`:
   ```bash
   docker cp dags/data_raw.csv postgres:/tmp/data_raw.csv
   docker exec -i postgres psql -U airflow -d airflow < ddl.sql
   ```
4. Pastikan file `dags/dag.py` dan `dags/data_raw.csv` sudah berada di direktori `dags/` (otomatis ter-mount ke `/opt/airflow/dags` oleh `airflow_ES.yaml`).
5. Buka Airflow Webserver (`http://localhost:8081`, login default: `airflow` / `airflow`), aktifkan DAG `Thera_DAG`, lalu jalankan (trigger).
6. Buka Kibana (`http://localhost:5601`), buat index pattern untuk `table_m3`, lalu bangun visualisasi dan dashboard.
7. Untuk validasi data di environment lokal, instal dependensi Python yang tercantum pada bagian **Stacks** (khususnya `pandas` dan `great-expectations`) lalu jalankan `GX.ipynb`.

## Dashboard Preview
| | |
|---|---|
| ![Introduction](images/introduction%20%26%20objective.png) | ![Plot 1](images/plot%20%26%20insight%201.png) |
| ![Plot 2](images/plot%20%26%20insight%202.png) | ![Plot 3](images/plot%20%26%20insight%203.png) |
| ![Plot 4](images/plot%20%26%20insight%204.png) | ![Plot 5](images/plot%20%26%20insight%205.png) |
| ![Plot 6](images/plot%20%26%20insight%206.png) | ![Kesimpulan](images/kesimpulan.png) |

## Stacks
- **Bahasa pemrograman**: Python 3, SQL (PostgreSQL)
- **Library Python**: `pandas`, `sqlalchemy`, `psycopg2-binary`, `elasticsearch`, `great-expectations`
- **Database dan data store**: PostgreSQL 13 (relasional), Elasticsearch 7.13 (NoSQL document store)
- **Orkestrasi dan container**: Apache Airflow 2.3.4, Docker dan Docker Compose
- **Visualisasi**: Kibana 7.13

## Reference
- **Dataset**: [Bank Personal Loan Dataset - Kaggle](https://www.kaggle.com/datasets/ahmadrafiee/bank-personal-loan)
- **McKinsey & Company (2017)**: [The Winning Formula for Omnichannel Banking in North America](https://www.mckinsey.com/~/media/McKinsey/Industries/Financial%20Services/Our%20Insights/The%20winning%20formula%20for%20omnichannel%20banking%20in%20North%20America/The-winning-formula-for-omnichannel-banking-in-North-America.ashx), Retail Banking Insights No. 9.
- **Li, Sun & Montgomery (2011)**: [Cross-Selling the Right Product to the Right Customer at the Right Time](https://www.ckgsb.edu.cn/uploads/201604/19/dynamic%20cross%20selling%20-shibo.pdf), Journal of Marketing Research.
- **Li, Sun & Wilcox (2005)**: [Cross-Selling Sequentially Ordered Products: An Application to Consumer Banking Services](https://www.researchgate.net/publication/242537131_Cross-Selling_Sequentially_Ordered_Products_An_Application_to_Consumer_Banking_Services), Journal of Marketing Research.
