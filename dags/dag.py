import os # Untuk baca variabel di .env
import datetime as dt # Modul tanggal
import re # Untuk normalisasi nama kolom
import pandas as pd # Manipulasi data
from sqlalchemy import create_engine # Koneksi DB
from elasticsearch import Elasticsearch, helpers # Bulk Indexing ke Elasticsearch
from airflow import DAG
from airflow.operators.python import PythonOperator # Eksekusi fungsi Python

# Endpoint PostgreSQL
DB_CONN = os.getenv(
    'AIRFLOW__DATABASE__SQL_ALCHEMY_CONN'
)

# Endpoint Elasticsearch
ES_CONN = os.getenv(
    'ELASTICSEARCH_HOSTS'
)

# Tabel PostgreSQL yang akan diambil datanya
TABLE_NAME = 'table_m3'

# Set output CSV raw dan cleaned
RAW_OUTPUT = '/opt/airflow/dags/data_raw.csv'
CLEAN_OUTPUT = '/opt/airflow/dags/data_clean.csv'

def fetch_psql(
        db_conn=DB_CONN,
        table_name=TABLE_NAME,
        raw_output=RAW_OUTPUT
): 
    '''
    Fungsi untuk mengambil seluruh data tabel dari PostgreSQL dan menyimpannya ke dalam file CSV untuk dicleaning nantinya.

    Parameter standarnya mengambil dari variabel global.

    Parameters:
     db_conn (string): URL koneksi ke database PostgreSQL.
     table_name (string): Nama tabel yang akan diambil datanya.
     raw_output (string): Path file CSV untuk menyimpan data yang diambil (filepath dalam format dockerpath).

    Return:
     raw_output (string): Path file CSV yang berisi data mentah dari PostgreSQL.

    Contoh dalam setup task:

    1. Menggunakan parameter bawaan
     fetch = PythonOperator(
        task_id='fetch_psql',
        python_callable=fetch_psql
     )

    2. Jika mau pakai parameter lain
     fetch = PythonOperator(
            task_id='fetch_psql',
            python_callable=fetch_psql,
            op_kwargs={
                'db_conn':'URL koneksi lain',
                'table_name':'nama tabel lain',
                'raw_output':'path name lain'
            }
     )
    '''

    engine = create_engine(db_conn) # Membuat koneksi ke database PostgreSQL menggunakan SQLAlchemy
    query = f"SELECT * FROM {table_name}" # Query untuk mengambil seluruh data dari tabel yang ditentukan
    df_raw = pd.read_sql(query, con=engine) # Membaca hasil query ke dalam DataFrame pandas
    df_raw.to_csv(raw_output, index=False) # Menyimpan DataFrame ke file CSV tanpa menyertakan index

    return raw_output # Mengembalikan path file CSV yang telah dibuat

def clean_csv(
        raw_output=RAW_OUTPUT,
        clean_output=CLEAN_OUTPUT
):
    '''
    Fungsi untuk membersihkan data dari file CSV yang diambil dari PostgreSQL dan menyimpannya ke dalam file CSV baru.

    Parameter standarnya mengambil dari variabel global.

    Parameters:
     raw_output (string): Path file CSV yang berisi data mentah dari PostgreSQL. (filepath dalam format dockerpath)
     clean_output (string): Path file CSV untuk menyimpan data yang telah dibersihkan. (filepath dalam format dockerpath)

    Return:
     clean_output (string): Path file CSV hasil pembersihan.

    Contoh dalam setup task:

    1. Menggunakan parameter bawaan
     clean = PythonOperator(
        task_id='clean_csv',
        python_callable=clean_csv
     )

    2. Jika mau pakai parameter lain
     clean = PythonOperator(
            task_id='clean_csv',
            python_callable=clean_csv,
            op_kwargs={
                'raw_output':'dockerpath file mentah lain',
                'clean_output':'dockerpath file clean lain',
            }
     )
    '''

    df_clean = pd.read_csv(raw_output) # Membaca data mentah dari file CSV ke dalam DataFrame pandas

    # Normalisasi nama kolom: menghapus karakter non-alfanumerik, mengganti spasi dengan underscore, dan mengubah ke huruf kecil
    df_clean.columns = [
        re.sub(r'[^a-z0-9_]', '', re.sub(r'\s+', '_', col.strip().lower()))
        for col in df_clean.columns
    ]

    df_clean.drop_duplicates(inplace=True) # Menghapus baris duplikat dari DataFrame

    df_clean.dropna(inplace=True) # Menghapus baris yang memiliki nilai NaN dari DataFrame

    df_clean['ccavg'] = df_clean['ccavg'].astype(str).str.replace('/', '.', regex=False).astype(float) # Mengubah tipe data kolom 'ccavg' menjadi float setelah mengganti '/' dengan '.'

    df_clean['experience'] = df_clean['experience'].abs() # Mengubah nilai kolom 'experience' menjadi absolut (positif)

    df_clean['education'] = df_clean['education'].map({
        1: 'Undergraduate',
        2: 'Graduate',
        3: 'Advanced/Professional'
    }) # Mengubah nilai numerik pada kolom 'education' menjadi kategori string yang sesuai

    df_clean['personal_loan'] = df_clean['personal_loan'].map({
        0: 'Rejected',
        1: 'Accepted'
    }) # Mengubah nilai numerik pada kolom 'personal_loan' menjadi kategori string yang sesuai

    # Mengaplikasikan pemetaan kamus {0: 'No', 1: 'Yes'} pada kolom terkait
    for col in ['securities_account', 'cd_account', 'online', 'creditcard']:
        df_clean[col] = df_clean[col].map({0: 'No', 1: 'Yes'})

    df_clean.to_csv(clean_output, index=False) # Menyimpan DataFrame yang telah dibersihkan ke file CSV baru tanpa menyertakan index
    
    return clean_output # Mengembalikan objek DataFrame yang telah bersih

def insert_to_elastic(
        clean_input=CLEAN_OUTPUT,
        es_conn=ES_CONN,
        index_name=TABLE_NAME
):
    '''
    Fungsi untuk mengambil file csv yang sebelumnya sudah dilakukan proses pembersihan lalu diunggah ke elasticsearch.

    Parameter standarnya mengambil dari variabel global.

    Dalam pengunggahan ke elasticsearch, akan dikirimkan secara massal (bulk indexing)
    dengan helpers.bulk dengan id nasabah sebagai _id agar idempotent (tidak terjadi dua kali operasi)

    Parameters:
     clean_input (string): Path file CSV dari CLEAN_OUTPUT yang berisi data yang sudah dibersihkan (filepath dalam format dockerpath)
     es_conn (string): URL koneksi ke Elasticsearch.
     index_name (string): Nama index tujuan yang konsisten di dalam Elasticsearch
    
    Return:
     success_count: int - jumlah dokumen yang berhasil diindeks ke Elasticsearch
    
    Contoh dalam setup task:
    
     1. Menggunakan parameter bawaan
        insert = PythonOperator(
            task_id='insert_to_elastic',
            python_callable=insert_to_elastic
        )
    
     2. Jika mau pakai parameter lain
        insert = PythonOperator(
            task_id='insert_to_elastic',
            python_callable=insert_to_elastic,
            op_kwargs={
                'clean_input':'path file output CSV selain default akan diupload ke elasticsearch',
                'es_conn':'URL koneksi ke Elasticsearch selain default',
                'index_name':'index tujuan yang lain',
            }
        )
    '''

    es = Elasticsearch(es_conn) # Inisialisasi koneksi Elasticsearch
    df_elastic = pd.read_csv(clean_input) # Masukkan CSV yang sudah dibersihkan

    # Menyusun daftar dokumen (actions) untuk dikirim sekaligus melalui mekanisme bulk indexing
    actions = [
        {
            # Menentukan nama index tujuan yang konsisten di Elasticsearch
            '_index': index_name,
            # Menggunakan id nasabah sebagai _id dokumen agar tidak terjadi duplikasi saat DAG dijalankan berulang
            '_id': int(row['id']),
            # Menyertakan seluruh atribut baris sebagai payload dokumen JSON
            '_source': row.to_dict()
        }
        # Melakukan iterasi pada setiap baris di dalam DataFrame bersih
        for _, row in df_elastic.iterrows()
    ]

    # Mengeksekusi pengiriman data secara massal menggunakan helpers.bulk
    success_count, _ = helpers.bulk(es, actions)
    # Mengembalikan jumlah dokumen yang berhasil dimasukkan ke Elasticsearch
    return success_count

# Mendefinisikan konfigurasi DAG Airflow
default_args = {
    'owner': 'Rizqullah',
    'start_date': dt.datetime(2024, 11, 1),
    'retries': 1,
    'retry_delay': dt.timedelta(minutes=1),
}

with DAG(
    dag_id='Thera_DAG',
    default_args=default_args,
    schedule_interval='10-30/10 9 * * 6',
    catchup=False,
    description='ETL Pipeline Thera Bank Personal Loan dari PostgreSQL ke Elasticsearch'
) as dag:

    fetch = PythonOperator(
            task_id='fetch_psql',
            python_callable=fetch_psql
        )

    clean = PythonOperator(
            task_id='clean_csv',
            python_callable=clean_csv
        )

    insert = PythonOperator(
            task_id='insert_to_elastic',
            python_callable=insert_to_elastic
        )

    # Urutan Task
    fetch >> clean >> insert
    