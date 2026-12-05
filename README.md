# End-to-End Big Data Analytics with PySpark: Analisis Hotspot Karhutla di Indonesia (NASA FIRMS VIIRS S-NPP 375 m)

[![Python 3.11](https://img.shields.io/badge/Python-3.11.16-blue.svg)](https://www.python.org/)
[![PySpark 3.5.9](https://img.shields.io/badge/PySpark-3.5.9-orange.svg)](https://spark.apache.org/)
[![OpenJDK 17](https://img.shields.io/badge/OpenJDK-17.0.21-red.svg)](https://openjdk.org/)
[![Platform](https://img.shields.io/badge/Platform-macOS%20Apple%20Silicon%20(arm64)-lightgrey.svg)]()

> **Midterm Project Mata Kuliah**: Big Data and Artificial Intelligence  
> **Program Studi**: S1 Informatika, Telkom University  
> **Kelompok**: lancar (Anggota: Yukie Ramadhani Kiyoshi (103012300093) & Irham Muhammad Hamzah (103012330077))  
> **Video Presentasi & Demonstrasi (YouTube)**: [https://youtu.be/pmHYAHi5440](https://youtu.be/pmHYAHi5440)  
> **Pengguna Hasil Analitik**: Badan Penanggulangan Bencana Daerah (BPBD) & Kementerian Lingkungan Hidup dan Kehutanan (KLHK)  
> **Tujuan Kebijakan**: Penentuan prioritas patroli darat Manggala Agni dan penjadwalan kesiapsiagaan operasi pemadaman (*water bombing* dan TMC) musim kemarau.

---

## 1. Provenance Data & Cara Memperoleh Dataset

Dataset anomali termal (*hotspot*) yang digunakan dalam proyek ini diunduh secara resmi melalui portal arsip data satelit NASA FIRMS (*Fire Information for Resource Management System*).

### Detail Permintaan Unduhan (Download Provenance)
- **Portal Sumber**: [NASA Earthdata FIRMS Archive Download](https://firms.modaps.eosdis.nasa.gov/download/)
- **Download ID**: `831908`
- **Data Source**: `suomi-viirs-c2` (VIIRS Suomi-NPP 375 m)
- **Bounding Box Regional**: Bujur 90,9° BT s/d 153,1° BT, Lintang 15,0° LS s/d 11,3° LU
- **Rentang Tanggal Permintaan**: `2019-01-01` sampai `2026-10-27`
- **Rentang Tanggal Aktual pada Data**: `2019-01-01` sampai `2026-10-26` (rekaman orbit satelit memiliki jeda penutupan harian)
- **Tanggal Akses Unduh**: 27 Oktober 2026
- **Format File**: Berkas arsip ZIP (`DL_FIRE_SV-C2_831908.zip`, 80.7 MB) berisi 2 berkas CSV dan 1 Readme.txt:
  1. `fire_archive_SV-C2_831908.csv` (286.41 MB; 3.676.003 baris data sains standar periode 2019 s/d 30 Juni 2026)
  2. `fire_nrt_SV-C2_831908.csv` (69.36 MB; 861.922 baris data Near Real-Time periode 1 Juli 2026 s/d 26 Oktober 2026)
  3. `Readme.txt` (Rujukan ke dokumentasi NASA FIRMS)

### Lisensi dan Sitasi
> *"We acknowledge the use of data and/or imagery from NASA's Fire Information for Resource Management System (FIRMS) (https://earthdata.nasa.gov/firms), part of the NASA Earth Observing System Data and Information System (EOSDIS). NASA FIRMS Archive Download ID: 831908, sensor VIIRS Suomi-NPP 375m (suomi-viirs-c2)."*

---

## 2. Struktur Direktori Proyek

Proyek ini disusun dengan struktur standar industri yang memisahkan data mentah, data olahan, notebook analisis, laporan, dan visualisasi:

```text
big data/
├── data/
│   ├── raw/                                  # Data CSV mentah dari NASA FIRMS
│   │   ├── fire_archive_SV-C2_831908.csv
│   │   ├── fire_nrt_SV-C2_831908.csv
│   │   └── Readme.txt
│   └── processed/                            # Data olahan format Apache Parquet
│       ├── fire_unified_parquet/             # Dataset terpadu terpartisi 'year' (97.08 MB)
│       └── fire_clean_parquet/               # Dataset bersih karhutla Indonesia terpartisi 'year' & 'island_group' (63.11 MB)
├── notebooks/                                # Jupyter Notebooks analisis bertahap
│   ├── 01_ingestion.ipynb                    # Tahap 1: Setup Lingkungan, Ingestion, & Parquet Benchmark
│   ├── 02_profile_architecture.ipynb         # Tahap 2: Profiling 5V, Data Dictionary, & Desain Arsitektur
│   ├── 03_eda.ipynb                          # Tahap 3: Exploratory Data Analysis & 4 Visualisasi Utama
│   ├── 04_preprocessing_quality.ipynb        # Tahap 4: Preprocessing Pipeline, Feature Engineering, & Quality Gate
│   ├── 05_pyspark_sql_timing.ipynb           # Tahap 5: 5 Operasi PySpark, Spark SQL, & Pengukuran Waktu
│   └── 06_advanced_analysis.ipynb            # Tahap 6: Analisis Lanjutan (Indeks Musiman, Kuadran Risiko, Komparasi Iklim)
├── figures/                                  # Gambar visualisasi resolusi tinggi (300 DPI)
│   ├── 01_hotspot_tren_tahunan.png
│   ├── 02_pola_musiman_bulanan.png
│   ├── 03_peta_densitas_spasial_grid.png
│   ├── 04_distribusi_frp_confidence.png
│   ├── 05_indeks_musiman_pulau.png
│   └── 06_komparasi_iklim_jan_okt.png
├── reports/                                  # Laporan analitis dan materi presentasi
│   ├── laporan_analisis.md                   # Laporan analitis komprehensif lengkap
│   ├── kerangka_presentasi.md                # Kerangka slide presentasi (8 slide, 7 menit + 5 menit demo)
│   └── lampiran_individu_ai.md               # Formulir kontribusi anggota & deklarasi AI generatif
├── scratch/                                  # Skrip generator dan artefak komputasi pendukung
├── requirements.txt                          # Daftar dependensi Python
└── README.md                                 # Dokumentasi utama proyek
```

---

## 3. Spesifikasi Lingkungan Komputasi & Dependensi

Proyek ini dibangun dan diuji pada lingkungan:
- **Sistem Operasi**: macOS Sequoia (Apple Silicon `arm64`)
- **Memori RAM**: 16 GB Unified Memory
- **Java Virtual Machine**: **OpenJDK 17 LTS** (`openjdk 17.0.21.0.2`) terpasang via Homebrew di `/opt/homebrew/opt/openjdk@17`
- **Python Runtime**: **Python 3.11.16** dalam virtual environment (`.venv`)
- **Apache Spark**: **PySpark 3.5.9** (mode lokal `local[*]`, alokasi driver memory `4g`, timezone `UTC`)
- **Seed Acak**: `42` untuk seluruh fungsi sampel dan visualisasi acak

---

## 4. Panduan Menjalankan Proyek (Reproducibility Guide)

Ikuti langkah-langkah berikut untuk mereproduksi seluruh hasil dari awal:

### Langkah 1: Kloning / Buka Direktori Kerja
```bash
cd "/Users/yukiekiyoshi/Downloads/big data"
```

### Langkah 2: Pastikan Java 17 dan Python 3.11 Terpasang
```bash
# Pastikan OpenJDK 17 tersedia
/opt/homebrew/opt/openjdk@17/bin/java -version

# Buat virtual environment berbasis Python 3.11
python3.11 -m venv .venv
source .venv/bin/activate

# Pasang dependensi
pip install --upgrade pip
pip install -r requirements.txt
```

### Langkah 3: Eksekusi Notebook Secara Berurutan
Seluruh notebook dapat dijalankan langsung melalui JupyterLab atau dieksekusi otomatis dari terminal menggunakan `jupyter nbconvert`:

```bash
# Set environment variable agar PySpark menggunakan driver dan worker yang konsisten
export JAVA_HOME="/opt/homebrew/opt/openjdk@17"
export PATH="$JAVA_HOME/bin:$PATH"
export PYSPARK_PYTHON="$(pwd)/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$(pwd)/.venv/bin/python"

# 1. Tahap 1: Setup Lingkungan dan Ingestion
jupyter nbconvert --to notebook --execute --inplace notebooks/01_ingestion.ipynb

# 2. Tahap 2: Profiling Data, 5V, dan Desain Arsitektur
jupyter nbconvert --to notebook --execute --inplace notebooks/02_profile_architecture.ipynb

# 3. Tahap 3: Exploratory Data Analysis & Pembuatan Grafik
jupyter nbconvert --to notebook --execute --inplace notebooks/03_eda.ipynb

# 4. Tahap 4: Preprocessing Pipeline & Quality Gates
jupyter nbconvert --to notebook --execute --inplace notebooks/04_preprocessing_quality.ipynb

# 5. Tahap 5: Operasi PySpark DataFrame API, Spark SQL, & Benchmarking Waktu
jupyter nbconvert --to notebook --execute --inplace notebooks/05_pyspark_sql_timing.ipynb

# 6. Tahap 6: Analisis Lanjutan (Indeks Musiman, Kuadran Risiko, Komparasi Iklim)
jupyter nbconvert --to notebook --execute --inplace notebooks/06_advanced_analysis.ipynb
```

---

## 5. Ringkasan Temuan Kunci & Rekomendasi Kebijakan

1. **Konsentrasi Geografis (64,4% di Dua Pulau)**:
   - Dari 1.689.751 titik karhutla tervalidasi di Indonesia, **Kalimantan menyumbang 716.035 titik (42,38%)** dan **Sumatera menyumbang 372.561 titik (22,05%)**.
   - Episentrum kebakaran terparah nasional berada di **Kabupaten Ogan Komering Ilir (Sumatera Selatan)** pada grid sel `-3.5_105.0` (29.852 titik; 262.209 MW akumulasi FRP).
2. **Karakteristik Musiman**:
   - Puncak kebakaran nasional terkonsentrasi pada bulan **Agustus hingga Oktober**.
   - **Sumatera memiliki pola musiman ganda (*bimodal*)**: puncak awal di pesisir Riau pada **Februari–Maret** dan puncak utama di selatan pada **September–Oktober**.
   - **Kalimantan memiliki puncak tunggal ekstrem (*monomodal*)**: anomali kebakaran melonjak hingga **5 kali lipat (Indeks Musiman 504,4) pada bulan September**.
3. **Zonasi Kuadran Risiko untuk BPBD & KLHK**:
   - Sebanyak **79,87% kebakaran nasional terkonsentrasi hanya pada 278 sel grid Kuadran 1 (Risiko Ekstrem)**.
   - Posko patroli darat Manggala Agni direkomendasikan dipusatkan pada 278 grid ini, dan helikopter *water bombing* diprioritaskan merespons titik dengan status `confidence == 'h'` dan nilai `FRP >= 50 MW` dalam tempo kurang dari 2 jam pasca deteksi satelit.

---

## 6. Keterbatasan Metodologis

1. **Hotspot Bukan Luas Hektar Terbakar**: Hotspot satelit VIIRS adalah anomali suhu kecerahan piksel sensor, bukan luasan fisik terbakar. Kebakaran gambut bawah permukaan (*subsurface smoldering*) yang tidak memancarkan radiasi termal ke atmosfer berpotensi tidak terdeteksi (*false negative*).
2. **Efek Tutupan Awan**: Sensor optik inframerah tidak dapat menembus awan hujan tebal atau asap kebakaran pekat, sehingga angka hotspot saat cuaca mendung cenderung *underestimated*.
3. **Data Parsial NRT 2026**: Rekaman tahun 2026 berstatus Near Real-Time dan hanya mencakup periode hingga 26 Oktober 2026. Perbandingan terhadap tahun-tahun sebelumnya harus disetarakan pada periode bulan yang sama (Januari–Oktober).
4. **Alasan Tidak Menggunakan Machine Learning**: Penilaian menekankan pemahaman proses dan keterlacakan hasil. Titik panas satelit memiliki autokorelasi spasial-temporal tinggi yang rentan kebocoran data (*data leakage*) jika dipaksakan menggunakan model ML acak. Pendekatan analitik agregatif PySpark SQL terbukti 100% transparan, dapat diaudit, dan langsung aplikatif untuk kebijakan publik.

---
*Dibuat oleh Tim Mahasiswa S1 Informatika Telkom University untuk Midterm Project Big Data & AI (2026).*
