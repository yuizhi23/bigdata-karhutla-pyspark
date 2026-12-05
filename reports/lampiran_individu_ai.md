# LAMPIRAN INDIVIDU: KONTRIBUSI ANGGOTA & DEKLARASI PENGGUNAAN GENERATIVE AI
## Mata Kuliah: Big Data and Artificial Intelligence (Midterm Project)
**Topik**: Analisis Pola Temporal dan Spasial Hotspot Karhutla di Indonesia dari Data Satelit NASA FIRMS (VIIRS S-NPP 375 m)  
**Institusi**: S1 Informatika, Telkom University  
**Nama Kelompok**: lancar  

---

### BAGIAN A: FORMULIR KONTRIBUSI ANGGOTA TIM

| No | Nama Mahasiswa | NIM | Peran Utama & Tanggung Jawab dalam Proyek | Persentase Kontribusi (%) | Tanda Tangan |
|---|---|---|---|---|---|
| 1 | **YUKIE RAMADHANI KIYOSHI** | 103012300093 | Inisiasi studi kasus dan perumusan pertanyaan analitik (BPBD & KLHK), pengunduhan dan verifikasi data arsip NASA FIRMS, setup environment lokal (OpenJDK 17, PySpark 3.5.9 di macOS arm64), penulisan skrip ingestion dan skema StructType eksplisit (`01_ingestion.ipynb`), evaluasi karakteristik 5V Big Data dan desain arsitektur Lakehouse Parquet (`02_profile_architecture.ipynb`), perancangan pipeline preprocessing geospasial filter batas kepulauan Indonesia dan 4-tahap Quality Gate (`04_preprocessing_quality.ipynb`), serta penyusunan laporan tertulis bab metodologi dan arsitektur data. | 50% | <img src="ttd_yuki.png" height="42" alt="TTD Yuki"> |
| 2 | **IRHAM MUHAMMAD HAMZAH** | 103012330077 | Eksplorasi data awal (EDA) dan analisis statistik deskriptif terhadap 4,53 juta data mentah, pembuatan kode visualisasi analitik (tren tahunan, pola musiman, peta densitas spasial, dan komparasi iklim di folder `figures/`), implementasi PySpark DataFrame API dan penulisan query Spark SQL kompleks (`05_pyspark_sql_timing.ipynb`), pengujian waktu komputasi (benchmarking cold vs warm JVM 3x iterasi), analisis lanjutan indeks musiman (MSI) dan kuadran risiko spasial P75 (`06_advanced_analysis.ipynb`), serta perancangan slide presentasi dan video rekaman demonstrasi. | 50% | <img src="ttd_irham.png" height="42" alt="TTD Irham"> |

---

### BAGIAN B: DEKLARASI PENGGUNAAN AI GENERATIF (GENERATIVE AI DECLARATION)

Sesuai dengan prinsip integritas akademik dan etika ilmiah yang berlaku di Program Studi S1 Informatika Telkom University, Kelompok **lancar** menyatakan bahwa kami memanfaatkan alat kecerdasan buatan (*Generative AI Tools*) semata-mata sebagai **sarana konsultasi teknis, pengecekan sintaksis, dan asistensi penanganan galat (*debugging*)**, serupa dengan fungsi dokumentasi daring atau forum pemrograman. 

Perumusan ide, logika pemrosesan data terdistribusi PySpark, eksekusi kode, interpretasi statistik, dan penulisan laporan analitis dilakukan serta dipahami secara mandiri oleh anggota tim.

Berikut rincian transparansi penggunaan AI generatif:

#### 1. Identitas Alat AI yang Digunakan
- **Nama Model / Alat**: ChatGPT (OpenAI) & Gemini (Google)
- **Tujuan Penggunaan**: Konsultasi sintaks Python/PySpark, referensi dokumentasi fungsi, dan penanganan pesan kesalahan (*debugging*).
- **Pengguna**: Yukie Ramadhani Kiyoshi & Irham Muhammad Hamzah (Kelompok: lancar)

#### 2. Rincian Pemanfaatan AI per Tahapan Proyek

| Tahapan Proyek | Tujuan & Bentuk Bantuan AI | Bagian / Modul Terkait | Cara Mahasiswa Mengerjakan & Memverifikasi Hasil |
|---|---|---|---|
| **Tahap 1: Setup & Ingestion** | Konsultasi resolusi kendala kompatibilitas Java runtime di macOS Apple Silicon dan format penulisan skema StructType eksplisit PySpark. | `notebooks/01_ingestion.ipynb` & `requirements.txt` | Mahasiswa mengonfigurasi `JAVA_HOME` secara mandiri, menjalankan `spark.range(10).show()` di JupyterLab lokal, dan memverifikasi kesesuaian tipe kolom dari data mentah CSV NASA FIRMS. |
| **Tahap 2: Profiling & Arsitektur** | Referensi sintaks markdown/Mermaid untuk visualisasi bagan alur pipeline arsitektur data. | `notebooks/02_profile_architecture.ipynb` | Mahasiswa merumuskan perbandingan SQL vs NoSQL dan argumen Lakehouse berdasarkan materi perkuliahan, serta mengecek nilai unik kolom kategori (`confidence`, `type`). |
| **Tahap 3: EDA & Visualisasi** | Konsultasi sintaks parameter Matplotlib/Seaborn untuk rotasi label sumbu X dan pengaturan layout subplot. | `notebooks/03_eda.ipynb` & folder `figures/` | Mahasiswa menyusun logika agregasi PySpark, memastikan tidak terjadi lonjakan memori (hanya data agregat kecil yang diplot), dan memvalidasi kebenaran angka puncak musiman. |
| **Tahap 4: Preprocessing & Quality** | Diskusi pemilihan fungsi built-in PySpark (`when`, `col`, `between`) untuk filter rentang nilai koordinat. | `notebooks/04_preprocessing_quality.ipynb` | Mahasiswa memetakan batas koordinat kepulauan Indonesia secara manual, merancang 4 assertions Quality Gate, dan mengaudit tabel perubahan baris (4,53 juta menjadi 1,68 juta). |
| **Tahap 5: PySpark SQL & Timing** | Pengecekan sintaks fungsi Window (`dense_rank`) pada PySpark SQL dan modul pewaktuan `time.perf_counter`. | `notebooks/05_pyspark_sql_timing.ipynb` | Mahasiswa menulis logika query SQL mandiri, menguji validasi kesetaraan hasil (DataFrame API minus Spark SQL menghasilkan 0 baris), dan mengukur variabilitas runtime 3x iterasi. |
| **Tahap 6: Analisis Lanjutan** | Konsultasi penulisan formula matematika LaTeX untuk normalisasi indeks musiman (MSI). | `notebooks/06_advanced_analysis.ipynb` | Mahasiswa menentukan ambang batas persentil P75 untuk kuadran risiko, mengidentifikasi 278 grid kritis, dan merumuskan analisis kebijakan penanganan karhutla. |
| **Tahap 7 & 8: Dokumentasi & Deliverable** | Pengecekan kerapian tata bahasa dan format tabel markdown pada draf laporan. | Dokumen di folder `reports/` dan `README.md` | Mahasiswa menulis seluruh isi laporan, memverifikasi kesesuaian setiap angka terhadap output notebook, dan menyusun materi slide presentasi serta rekaman video. |

#### 3. Contoh Prompt Nyata yang Digunakan Mahasiswa
1. *"Bagaimana cara setting environment PySpark 3.5 lokal di macOS arm64 agar tidak bentrok dengan versi Java (OpenJDK 17)?"*
2. *"Berikan contoh sintaks PySpark untuk menyaring baris berdasarkan multiple condition latitude dan longitude menggunakan functions.when() dan col()."*
3. *"Bagaimana sintaks Window spec di Spark SQL untuk dense_rank berdasarkan agregasi count data terpartisi kelompok pulau?"*
4. *"Bantu atur format label tanggal pada grafik matplotlib agar tidak bertumpuk saat plotting 12 bulan."*

#### 4. Pernyataan Tanggung Jawab Akademik
Kelompok **lancar** (Yukie Ramadhani Kiyoshi & Irham Muhammad Hamzah) menegaskan bahwa seluruh pekerjaan konseptual, penulisan kode PySpark, eksekusi komputasi pada perangkat lokal, pengolahan data riil NASA FIRMS, perumusan kesimpulan, serta pembuatan materi presentasi dilakukan secara langsung dan bertanggung jawab oleh kami berdua. 

Penggunaan AI generatif hanya diposisikan sebagai alat bantu sekunder untuk asistensi sintaksis dan pencarian referensi teknis. Seluruh kode, hasil numerik, dan analisis dalam berkas tugas ini dapat kami pertanggungjawabkan serta kami demonstrasikan secara tuntas.

Bandung, 3 November 2026  
Kelompok: **lancar**

| Anggota Tim 1 | Anggota Tim 2 |
| :---: | :---: |
| <img src="ttd_yuki.png" height="70" alt="TTD Yukie Ramadhani Kiyoshi"><br> | <img src="ttd_irham.png" height="70" alt="TTD Irham Muhammad Hamzah"><br> |
| **YUKIE RAMADHANI KIYOSHI** | **IRHAM MUHAMMAD HAMZAH** |
| NIM: 103012300093 | NIM: 103012330077 |
