# LAPORAN MIDTERM PROJECT: BIG DATA AND ARTIFICIAL INTELLIGENCE
## End-to-End Big Data Analytics with PySpark: From Data Understanding to Evidence-Based Insights
**Kelompok**: lancar  
**Anggota Tim**:  
1. **YUKIE RAMADHANI KIYOSHI** (NIM: 103012300093)  
2. **IRHAM MUHAMMAD HAMZAH** (NIM: 103012330077)  
**Topik**: Analisis Pola Temporal dan Spasial Hotspot Kebakaran Hutan dan Lahan (Karhutla) di Indonesia dari Data Satelit NASA FIRMS (VIIRS S-NPP 375 m)  
**Program Studi**: S1 Informatika, Telkom University  
**Pengguna Hasil**: Badan Penanggulangan Bencana Daerah (BPBD) & Kementerian Lingkungan Hidup dan Kehutanan (KLHK)  

---

### RINGKASAN EKSEKUTIF
Kebakaran hutan dan lahan (karhutla) di Indonesia merupakan bencana lingkungan dan sosio-ekologis berulang dengan dampak lintas batas (*transboundary haze*). Proyek ini membangun pipeline analitik Big Data berbasis **Apache Spark (PySpark 3.5.9)** dan **Spark SQL** untuk menganalisis **4.537.925 rekaman deteksi titik panas satelit NASA FIRMS** (sensor VIIRS S-NPP 375 m) rentang 1 Januari 2019 hingga 26 Oktober 2026. Melalui pemrosesan terdistribusi lokal pada format kolumnar Parquet, dilakukan pembersihan data yang mereduksi derau non-vegetasi dan anomali termal di luar wilayah NKRI, menghasilkan **1.689.751 titik karhutla Indonesia tervalidasi**. Analisis lanjutan mengungkap bahwa **Kalimantan (42,38%)** dan **Sumatera (22,05%)** merupakan dua episentrum utama, dengan puncak musiman mematikan pada bulan **Agustus hingga Oktober** yang dipicu anomali kemarau El Niño. Dihasilkan segmentasi **278 sel grid spasial berisiko ekstrem (Kuadran 1)** dengan prioritas absolut di **Ogan Komering Ilir (Sumatera Selatan)** dan **Kalimantan Tengah**, yang dapat langsung dijadikan basis operasional patroli darat Manggala Agni dan pengerahan helikopter *water bombing* KLHK.

---

### 1. PENDAHULUAN & PERTANYAAN ANALITIK

#### 1.1 Latar Belakang Masalah
Karakteristik tanah gambut tebal di Sumatera dan Kalimantan yang mengalami degradasi hidrologis menyebabkan karhutla di Indonesia menghasilkan emisi karbon masif dan sulit dipadamkan jika telah menjalar di bawah permukaan (*subsurface smoldering*). Mengingat keterbatasan personel dan armada patroli, pemerintah memerlukan sistem pemantauan berbasis bukti (*evidence-based policy*) yang mampu mengidentifikasi secara presisi **kapan** kesiapsiagaan darurat harus dimobilisasi dan **di mana** intervensi lapangan harus diprioritaskan.

#### 1.2 Pertanyaan Analitik
- **Pertanyaan Utama**: Bagaimana pola temporal dan spasial hotspot karhutla di Indonesia, serta kapan dan di mana risikonya memuncak?
- **Pertanyaan Turunan**:
  1. Wilayah (kelompok pulau dan sel grid 0,5°) mana yang menyumbang hotspot terbanyak dan memiliki akumulasi energi termal terbesar?
  2. Bulan apa puncak musiman karhutla terjadi, dan bagaimana variabilitasnya antar tahun (efek anomali iklim El Niño vs La Niña)?
  3. Apakah hotspot dengan tingkat keyakinan tinggi (*high confidence*) dan energi radiatif besar (*Fire Radiative Power - FRP*) terkonsentrasi pada wilayah atau waktu tertentu?

---

### 2. PROVENANCE DATA & METADATA

#### 2.1 Identitas dan Asal Usul Dataset (Data Provenance)
Data diperoleh melalui pengunduhan arsip resmi NASA FIRMS (*Fire Information for Resource Management System*):
- **Sumber**: NASA FIRMS Archive Download
- **Download ID**: `831908`
- **Data Source**: `suomi-viirs-c2` (VIIRS Suomi National Polar-orbiting Partnership, resolusi spasial 375 m)
- **Bounding Box Regional**: Bujur 90,9° BT s/d 153,1° BT, Lintang 15,0° LS s/d 11,3° LU
- **Rentang Tanggal Permintaan**: 2019-01-01 s/d 2026-10-27
- **Rentang Tanggal Sebenarnya pada Data**: **2019-01-01 s/d 2026-10-26** (rekaman satelit membutuhkan jeda agregasi harian)
- **Waktu & Tanggal Akses Unduh**: 27 Oktober 2026
- **Lokasi Penyimpanan Mentah**: `data/raw/`
  - `fire_archive_SV-C2_831908.csv` (286.41 MB; 3.676.003 baris data; periode 2019-01-01 s/d 2026-06-30; 15 kolom)
  - `fire_nrt_SV-C2_831908.csv` (69.36 MB; 861.922 baris data; periode 2026-07-01 s/d 2026-10-26; 14 kolom)
- **Lisensi dan Sitasi**:
  > *"We acknowledge the use of data and/or imagery from NASA's Fire Information for Resource Management System (FIRMS) (https://earthdata.nasa.gov/firms), part of the NASA Earth Observing System Data and Information System (EOSDIS). NASA FIRMS Archive Download ID: 831908, sensor VIIRS Suomi-NPP 375m (suomi-viirs-c2)."*

#### 2.2 Keterbatasan Awal Data
1. **Cakupan Bounding Box Regional**: Bounding box mencakup sebagian daratan dan perairan negara tetangga (Malaysia, Singapura, Brunei, Timor Leste, Papua Nugini, dan kawasan savana Australia Utara).
2. **Perbedaan Status NRT vs Standar Sains**: Data terbaru (1 Juli – 26 Oktober 2026) berstatus *Near Real-Time (NRT)* tanpa kolom `type` dan diganti produk standar sains dengan jeda sekitar 5 bulan pasca kalibrasi ulang.
3. **Tahun 2026 Bersifat Parsial**: Tahun 2026 belum tuntas (hanya sampai 26 Oktober 2026), sehingga analisis komparatif harus disetarakan pada periode bulan yang sama (Januari–Oktober).

---

### 3. DATA DICTIONARY & KARAKTERISASI 5V BIG DATA

#### 3.1 Data Dictionary Resmi
| Nama Kolom | Tipe PySpark | Satuan | Deskripsi & Interpretasi Fisis |
|---|---|---|---|
| `latitude` | `DoubleType` | Derajat (°) | Lintang pusat piksel deteksi anomali termal (-15,0° s/d 11,3°) |
| `longitude` | `DoubleType` | Derajat (°) | Bujur pusat piksel deteksi anomali termal (90,9° s/d 153,1°) |
| `brightness` | `DoubleType` | Kelvin (K) | Suhu kecerahan channel inframerah gelombang menengah I4 (3,74–4,02 µm) |
| `scan`, `track`| `DoubleType` | Kilometer (km) | Dimensi piksel sepanjang pemindaian (*cross-track*) dan lintasan orbit (*along-track*) |
| `acq_date` | `DateType` | YYYY-MM-DD | Tanggal kalender akuisisi satelit (UTC) |
| `acq_time` | `StringType` | HHMM (UTC) | Waktu akuisisi dalam format 24 jam UTC (mis. `0408` = 11:08 WIB) |
| `confidence`| `StringType` | Kategori | Tingkat keyakinan algoritma: `l` (low), `n` (nominal), `h` (high). **Bukan numerik!** |
| `version` | `StringType` | - | Versi algoritma: `2` (Standar Sains) atau `2.0NRT` (Near Real-Time) |
| `bright_t31`| `DoubleType` | Kelvin (K) | Suhu kecerahan channel termal I5 (11,45 µm) untuk estimasi tutupan awan |
| `frp` | `DoubleType` | MegaWatt (MW) | *Fire Radiative Power* (laju pelepasan energi termal radiatif api aktif) |
| `daynight` | `StringType` | Kategori | Penanda waktu lintasan: Siang (`D`) atau Malam (`N`) |
| `type` | `IntegerType` | Kode | Sumber anomali: `0`=vegetation, `1`=volcano, `2`=static land, `3`=offshore (NULL di NRT) |

#### 3.2 Evaluasi Kritis 5V Big Data Berbasis Bukti
1. **Volume**: Total data mentah mencapai **4.537.925 baris** (355.22 MB CSV), termampatkan menjadi **97.08 MB Parquet Snappy** (reduksi 72.71%). Skala data ini tidak dapat diolah secara interaktif oleh spreadsheet desktop standar.
2. **Variety**: Data berstruktur tabular yang memadukan dimensi geospasial kontinu, deret waktu diskret, fisika termal radiometri, dan kategori kualitatif.
3. **Velocity**: Meskipun satelit VIIRS mengumpulkan data secara kontinu dengan orbit harian dan latensi NRT ~3 jam, pemrosesan pada proyek ini bersifat **Batch Analytics**, bukan stream real-time. Klaim streaming tidak digunakan karena berkas dianalisis sebagai unduhan arsip historis statis.
4. **Veracity**:
   - 100% lengkap pada 15 atribut utama; 861.922 missing khusus pada kolom `type` data NRT.
   - Hotspot hanyalah indikasi suhu piksel satelit, **bukan luas hektar terbakar dan bukan tingkat ketebalan asap**.
   - Ditemukan derau anomali berupa suar gas lepas pantai (48.066 titik) dan gunung berapi (24.638 titik).
5. **Value**: Menyediakan bukti kuantitatif bagi BPBD dan KLHK untuk menentukan zonasi siaga darurat, optimalisasi anggaran patroli, dan penjadwalan Teknologi Modifikasi Cuaca (TMC).

---

### 4. ARSITEKTUR DATA & PERBANDINGAN KOMPARATIF

#### 4.1 Desain Arsitektur Data Pipeline
```
[NASA FIRMS Archive & NRT CSV] 
       │
       ▼
[Ingestion: PySpark StructType Eksplisit & Unifikasi]
       │
       ▼
[Storage: Local Lakehouse Parquet terpartisi 'year' (Snappy)]
       │
       ▼
[Processing: Data Cleaning, Deduplikasi, Filter Spasial NKRI & Feature Engineering]
       │
       ▼
[Storage Bersih: data/processed/fire_clean_parquet terpartisi 'year' & 'island_group']
       │
       ▼
[Analytics: Spark SQL & PySpark Window Functions, Indeks Musiman, Kuadran Risiko]
       │
       ▼
[Output: Evidence-Based Insights & Peta Zonasi Prioritas BPBD/KLHK]
```

#### 4.2 Perbandingan Komparatif: SQL vs NoSQL dan Data Warehouse vs Data Lake
- **SQL / Relasional-Kolumnar vs NoSQL**: Format kolumnar Parquet dan Spark SQL jauh lebih efisien untuk analisis OLAP (*Online Analytical Processing*) masif dibandingkan basis data dokumen NoSQL (MongoDB/Cassandra). NoSQL menyimpan redundansi nama kunci (*key names*) per baris yang memperbesar ukuran disk dan lambat dalam operasi pemindaian kolom (*column scan*).
- **Data Warehouse vs Data Lake**: Pendekatan **Data Lakehouse Lokal (Parquet + Apache Spark)** dipilih karena menghindari ketergantungan pada lisensi server basis data komersial (*vendor lock-in*), mendukung format terbuka standar industri, dan memungkinkan eksekusi analitik statistik terdistribusi secara *self-contained* pada komputer lokal penguji.

---

### 5. PREPROCESSING DATA, AUDIT REKAMAN, & QUALITY GATES

#### 5.1 Tahapan Transformasi & Pembersihan
1. **Eliminasi Anomali Fisik**: Menghapus 1 rekaman dengan nilai `bright_t31 <= 0.0 K` akibat galat transmisi sensor.
2. **Deduplikasi Spatiotemporal**: Menghapus 1 rekaman duplikat identik pada koordinat dan waktu lintasan yang sama.
3. **Penyaringan Tipe Sumber Api (*Type Filtering*)**: Mengisolasi tipe kebakaran vegetasi (`type=0`) dan mempertahankan data NRT (dengan asumsi status NRT), mengeliminasi **160.223 titik non-vegetasi** (vulkanik, industri darat, gas flaring lepas pantai).
4. **Penyaringan Spasial Kepulauan Indonesia**: Menerapkan batas wilayah kelompok pulau utama Indonesia:
   - Sumatera: 6° LU s/d 6° LS, 95° s/d 106° BT
   - Kalimantan: 4,5° LU s/d 4,5° LS, 108,5° s/d 119,5° BT
   - Jawa & Bali - Nusa Tenggara: 5,5° s/d 11° LS, 105° s/d 126° BT
   - Sulawesi: 2,5° LU s/d 6° LS, 118,5° s/d 125,5° BT
   - Maluku: 3° LU s/d 9° LS, 125,5° s/d 135° BT
   - Papua: 1,5° LU s/d 9,5° LS, 130° s/d 141° BT
   - Mengeliminasi **2.687.949 rekaman** yang berada di luar NKRI (terutama savana Australia Utara dan laut bebas).

#### 5.2 Tabel Audit Perubahan Rekaman Data
| Tahap Transformasi | Rekaman Sesudah | Delta Tereliminasi | Alasan Metodologis |
|---|---|---|---|
| **0. Data Mentah Awal** | 4.537.925 | 0 | Titik api awal di seluruh bounding box regional |
| **1. Filter Anomali Suhu (`bright_t31 <= 0`)** | 4.537.924 | 1 | Galat fisik sensor (suhu <= 0 Kelvin mustahil) |
| **2. Deduplikasi Spatiotemporal** | 4.537.923 | 1 | Menghapus rekaman observasi ganda |
| **3. Filter Tipe Sumber Api** | 4.377.700 | 160.223 | Menghapus gunung berapi, anjungan minyak, dan industri |
| **4. Filter Spasial Wilayah Indonesia** | **1.689.751** | 2.687.949 | Mengisolasi wilayah berdaulat kepulauan Indonesia |

#### 5.3 Hasil Quality Checks (Quality Gate)
- **QC 1 (Deduplikasi)**: Total 1.689.751 baris == Distinct(lat, lon, date, time) → **PASS (LULUS)**
- **QC 2 (Batas Wilayah)**: Jumlah titik di luar batas NKRI = 0 → **PASS (LULUS)**
- **QC 3 (Domain Fisik & Waktu)**: FRP >= 0, T31 > 0, Tanggal <= 2026-10-27, Timestamp valid → **PASS (LULUS)**
- **QC 4 (Integritas Tipe)**: Rekaman dengan tipe non-vegetasi (1, 2, 3) = 0 → **PASS (LULUS)**

---

### 6. HASIL OPERASI PYSPARK, SPARK SQL, & BENCHMARK WAKTU

#### 6.1 Validasi Komparasi Spark SQL vs DataFrame API
Dua pertanyaan analitik diuji secara independen menggunakan Spark SQL dan PySpark DataFrame API:
1. *Ranking Kerawanan Pulau pada Puncak El Niño 2019*:
   - Hasil Kalimantan (181.225 titik, avg FRP 8.55 MW), Sumatera (144.493 titik, avg FRP 8.56 MW), Jawa-NT (63.793 titik).
   - Selisih baris (DataFrame API minus Spark SQL): **0 (100% Identik)**.
2. *Top 5 Grid Spasial dengan Akumulasi FRP Terbesar*:
   - Hasil Grid `-3.5_105.0` (Sumatera: 29.852 titik, 262.209,84 MW FRP), `-2.0_103.5` (Sumatera: 12.549 titik, 204.343,16 MW), `-2.0_110.0` (Kalimantan: 23.304 titik, 202.469,04 MW).
   - Selisih baris: **0 (100% Identik)**.

#### 6.2 Benchmark Waktu Komputasi Rigor
Diuji dengan 3 kali pengulangan konsisten:
- **Pipeline 1 (Agregasi Grid & Sorting)**: Iterasi 1 = 0,4354s (*cold start*), Iterasi 2 = 0,3328s, Iterasi 3 = 0,3182s (*best warm*). Rata-rata: **0,3621 detik**.
- **Pipeline 2 (Window Partition & Dense Ranking)**: Iterasi 1 = 0,2257s, Iterasi 2 = 0,1365s, Iterasi 3 = 0,1333s (*best warm*). Rata-rata: **0,1652 detik**.
- **Analisis Keterbatasan Pengukuran**: Iterasi pertama selalu lebih lambat akibat inisialisasi *JVM runtime*, kompilasi *Catalyst Optimizer Whole-Stage CodeGen*, dan pemuatan blok Parquet dari disk fisik. Pemuatan berulang terakselerasi drastis berkat *OS page cache* dan eksekusi terkompilasi Spark.

---

### 7. TEMUAN ANALISIS UTAMA BERBASIS BUKTI

#### TEMUAN 1: Konsentrasi Spasial Ekstrem di Kalimantan dan Sumatera
- **Bukti Empiris**: Dari 1.689.751 titik karhutla bersih di Indonesia, **Kalimantan menyumbang 716.035 titik (42,38%)** dan **Sumatera menyumbang 372.561 titik (22,05%)**. Dua pulau ini menguasai **64,43%** dari total anomali kebakaran nasional.
- **Zonasi Mikro**: Berdasarkan segmentasi kuadran risiko grid 0,5°, terdapat **278 grid sel kritis (Kuadran 1)** yang mencakup 79,87% total kebakaran nasional. Grid paling berbahaya di Indonesia berada di koordinat `grid_id = -3.5_105.0` (Kabupaten Ogan Komering Ilir, Sumatera Selatan) dengan akumulasi **29.852 titik panas** dan total energi **262.209,84 MegaWatt FRP**.

#### TEMUAN 2: Dinamika Musiman Ekuatorial Ganda di Sumatera vs Monomodal di Kalimantan
- **Bukti Empiris (Indeks Musiman Bulanan - MSI)**:
  - **Kalimantan**: Memiliki pola musiman tunggal (*monomodal*) yang teramat tajam pada bulan **September (MSI = 504.4)**, di mana kejadian kebakaran mencapai **5 kali lipat** di atas rata-rata normal tahunan.
  - **Sumatera**: Memperlihatkan pola musiman ganda (*bimodal*), yaitu puncak minor pada **Februari–Maret (MSI = 50.6 s/d 86.6)** di pesisir Riau, dan puncak utama masif pada **September–Oktober (MSI = 353.7 s/d 286.2)** di wilayah gambut Sumatera Bagian Selatan.
  - **Jawa, Bali, Nusa Tenggara, dan Papua**: Puncak kerawanan bergeser lebih lambat pada **Oktober (MSI = 370.7 s/d 464.5)** akibat keterlambatan monsun hujan di belahan bumi selatan.

#### TEMUAN 3: Korelasi Signifikan Tingkat Keyakinan (*Confidence*) terhadap Intensitas Energi Termal (*FRP*)
- **Bukti Empiris**: Pengujian distribusi statistik membuktikan bahwa kategori *High Confidence (`h`)* melepaskan rata-rata energi radiatif sebesar **20,37 MegaWatt (median 13,72 MW)**, hampir **tiga kali lipat** lebih tinggi dibandingkan kategori *Nominal Confidence (`n`)* yang memiliki rata-rata **7,09 MW (median 4,63 MW)**. Titik dengan keyakinan tinggi mencerminkan kebakaran aktif skala besar yang meluas di atas lahan kering dan gambut.

#### TEMUAN 4: Modulasi Masif Fenomena Iklim Global (El Niño vs La Niña)
- **Bukti Empiris (Periode Seragam Januari–Oktober)**:
  - Tahun kemarau ekstrem El Niño 2019 menghasilkan **395.289 titik** karhutla di Indonesia.
  - Sebaliknya, periode basah La Niña (2020–2022) menekan kebakaran hingga titik terendah (**48.382 titik pada 2022**, penurunan 87,7% dibanding 2019).
  - Rebound signifikan terjadi pada kemarau El Niño moderat 2023 (**222.400 titik**, +359% dari 2022).

---

### 8. KETERBATASAN STUDI

1. **Hotspot Bukan Luas Hektar Terbakar (*Burned Area*)**:
   Hotspot satelit VIIRS mendeteksi anomali suhu pancaran termal piksel beresolusi 375 m. Satu piksel deteksi dapat dipicu oleh kobaran kecil bersuhu sangat tinggi atau area luas bersuhu sedang, dan kebakaran gambut bawah permukaan (*subsurface peat fire*) yang tidak memancarkan radiasi termal ke atmosfer dapat luput dari deteksi (*false negative*).
2. **Keterbatasan Pengamatan Optik Akibat Tutupan Awan**:
   Instrumen radiometer optik inframerah tidak dapat menembus tutupan awan konvektif tebal atau asap kebakaran pekat (*heavy smoke plume*), sehingga jumlah hotspot pada hari-hari hujan lebat atau kabut asap ekstrem cenderung *underestimated*.
3. **Karakteristik Data Parsial & NRT Tahun 2026**:
   Data tahun 2026 berstatus Near Real-Time (NRT) dan bersifat parsial hingga 26 Oktober 2026. Produk NRT belum mengalami koreksi sains akhir dan belum memiliki klasifikasi tipe vegetasi, sehingga interpretasi tahun 2026 harus diperlakukan sebagai estimasi awal operasional.

---

### 9. REKOMENDASI EVIDENCE-BASED UNTUK BPBD & KLHK

1. **Jadwal Bertahap Penetapan Status Siaga Darurat Karhutla**:
   - **Sumatera (Riau)**: Penetapan Siaga Darurat Fase 1 harus dimulai sejak **akhir Januari hingga Maret**, disusul Fase 2 pada **Juli hingga Oktober** (Sumatera Bagian Selatan).
   - **Kalimantan**: Mobilisasi penuh posko siaga darurat harus dimulai efektif sejak **1 Juli**, dengan konsentrasi operasi tertinggi pada **Agustus dan September**.
   - **Papua dan Jawa-Nusa Tenggara**: Kesiapsiagaan diperpanjang hingga **akhir Oktober dan November**.
2. **Penempatan Posko Patroli Manggala Agni Berbasis Grid Kuadran 1**:
   Mengalihkan sistem patroli acak menjadi patroli terfokus pada **278 sel grid Kuadran 1**, dengan prioritas utama pangkalan di **Kabupaten Ogan Komering Ilir (Sumsel)** dan koridor **Pulang Pisau – Kotawaringin Timur (Kalteng)**.
3. **Protokol Operasi Water Bombing Berbasis Flag `High Confidence` & `FRP > 50 MW`**:
   Armada helikopter pemadam udara (*water bombing*) harus diprioritaskan secara ketat untuk merespons titik panas dengan indikator `confidence == 'h'` dan nilai `FRP >= 50 MW` dalam tempo kurang dari 2 jam pasca-deteksi satelit guna mencegah api menjalar ke lapisan gambut dalam.
4. **Intervensi Pembasahan Gambut Menjelang Tahun Prediksi El Niño**:
   Ketika BMKG mengeluarkan peringatan dini El Niño (seperti 2019 dan 2023), KLHK dan Badan Restorasi Gambut dan Mangrove (BRGM) harus menginstruksikan penutupan sekat kanal (*canal blocking*) dan pembasahan intensif kubah gambut sebelum bulan Juli.

---
*Laporan proyek ini disusun dan diselesaikan secara kolaboratif oleh Kelompok lancar (Yukie Ramadhani Kiyoshi & Irham Muhammad Hamzah) berdasarkan hasil analisis data riil menggunakan Apache Spark (PySpark 3.5.9) untuk memenuhi tugas Midterm Project mata kuliah Big Data and Artificial Intelligence (2026).*
