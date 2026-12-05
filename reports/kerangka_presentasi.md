# KERANGKA PRESENTASI MIDTERM PROJECT: BIG DATA & AI
## End-to-End Big Data Analytics with PySpark: Karhutla di Indonesia (NASA FIRMS VIIRS)
**Tautan Video Rekaman**: https://youtu.be/pmHYAHi5440  
**Alokasi Waktu**: 7 Menit Presentasi + 5 Menit Tanya Jawab & Demo  
**Jumlah Slide**: 8 Slide Efektif  

---

### SLIDE 1: JUDUL & LATAR BELAKANG (Menit 0:00 - 0:45)
- **Judul**: Analisis Pola Temporal dan Spasial Hotspot Karhutla di Indonesia: From Data Understanding to Evidence-Based Policy
- **Penyusun**: Kelompok "lancar" (Yukie Ramadhani Kiyoshi (103012300093) & Irham Muhammad Hamzah (103012330077)) - S1 Informatika, Telkom University
- **Poin Utama**:
  - Kebakaran hutan dan lahan (karhutla) adalah ancaman tahunan berulang di Indonesia yang merusak ekosistem gambut dan menimbulkan kabut asap lintas batas (*transboundary haze*).
  - Keputusan alokasi patroli dan pemadaman oleh BPBD dan KLHK sering kali terkendala keterbatasan armada.
  - **Tujuan**: Menganalisis 4,53 juta data titik panas satelit NASA FIRMS untuk memetakan kapan dan di mana intervensi karhutla harus diprioritaskan.
- **Poin Bicara (Talking Points)**:
  > *"Selamat pagi Bapak/Ibu dosen penguji. Pada presentasi kali ini, kami memaparkan proyek analitik Big Data berbasis PySpark untuk membedah dinamika hotspot karhutla di Indonesia dari 4,53 juta deteksi satelit NASA FIRMS selama kurun waktu 2019 hingga 2026. Fokus kami adalah menghasilkan wawasan berbasis bukti nyata untuk membantu pengambilan keputusan di BPBD dan KLHK."*

---

### SLIDE 2: PROVENANCE DATA & KARAKTERISASI 5V (Menit 0:45 - 1:45)
- **Konten Visual**: Diagram Ringkas 5V Big Data
  - **Volume**: 4.537.925 baris mentah (355 MB CSV → 97 MB Parquet Snappy terpartisi tahun).
  - **Variety**: Tabular multi-atribut (geospasial lat/lon, temporal acq_date/acq_time, fisika termal brightness/frp, kategorikal confidence/daynight).
  - **Velocity**: Sumber NRT satelit harian (~3 jam latensi), dianalisis secara **Batch Processing** melalui PySpark DataFrame API.
  - **Veracity**: Verifikasi anomali: 1 suhu tidak valid (bright_t31 ≤ 0 K), 1 duplikat, dan eliminasi 160 ribu derau non-vegetasi (gunung berapi & suar gas lepas pantai). Hotspot ≠ (bukan) luas terbakar.
  - **Value**: Menentukan zonasi kuadran risiko dan jadwal penetapan status siaga darurat karhutla.
- **Poin Bicara**:
  > *"Data mentah bersumber dari unduhan resmi NASA FIRMS Download ID 831908 sensor VIIRS S-NPP resolusi 375 meter. Dari sisi 5V, kami menekankan bahwa meskipun data satelit ini bersumber dari satelit harian NRT, pemrosesan lokal kami secara kritis beroperasi dalam model Batch Analytics. Melalui konversi ke format kolumnar Parquet, kami memangkas 72,7% ukuran penyimpanan dan mempercepat eksekusi analitik."*

---

### SLIDE 3: ARSITEKTUR DATA LAKEHOUSE & BENCHMARK SPARK (Menit 1:45 - 2:45)
- **Konten Visual**: Diagram Alur Pipeline Data & Tabel Komparasi Waktu
  - **Arsitektur**: NASA FIRMS CSV → PySpark Ingestion → Storage Lakehouse Parquet Lokal → Cleaning & Feature Engineering → PySpark Window & Spark SQL → Executive Insights.
  - **Mengapa Lakehouse Lokal?**: Format Parquet terbuka, performa OLAP tinggi, dan 100% *self-contained* tanpa perlu server basis data eksternal.
  - **Validasi Spark SQL vs DataFrame API**: Dua pertanyaan analitik diuji secara paralel dan menghasilkan data **100% identik**.
  - **Benchmark Waktu**: Agregasi grid rata-rata 0,36 detik; window ranking 0,16 detik pada Mac Apple Silicon 16 GB.
- **Poin Bicara**:
  > *"Kami mendesain arsitektur Data Lakehouse lokal berbasis Parquet terpartisi ganda (tahun dan pulau). Seluruh logika analitik divalidasi silang antara PySpark DataFrame API dan Spark SQL, di mana keduanya menghasilkan hasil yang 100% identik. Ini menjamin keterlacakan dan keandalan data."*

---

### SLIDE 4: PREPROCESSING & QUALITY GATES (Menit 2:45 - 3:45)
- **Konten Visual**: Bagan Alir Audit Perubahan Rekaman Data
  - **Data Awal**: 4.537.925 baris (mencakup bounding box regional hingga Australia Utara).
  - **Filter Anomali & Deduplikasi**: Mengeliminasi 2 rekaman cacat fisik/duplikat.
  - **Filter Tipe Sumber Api**: Mengeliminasi 160.223 anomali non-vegetasi.
  - **Filter Geografis Kepulauan Indonesia**: Mengeliminasi 2.687.949 anomali luar negeri.
  - **Data Bersih Akhir**: **1.689.751 titik karhutla Indonesia tervalidasi**.
  - **Quality Gates**: Seluruh 4 pengujian mutu (Deduplikasi, Integritas Batas NKRI, Validitas Fisika/Waktu, dan Eksklusi Non-Vegetasi) berstatus **100% PASS**.
- **Poin Bicara**:
  > *"Langkah preprocessing kami sangat ketat dan transparan. Dari 4,53 juta rekaman mentah, 2,68 juta rekaman ternyata berada di luar batas kepulauan Indonesia, terutama di kawasan savana Australia Utara yang masuk dalam kotak unduhan FIRMS. Setelah pemfilteran geografis dan eliminasi derau non-vegetasi, kami menyaring 1,68 juta titik karhutla murni Indonesia yang lolos empat tahap quality gate."*

---

### SLIDE 5: TEMUAN SPASIAL - KALIMANTAN & SUMATERA (Menit 3:45 - 4:45)
- **Konten Visual**: Grafik Peta Densitas Grid Spasial ([figures/03_peta_densitas_spasial_grid.png](figures/03_peta_densitas_spasial_grid.png)) & Bar Distribusi Pulau
  - **Kalimantan**: 716.035 titik (42,38% nasional).
  - **Sumatera**: 372.561 titik (22,05% nasional).
  - **Jawa & Nusa Tenggara**: 276.507 titik (16,36%).
  - **Top 1 Grid Paling Kritis di Indonesia**: `grid_id = -3.5_105.0` di Kabupaten Ogan Komering Ilir (Sumsel) dengan 29.852 titik dan 262.209 MW akumulasi energi termal (FRP).
  - Disusul koridor lahan gambut Kalimantan Tengah (Pulang Pisau, Kotawaringin Timur, Kapuas) dan Kalimantan Barat.
- **Poin Bicara**:
  > *"Secara spasial, 64,4% karhutla Indonesia terkonsentrasi di Kalimantan dan Sumatera. Melalui agregasi grid 0,5 derajat, kami menemukan episentrum kebakaran terparah nasional berada di Kabupaten Ogan Komering Ilir, Sumatera Selatan, serta klaster gambut tebal di Kalimantan Tengah. Wilayah-wilayah ini menjadi hotspot energi tinggi karena sifat pembakaran lahan gambut yang melepaskan energi panas masif."*

---

### SLIDE 6: TEMUAN TEMPORAL & INDEKS MUSIMAN (Menit 4:45 - 5:45)
- **Konten Visual**: Grafik Pola Musiman Bulanan ([figures/02_pola_musiman_bulanan.png](figures/02_pola_musiman_bulanan.png)) & Heatmap Indeks Musiman ([figures/05_indeks_musiman_pulau.png](figures/05_indeks_musiman_pulau.png))
  - **Puncak Nasional**: Agustus hingga Oktober mendominasi >65% karhutla tahunan.
  - **Keunikan Sumatera (Bimodal)**: Memiliki 2 puncak musiman! Puncak awal di Februari–Maret (Riau) dan puncak utama di September–Oktober (Sumsel/Jambi).
  - **Puncak Tajam Kalimantan (Monomodal)**: Memuncak ekstrem di bulan September dengan Indeks Musiman mencapai **504,4** (5 kali lipat rata-rata normal).
  - **Dampak El Niño**: Tahun 2019 menghasilkan 395 ribu titik di Indonesia (periode Jan-Okt), sedangkan tahun basah La Niña 2022 hanya 48 ribu titik (turun 87,7%).
- **Poin Bicara**:
  > *"Secara temporal, kami mengungkap karakteristik unik: Sumatera memiliki pola musiman ganda, dengan ancaman kebakaran tahap pertama muncul di Riau pada bulan Februari-Maret, disusul kebakaran gambut besar di selatan pada September-Oktober. Sebaliknya, Kalimantan memiliki puncak tunggal yang sangat eksplosif di bulan September dengan kejadian lima kali lipat di atas normal. Pola ini sangat dipengaruhi oleh rezim El Niño."*

---

### SLIDE 7: SEGMENTASI KUADRAN RISIKO & REKOMENDASI KEBIJAKAN (Menit 5:45 - 6:45)
- **Konten Visual**: Matriks 4 Kuadran Risiko & Rekomendasi Aksi
  - **Kuadran 1 (Risiko Ekstrem - 278 Sel Grid)**: Mencakup 79,87% total karhutla dan 10,6 juta MegaWatt FRP.
  - **Rekomendasi 1 (Penjadwalan Siaga Darurat)**: BPBD Riau wajib menetapkan status siaga darurat sejak akhir Januari, sedangkan Kalimantan sejak awal Juli.
  - **Rekomendasi 2 (Penempatan Posko Manggala Agni)**: Personel darat dipusatkan pada 278 sel grid Kuadran 1, bukan disebar merata.
  - **Rekomendasi 3 (Protokol Water Bombing Cepat)**: Penugasan helikopter KLHK diprioritaskan pada anomali termal dengan indikator `confidence == 'h'` dan nilai `FRP >= 50 MW` dalam waktu <2 jam pasca deteksi satelit.
- **Poin Bicara**:
  > *"Sebagai wujud evidence-based policy, kami membagi wilayah menjadi 4 kuadran risiko. Hasilnya, 79,9% beban kebakaran nasional terkonsentrasi hanya pada 278 sel grid Kuadran 1. Kami merekomendasikan KLHK dan BPBD untuk memusatkan posko siaga dan patroli Manggala Agni pada 278 grid ini, serta memberlakukan SOP pemadaman udara cepat untuk titik panas dengan FRP di atas 50 MegaWatt."*

---

### SLIDE 8: KESIMPULAN & PENUTUP (Menit 6:45 - 7:00)
- **Kesimpulan Utama**:
  1. Pipeline PySpark berhasil memproses 4,53 juta data satelit menjadi wawasan bersih dan tervalidasi.
  2. Karhutla Indonesia terkonsentrasi 64,4% di Kalimantan dan Sumatera dengan puncak kritis Agustus–Oktober.
  3. Keterbatasan utama: Hotspot adalah indikator radiasi sensorik, bukan luas area terbakar; dan tahun 2026 adalah data parsial NRT.
  4. Analisis berbasis agregasi terbukti lebih transparan, dapat diaudit, dan langsung dapat ditindaklanjuti dibanding model ML *black box*.
- **Poin Bicara**:
  > *"Sebagai penutup, proyek ini membuktikan bahwa pemrosesan Big Data yang tepat, mulai dari pemahaman data hingga quality checks yang disiplin, mampu menghasilkan keputusan strategis yang nyata bagi mitigasi bencana karhutla di Indonesia. Terima kasih, kami siap untuk sesi tanya jawab dan demonstrasi kode."*

---

### PANDUAN SESI DEMO & TANYA JAWAB (5 Menit)
- **Demo Siap Tampil**: Buka notebook `notebooks/01_ingestion.ipynb` hingga `notebooks/06_advanced_analysis.ipynb`. Tunjukkan bahwa seluruh cell telah dieksekusi dengan output nyata (*no empty cells*).
- **Jika Ditanya: "Mengapa tidak menggunakan Machine Learning?"**:
  - *Jawaban*: "Penilaian proyek ini menekankan pemahaman proses, ketepatan implementasi PySpark/SQL, dan keterlacakan hasil. Titik panas satelit memiliki autokorelasi spasial-temporal yang sangat tinggi; penerapan train/test split acak pada ML akan memicu data leakage parah. Pendekatan segmentasi kuadran risiko dan indeks musiman bulanan berbasis PySpark SQL terbukti 100% transparan, bebas halusinasi, dan langsung aplikatif bagi BPBD/KLHK."
- **Jika Ditanya: "Bagaimana menangani data tahun 2026 yang parsial?"**:
  - *Jawaban*: "Tahun 2026 kami tangani secara metodologis sebagai tahun parsial (hanya mencakup data hingga 26 Oktober). Pada analisis komparatif iklim, kami membatasi perbandingan ke periode bulan yang setara, yaitu Januari hingga Oktober di seluruh tahun, sehingga perbandingannya valid (apple-to-apple)."
