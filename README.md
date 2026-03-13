# Suilens Event-Driven (Go Fiber + RabbitMQ)

Nama : Muhammad Radhiya Arshq

NPM : 2306275885

Implementasi sistem event-driven sederhana untuk skenario rental lensa kamera.

## Tujuan Tugas

Proyek ini memenuhi workload berikut:

- Mengirim dan memproses event antar komponen aplikasi menggunakan RabbitMQ.
- Memiliki minimal 1 producer dan 1 consumer yang saling berkomunikasi via message broker.
- Mendemonstrasikan event dikirim, disimpan di queue, lalu diproses consumer secara real-time.
- Menjelaskan mekanisme komunikasi asynchronous dan perbedaannya dengan request-response.

## Arsitektur Singkat

Alur:

1. Client mengirim HTTP request ke Producer (Fiber).
2. Producer mengubah payload menjadi `LensEvent` lalu publish ke exchange RabbitMQ (`suilens.events`).
3. RabbitMQ merutekan event (berdasarkan routing key) ke queue `suilens.inventory`.
4. Consumer subscribe queue, membaca event, memproses logika bisnis, lalu ACK.

Komponen utama:

- Producer: `cmd/producer/main.go`
- Consumer: `cmd/consumer/main.go`
- Broker helper: `internal/broker/rabbitmq.go`
- Infra broker: `docker-compose.yml`

## Event yang Digunakan

Routing key / event type:

- `lens.rented`
- `lens.returned`
- `lens.low_stock`

Struktur data event (`LensEvent`):

- `event_type`
- `lens_id`
- `lens_name`
- `quantity`
- `timestamp`
- `metadata` (opsional)

## Cara Menjalankan

### Prasyarat

- Go >= 1.24
- Docker + Docker Compose

### Jalankan RabbitMQ

```bash
docker compose up -d
```

RabbitMQ Management UI:

- URL: `http://localhost:15672`
- Username: `admin`
- Password: `admin123`

### Jalankan Consumer

```bash
go run ./cmd/consumer
```

### Jalankan Producer (Fiber API)

```bash
go run ./cmd/producer
```

Producer berjalan di:

- `http://localhost:3000`

Health check:

```bash
curl http://localhost:3000/health
```

## Uji Kirim Beberapa Event

### `curl`

```bash
curl -X POST http://localhost:3000/events/rent \
 -H "Content-Type: application/json" \
 -d '{"lens_id":"L-001","lens_name":"Sony 24-70 GM","quantity":1,"metadata":"order#INV-1001"}'

curl -X POST http://localhost:3000/events/return \
 -H "Content-Type: application/json" \
 -d '{"lens_id":"L-002","lens_name":"Canon 70-200","quantity":2,"metadata":"order#INV-1002"}'

curl -X POST http://localhost:3000/events/low-stock \
 -H "Content-Type: application/json" \
 -d '{"lens_id":"L-003","lens_name":"Sigma 18-35","quantity":1,"metadata":"threshold<=2"}'
```

### PowerShell

```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:3000/events/rent" -ContentType "application/json" -Body '{"lens_id":"L-001","lens_name":"Sony 24-70 GM","quantity":1,"metadata":"order#INV-1001"}'

Invoke-RestMethod -Method Post -Uri "http://localhost:3000/events/return" -ContentType "application/json" -Body '{"lens_id":"L-002","lens_name":"Canon 70-200","quantity":2,"metadata":"order#INV-1002"}'

Invoke-RestMethod -Method Post -Uri "http://localhost:3000/events/low-stock" -ContentType "application/json" -Body '{"lens_id":"L-003","lens_name":"Sigma 18-35","quantity":1,"metadata":"threshold<=2"}'
```

## Bukti Event Disimpan di Queue dan Diproses Real-Time

Langkah demonstrasi:

1. Matikan consumer sementara.
2. Kirim 3-5 event dari producer.
3. Buka RabbitMQ UI, lihat queue `suilens.inventory`.
: Nilai `Ready` akan bertambah (artinya event tersimpan/menunggu diproses).
4. Nyalakan consumer kembali.
5. Lihat log consumer real-time.
: Event diproses satu per satu, lalu `Ready` turun karena message di-ACK.

Contoh output log consumer:

```text
[consumer] event diterima -> type=lens.rented lens=Sony 24-70 GM qty=1 waktu=2026-03-13T14:10:21Z
[consumer] stok dikurangi untuk lens_id=L-001 sebanyak 1
[consumer] event diterima -> type=lens.returned lens=Canon 70-200 qty=2 waktu=2026-03-13T14:10:23Z
[consumer] stok ditambah untuk lens_id=L-002 sebanyak 2
```

Bukti Percobaan :
![alt text](image-2.png)
![alt text](image-3.png)

## Cara Kerja Asynchronous pada Implementasi Ini

Pada endpoint producer, response `202 Accepted` menandakan event sudah diterima producer untuk dipublish ke broker.
Pemrosesan bisnis tidak dilakukan langsung di producer, tetapi oleh consumer secara terpisah.
Akibatnya, producer dan consumer tidak harus hidup pada kecepatan yang sama.

Keuntungan:

- Loose coupling: producer tidak tahu detail logic consumer.
- Lebih tahan lonjakan beban: event ditampung dulu di queue.
- Dapat menambah consumer baru tanpa mengubah producer.

## Bedanya dengan Request-Response Biasa

Request-response sinkron:

- Client menunggu server memproses sampai selesai lalu baru dapat hasil final.
- Jika service tujuan lambat/down, request ikut lambat/gagal.

Event-driven asinkron:

- Producer hanya memastikan event berhasil dikirim ke broker.
- Pemrosesan dilanjutkan oleh consumer di belakang layar.
- Jika consumer terlambat, event tetap aman menunggu di queue (durable + persistent message).

## Asumsi dan Keputusan Implementasi

- Hanya 1 queue (`suilens.inventory`) untuk 3 jenis event.
- Exchange menggunakan tipe `direct` dengan routing key per event type.
- Queue durable dan message persistent untuk ketahanan dasar saat restart broker.
- Consumer menggunakan manual ACK agar status proses message jelas.
- Tidak mengaktifkan dead-letter queue pada versi ini (bisa jadi pengembangan lanjutan).

## Penggunaan Generative AI

Selama pengerjaan, saya menggunakan:

- GitHub Copilot (model: GPT-5.3-Codex)

Penggunaan AI difokuskan untuk:

- membantu review struktur event-driven,
- menyusun implementasi producer/consumer RabbitMQ,
- menyusun dokumentasi README agar sesuai requirement tugas.

Seluruh hasil tetap ditinjau, dijalankan, dan diverifikasi ulang secara manual.
