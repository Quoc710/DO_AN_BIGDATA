# V2 experiments: how to reproduce Tables 6 to 13 of the paper

Tiếng Việt: xem phần cuối của file này. / Vietnamese version at the end of this file.

This folder holds the second round of measurements (sections 5.4 to 5.12 of `Bai-bao-EN-v2`). The first round (Tables 3 to 5, 135 runs) is reproduced with the web tool in the repository root (see the root `README.md`). Everything here runs from Windows with Docker Desktop; the scripts are plain Python plus `.bat` launchers, so the commands can be copied to Linux or Mac with the paths changed.

**Easiest way:** double-click `CHAY-CONG-CU-V2.bat` (in this folder). It opens a page at <http://localhost:8091> that lists every section below with its estimated duration, starts and stops a section, shows the live log, and renders the result tables from the CSV files it produced. It runs exactly the commands in the table below.

## What you need

| Item | Value used in the paper |
|---|---|
| Docker Desktop with Compose | Engine 28.5.1; Docker saw 12 CPUs |
| Python 3.10 or later on the host | for the drivers (`python v2\...`) |
| The containers of the root `docker-compose.yml` already created once | run `docker compose --profile streaming --profile app --profile bench up -d --build` in the repository root, then stop them; the V2 drivers start and stop them themselves |
| A machine with at least 12 CPU threads and 16 GB of free RAM (our recommendation: the limits of all containers add up to about 6.5 CPU and 6.4 GB for B, plus 3 CPU for the load generator) | AMD Ryzen 5 7535HS, 31 GB RAM, Windows 11 |
| Free disk | about 15 GB for images and the 5-million-row tables (estimate) |

Pinned software (the Connect image is built with Elasticsearch sink 16.0.1 and Connect Transforms 1.6.4, as recorded in `v2/ket-qua/muc4/build-connect.txt`): PostgreSQL 16 (alpine), Kafka 3.8.0 (KRaft, topic `logs` with 2 partitions), Elasticsearch 8.13.4, Spark 3.5.1, Confluent Platform 7.6.1 (Kafka Connect, `la-connect-img`, built from `v2/b2/Dockerfile`) with the Elasticsearch sink connector 16.0.1, Spring Boot receiver (`app/`). The resource limits per container are in Table 2 of the paper and in `docker-compose.yml`; the drivers re-apply them before every run.

Do not use the laptop for anything else while a section runs: the load generator shares the machine with the systems under test, and the results depend on the machine being idle.

## Section, table, command

Run every command from the repository root. Each launcher writes to `v2\ket-qua\<name>\`; if the folder already holds the paper's results, copy it away first (the drivers resume or append).

| Paper section | Paper table | Command (launcher) | Duration we saw | Output |
|---|---|---|---|---|
| 5.1 to 5.3 Write capacity, CPU and memory of A1, A2 and B (135 runs: 3 systems x 9 rates x 5 runs) | Tables 3, 4, 5 | **first-round tool, not V2:** `CHAY-CONG-CU.bat` in the repository root (page at <http://localhost:8090>, full mode) | about 5 h 45 min (18 November 2026, 13:00 to 18:45) | `ket-qua-cong-cu` |
| 5.4 Queries on 5 million documents (PostgreSQL with trigram, B-tree and tsvector indexes; Elasticsearch) | Table 6 | `v2\CHAY-MUC1.bat` (and `CHAY-MUC1-HOANTAT.bat` for the final Q3 check and the 100-run Elasticsearch measurement) | not timed as a whole; the PostgreSQL and Elasticsearch measurements take a few minutes each, the 5-million-row load is the longest step | `ket-qua\muc1` |
| 5.4 Queries on 5 million non-repeating HDFS lines | Table 7 | `v2\CHAY-MUC2.bat` (needs `v2\data\hdfs_5m.log.gz`, the first 5 million lines of Loghub HDFS_v1) | not timed as a whole (the PostgreSQL part alone took 16 min on the rerun) | `ket-qua\muc2` |
| 5.7 Latency by stage and trigger interval (B1) | Table 8 | `v2\CHAY-MUC3.bat` | about 1 h 10 min | `ket-qua\muc3` |
| 5.8 Spark (B1) against Kafka Connect (B2), 9 loads x 5 runs | Table 9 | first `v2\CHAY-MUC4-DUNG.bat` (builds `la-connect-img`), then `v2\CHAY-MUC4.bat` (B2) and `v2\CHAY-MUC4-B1.bat` (B1) | about 3 h 10 min (B2) and 2 h 20 min (B1) | `ket-qua\muc4`, `ket-qua\muc4-b1` |
| 5.9 A2 with the same resource budget as B | Table 10 | `v2\CHAY-MUC5.bat` | about 1 h 40 min | `ket-qua\muc5` |
| 5.10 Ten interleaved runs per cell, with statistics | Table 11 | `v2\CHAY-MUC6.bat`, then, inside `v2\ket-qua\muc6`, `python tonghop.py` and `python stats6.py` | about 5 h | `ket-qua\muc6`, `tong-hop.csv` |
| 5.11 Fault injection (7 blocks) | Table 12 | `v2\CHAY-MUC7.bat` (blocks `loi-*`), then `v2\CHAY-MUC7-PHUC-HOI.bat` (the two recovery blocks), then `python tonghop7.py` inside `v2\ket-qua\muc7` | about 2 h 20 min + 50 min | `ket-qua\muc7\loi-*`, `tong-hop-loi.csv` |
| 5.12 Ceiling with a 3-CPU receiver (3 blocks) | Table 13 | the last three blocks of `v2\CHAY-MUC7.bat` (`tran-a2`, `tran-b1`, `tran-b2`) | about 2 h 30 min | `ket-qua\muc7\tran-*`, `tong-hop-tran.csv` |

`CHAY-MUC7.bat` runs all ten blocks in one go (about 4 h 30 min). It can be interrupted and started again: a block with a `.done` file is skipped. `CHAY-MUC6-DUNG.bat` stops a running section 6 and its containers.

The HDFS sample `v2\data\hdfs_5m.log.gz` is not stored in the repository (69 MB). To rebuild it, download `HDFS_v1.zip` from Loghub (<https://github.com/logpai/loghub>, dataset HDFS_v1), unzip `HDFS.log`, and from the repository root run:

```
python -c "import gzip,itertools; o=gzip.open('v2/data/hdfs_5m.log.gz','wb'); [o.write(l) for l in itertools.islice(open('HDFS.log','rb'),5000000)]; o.close()"
```

This keeps the first 5,000,000 lines unchanged, as in the paper (Section 4.1).

Quick checks (a few minutes each, not in the paper): `CHAY-MUC3-THU.bat`, `CHAY-MUC4-THU.bat`, `CHAY-MUC5-THU.bat` run one rate once and are useful to see that the setup works before starting a long section.

## How the numbers are produced

* **Load:** an open-loop generator (`loadgen\LoadGen.java`) offers a fixed rate for 90 s; the window is the logs with `log_id` in (30 x rate, 90 x rate]. Shortfall = 1 - n / (60 x rate), counted in Elasticsearch (B) or PostgreSQL (A2). The paper calls this the shortfall, not loss: by log identifier, every log the receiver accepted was stored in all 351 write runs, and the whole shortfall is logs the generator could not send (see below).
* **Latency:** a timestamp is added to each document at storage time by an ingest pipeline (`stored_ts`); latency up to storage = `stored_ts` minus the time the log was created. Details of each stage are in `v2\muc3\analyze.py`.
* **Skipped logs:** `LoadGen` puts each scheduled log in a queue of 400 that 400 worker threads drain, and skips a log when that queue is full; and writes the ids it accepted, failed and skipped to `accepted-`, `failed-` and `skipped-<run_id>.txt`. `python v2\ket-qua\tach_loss_all.py` reconciles every run of Tables 3, 9, 11 and 13 by these ids (all 351 runs: no failed request, and the stored ids equal the accepted ids in the window) (output `v2\ket-qua\tach-loss-all.csv`). These per-run files (about 1.1 GB, plus about 0.4 GB in `ket-qua-cong-cu/*/runs/` for Table 3) are not in the repository; on our machine they are kept once each in `v2\ket-qua\_runs\` with a `_manifest.csv`.
* **Statistics:** `ket-qua\muc6\tonghop.py` builds the table of 90 runs; the Mann-Whitney, Holm, Cliff's delta and bootstrap computations of Table 11 are in `stats6.py` (`v2\ket-qua\muc6\stats6.py` reads `tong-hop.csv` and writes `stats6.csv`; it needs `pandas`, `numpy` and `scipy`).
* **Same records in both stores:** `v2\KIEM-TAP-ID.bat` runs `v2\kiem_tap_id.py`, which compares the log ids returned by PostgreSQL (ILIKE and tsvector) and Elasticsearch for Q1 to Q5 of Tables 6 and 7; the result is in `v2\ket-qua\kiem-tap-id.txt` (all identical).
* **Fault injection:** `v2\muc7\run_stages7.py` kills a container with `docker kill` at second 45, starts it 15 s later and waits 120 s (240 s in recovery blocks) before `v2\muc7\analyze7.py` reads Elasticsearch. The `--recover` option re-submits the Spark job with its old checkpoint, or restarts the failed Connect tasks through the REST API.

## What will differ on your machine

Absolute numbers depend on the CPU, on Docker Desktop and on what else runs. The shape of the results is what should repeat: A2 and B limited by the same receiver, B1 latency near 1 s and B2 near 70 ms, no loss of acknowledged logs when the processing layer fails, and Elasticsearch downtime stopping both Spark and Connect until they are restarted. Differences between systems smaller than a few percentage points of loss are inside the run-to-run spread (Section 5.10).

Known limits: one machine, the load generator on the same machine, one broker, no replica, A2 not tested under faults (Section 7 of the paper).

---

# Tiếng Việt

Thư mục này chứa vòng đo thứ hai (Mục 5.4 tới 5.12 của `Bai-bao-VI-v2`). Vòng đo đầu (Bảng 3 tới 5, 135 lần chạy) tái lập bằng công cụ web ở thư mục gốc (xem `README.md` ở gốc).

**Cách dễ nhất:** bấm đúp `CHAY-CONG-CU-V2.bat` trong thư mục này. Nó mở trang <http://localhost:8091>, liệt kê các mục bên dưới kèm thời gian ước tính, bật và tắt từng mục, hiện nhật ký đang chạy và dựng các bảng kết quả từ file CSV do nó tạo ra. Nó chạy đúng các lệnh trong bảng dưới đây.

Điều kiện: Docker Desktop, Python 3.10 trở lên trên máy, các container của `docker-compose.yml` ở gốc đã được tạo một lần, máy có ít nhất 12 luồng CPU và 16 GB RAM trống, khoảng 15 GB ổ đĩa. Trong lúc chạy không dùng máy cho việc khác vì bộ bắn tải dùng chung máy.

| Mục trong bài | Bảng | Lệnh | Thời gian đã thấy |
|---|---|---|---|
| 5.1 tới 5.3 Khả năng ghi, CPU và RAM của A1, A2, B (135 lần chạy) | Bảng 3, 4, 5 | **công cụ vòng đầu, không phải V2:** `CHAY-CONG-CU.bat` ở thư mục gốc (trang <http://localhost:8090>, chế độ đầy đủ) | khoảng 5 giờ 45 phút |
| 5.4 Truy vấn trên 5 triệu document | Bảng 6 | `v2\CHAY-MUC1.bat` (và `CHAY-MUC1-HOANTAT.bat`) | khoảng 1 giờ |
| 5.4 Truy vấn trên 5 triệu dòng HDFS | Bảng 7 | `v2\CHAY-MUC2.bat` | khoảng 1,5 giờ |
| 5.7 Độ trễ theo giai đoạn | Bảng 8 | `v2\CHAY-MUC3.bat` | khoảng 1 giờ 10 phút |
| 5.8 Spark (B1) so với Kafka Connect (B2) | Bảng 9 | `v2\CHAY-MUC4-DUNG.bat` (build image), rồi `CHAY-MUC4.bat` và `CHAY-MUC4-B1.bat` | khoảng 3 giờ 10 phút và 2 giờ 20 phút |
| 5.9 A2 cùng ngân sách tài nguyên với B | Bảng 10 | `v2\CHAY-MUC5.bat` | khoảng 1 giờ 40 phút |
| 5.10 Mười lần chạy xen kẽ mỗi ô | Bảng 11 | `v2\CHAY-MUC6.bat`, rồi `tonghop.py` | khoảng 5 giờ |
| 5.11 Gây lỗi | Bảng 12 | `v2\CHAY-MUC7.bat`, rồi `CHAY-MUC7-PHUC-HOI.bat`, rồi `tonghop7.py` | khoảng 2 giờ 20 phút và 50 phút |
| 5.12 Trần với bộ nhận 3 CPU | Bảng 13 | ba khối cuối của `v2\CHAY-MUC7.bat` | khoảng 2 giờ 30 phút |

File mẫu HDFS `v2\data\hdfs_5m.log.gz` không nằm trong kho (69 MB). Để tạo lại: tải `HDFS_v1.zip` từ Loghub (<https://github.com/logpai/loghub>, bộ HDFS_v1), giải nén lấy `HDFS.log`, rồi chạy từ thư mục gốc của kho lệnh `python` ở trên. Lệnh này giữ nguyên 5.000.000 dòng đầu, đúng như trong bài (Mục 4.1).

Về "mất log": bài gọi đại lượng này là tỉ lệ hụt. Đối chiếu theo mã log cho thấy ở cả 351 lần chạy ghi, mọi log bộ nhận đã nhận đều được lưu; phần hụt là log bộ bắn tải không gửi được vì 400 luồng gửi đều đang chờ. Lệnh `python v2\ket-qua\tach_loss_all.py` tách phần hụt của Bảng 3, 9, 11 và 13 (kết quả `v2\ket-qua\tach-loss-all.csv`). Các file theo lần chạy (khoảng 1,1 GB, cộng khoảng 0,4 GB trong `ket-qua-cong-cu/*/runs/` cho Bảng 3) không nằm trong kho; trên máy của nhóm chúng được giữ mỗi bản một lần trong `v2\ket-qua\_runs\` kèm `_manifest.csv`.

Số tuyệt đối sẽ khác trên máy khác; những gì nên lặp lại là hình dạng kết quả (xem phần tiếng Anh ở trên). Giới hạn đã biết: một máy, bộ bắn tải cùng máy, một broker, không replica, A2 chưa thử dưới lỗi.
