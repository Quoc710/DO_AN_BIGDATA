# Script của đợt đo đầu (tháng 10 và 11/2026)

Các số chính trong báo cáo giờ đo bằng công cụ một click: bấm đúp `CHAY-CONG-CU.bat` ở thư mục gốc (mục 21 của báo cáo).
Thư mục này giữ các script PowerShell của đợt đo đầu (mục 3 tới 20 của báo cáo) để ai cần kiểm chứng thì chạy lại đúng như cũ.
Cần Docker Desktop, Java 17 và Python 3 trên Windows. Mở PowerShell ở **thư mục gốc repo** rồi gọi, ví dụ:

    powershell -ExecutionPolicy Bypass -File .\dot-do-dau\chay-baseline.ps1

Script tự chuyển về thư mục gốc và ghi kết quả vào `ket-qua\` như trước.

| Script | Việc |
|---|---|
| chay-baseline.ps1 | Dựng PostgreSQL và app, chạy thử |
| chay-tat-ca.ps1 | Đo A ghi từng dòng hoặc theo lô ở nhiều mức tải |
| chay-ghi-theo-lo.ps1 | Build lại app và đo A ghi theo lô |
| chay-docker-stats.ps1 | Theo dõi CPU từng container để tìm chỗ nghẽn |
| chay-bang-lon.ps1 | Chạy dài 30 phút trên bảng lớn (công cụ cũng làm được, ô "Chạy dài") |
| chay-truy-van.ps1 | Đo 5 câu truy vấn PostgreSQL |
| chay-pipeline.ps1, chay-truy-van-es.ps1 | Đo hệ thống B và truy vấn Elasticsearch |
| tu-dong-B.ps1, CHAY-B-THU.bat, CHAY-B-CHINH-THUC.bat | Chạy tự động toàn bộ phần B |
| chan-doan.ps1, CHAN-DOAN.bat | Gom thông tin chẩn đoán khi B lỗi |

Phép thử 10.000 log/s với 1.000 luồng để xác nhận chỗ nghẽn (mục 7) chỉ có ở đây: `chay-tat-ca.ps1 -Rates "10000" -Repeats 1 -Workers 1000 -SkipNoop`.
