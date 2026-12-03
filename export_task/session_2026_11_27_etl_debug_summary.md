# Tóm tắt session — Docker CLI, ETL log và các bảng tài chính trống

**Thời gian:** 2026-11-27 đến 2026-11-28  
**Repository:** `DataOps_pipeline_WebCraw`  
**Trạng thái:** Đã điều tra; các sửa đổi pipeline còn tồn đọng.

## Tóm tắt

Session tập trung xử lý lỗi không import được CLI trong container `pipeline-runner`, lỗi quyền khi lưu `logs/etl/etl.log`, và điều tra vì sao một số bảng tài chính không có dữ liệu. Trong quá trình điều tra này, không sửa source code. Repository đã có các thay đổi chưa commit từ trước; cần giữ nguyên, không ghi nhận chúng là thay đổi của session này.

## Phát hiện và bằng chứng

### 1. Import CLI trong Docker

- Python trên host, trong `dataops_webcraw_env`, import được `cli.main`.
- Tại thời điểm kiểm tra, container có `PYTHONPATH=/app` nhưng thiếu `/app/cli/main.py`, nên `python -m cli.main` thất bại.
- Compose khai báo mount `../cli:/app/cli`.
- Recreate runner mà không truyền `--env-file ../.env` thất bại vì Compose không nhận được biến bắt buộc `AWS_ACCESS_KEY_ID`.
- Log hiện tại ghi nhận một lần chạy full pipeline sau đó, nhưng chưa xác nhận thao tác cụ thể nào đã khắc phục/recreate container.

### 2. Quyền ghi ETL log

- VS Code báo `EACCES` khi lưu file host `logs/etl/etl.log`.
- Runner chạy bằng UID `100` (`appuser`). File log host khi kiểm tra thuộc UID `1000`, quyền `0644`; kiểm tra từ trong container xác nhận runner không có quyền ghi file này.
- Đổi owner/mode cho user host không cấp quyền ghi cho UID của container. Khi thử dùng `setfacl`, lệnh chưa được cài.
- Hiện tại `logs/etl/etl.log` có 70 dòng JSON; log của lần chạy mới nhất đã được ghi. Chưa xác nhận chính xác thay đổi quyền nào giúp việc ghi log hoạt động trở lại.

### 3. Lần chạy full pipeline mới nhất

Bằng chứng từ `logs/etl/etl.log`, run ID `run_20261128_053044_9a8a7a`, chạy với các mã `FPT`, `VNM`, `HPG`.

- Bronze hoàn tất với 3 mã, 3.705 dòng, 0 lỗi.
- Silver hoàn tất với 453 dòng đầu ra, 0 lỗi.
- Serving báo tổng cộng 344 dòng, 0 lỗi.
- Trạng thái run là `SUCCESS`.

Bằng chứng theo từng nhóm dữ liệu được báo trống:

| Dữ liệu | Bằng chứng Bronze / Silver | Bằng chứng Serving | Kết luận |
|---|---|---|---|
| Financial metrics | Silver ghi 3 dòng vào `fact_financial_metrics`. | `fact_financial_metrics: in=3 out=3`. | Theo số liệu Serving, bảng không trống trong lần chạy này. Nếu truy vấn vẫn trả 0, cần xác minh đúng database/schema và câu truy vấn. |
| Business plan | Silver không đọc được partition ngày hoặc fallback; log ghi `bronze/business_plan is empty`. | `fact_business_plan: in=0 out=0`. | Không có dữ liệu đầu vào tới Silver/Serving. Log chưa phân biệt được crawler không tìm thấy dòng nào hay Bronze không ghi dữ liệu. |
| Income statement | Silver đọc được Bronze; dedup giảm 132 dòng đầu vào còn 6 dòng. | Không có dòng sync income statement trong Serving. | Silver có dữ liệu nhưng danh sách sync hiện tại không có `fact_income_statement`, nên pipeline không nạp bảng này vào PostgreSQL. |
| Balance sheet | Silver đọc được Bronze; dedup giảm 648 dòng đầu vào còn 6 dòng. | Không có dòng sync balance sheet trong Serving. | Silver có dữ liệu nhưng danh sách sync hiện tại không có `fact_balance_sheet`, nên pipeline không nạp bảng này vào PostgreSQL. |

### 4. Nguy cơ mất dữ liệu khi dedup ở Silver

`transform_income_statement()` và `transform_balance_sheet()` dedup theo `["symbol", "report_type"]`. Dữ liệu báo cáo có nhiều kỳ nhưng `period` không nằm trong khóa dedup. Với lần chạy 3 mã, mỗi bảng giảm còn 6 dòng (3 mã × 2 loại báo cáo). Điều này có khả năng chỉ giữ lại một kỳ cho mỗi mã/loại báo cáo, làm mất các kỳ còn lại. Cần sửa trước khi xem Silver là đầy đủ.

### 5. Serving và schema PostgreSQL

- `ServingProcessor.run_all()` hiện sync financial metrics và business plan, nhưng không sync income statement hoặc balance sheet.
- Migration đã tạo bảng normalized income statement và balance sheet, nhưng việc tạo bảng không tự nạp dữ liệu.
- Lần chạy áp dụng thành công migration `V1` đến `V6`; Serving không báo lỗi.

## Công việc đã làm

- Đối chiếu CLI entrypoint, Dockerfile, Compose mount/environment, cấu hình logger, luồng Bronze extraction, Silver transforms, Serving sync, migrations và ETL log mới nhất.
- Xác định lỗi ghi log là không khớp UID/quyền giữa host và container, không phải thiếu file handler.
- Xác nhận ETL log hiện có nội dung và lần full pipeline mới nhất báo `SUCCESS`.
- Phân biệt nguyên nhân theo từng tầng; bốn bảng không cùng gặp một lỗi.

## Công việc còn tồn đọng

1. **Bổ sung Serving sync** cho `fact_income_statement` và `fact_balance_sheet`: ánh xạ staging/normalized, chuẩn hóa kiểu dữ liệu, khóa upsert, đếm dòng và tests.
2. **Sửa khóa dedup Silver** cho income statement và balance sheet để giữ các kỳ báo cáo. Trước khi chốt khóa, xác minh tên cột kỳ thực tế trong DataFrame nguồn và ý nghĩa period.
3. **Truy vết business plan không có dữ liệu** bằng log theo từng mã và kiểm tra extractor:
   - cophieu68 có trả về heading/bảng dự kiến cho các mã và ngày chạy không?
   - Các dòng có khớp `tr.border_bottom` và có ít nhất 5 ô `td` không?
   - Bronze có ghi nhận số dòng được ghi vào `business_plan` không?
   - Đường dẫn partition Bronze có khớp layout mà Silver reader tìm kiếm không?
4. **Xác minh financial metrics trong PostgreSQL** bằng đúng database/schema của ứng dụng. Lần chạy này ghi `in=3 out=3`; nếu truy vấn thủ công trả 0, cần kiểm tra khả năng đang truy vấn nhầm database/schema.
5. Thêm tests tập trung cho dedup giữ period, Serving sync income/balance và trường hợp business plan rỗng.
6. Xác nhận cấu hình quyền log host/container lâu dài. `setfacl` chưa có khi thử; log mới hiện ghi được nhưng cách cấu hình quyền bền vững chưa được xác nhận.
7. Xác nhận `pipeline-runner` hiện có `/app/cli/main.py` và Compose được chạy với `--env-file ../.env` khi cần.

## Lệnh kiểm tra cho bước tiếp theo

Chạy từ `infra_webcraw/`:

```bash
docker exec pipeline-runner python -c "import cli.main; print(cli.main.__file__)"
docker exec pipeline-runner id
```

Đối chiếu số dòng các bảng normalized trong đúng database:

```sql
SELECT 'fact_financial_metrics' AS table_name, COUNT(*) FROM normalized.fact_financial_metrics
UNION ALL
SELECT 'fact_business_plan', COUNT(*) FROM normalized.fact_business_plan
UNION ALL
SELECT 'fact_income_statement', COUNT(*) FROM normalized.fact_income_statement
UNION ALL
SELECT 'fact_balance_sheet', COUNT(*) FROM normalized.fact_balance_sheet;
```

Sau khi sửa Silver/Serving, chạy tests liên quan rồi chạy lại pipeline với ít mã cổ phiếu; đối chiếu số dòng lần lượt ở Bronze, Silver, staging và normalized.
