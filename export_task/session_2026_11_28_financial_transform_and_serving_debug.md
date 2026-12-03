# Tóm tắt session — Financial statement mapping và Serving debug

**Ngày:** 2026-11-28  
**Repository:** `DataOps_pipeline_WebCraw`  
**Trạng thái:** Đã triển khai transformer/schema Serving và xử lý lỗi đọc Silver rỗng; chưa xác minh với PostgreSQL thật hoặc nguồn cophieu68 đang hoạt động.

## Mục tiêu

Nối các dòng extract `indicator/period/value` tới mô hình tài chính chuẩn, bảo toàn dữ liệu chưa map, ngăn dedup gộp mất chỉ tiêu, đồng bộ contract/schema/Serving và phân tích log pipeline mới nhất.

## Công việc đã thực hiện

### Mapping và giữ lineage

- Thêm `financial_statement_models()` trong `flows/cophieu68_deploy_full_pipeline/ingestion/dto/extract_models.py` để tạo `Pattern_BalanceSheetStandardLoadToDW` hoặc `Pattern_IncomeStatementStandardLoadToDW`.
- Chuẩn hóa nhãn bằng cách bỏ khác biệt dấu tiếng Việt, chữ hoa/thường và dấu câu. Giữ tiền tố La Mã/số thứ tự vì chúng phân biệt chỉ tiêu tổng hợp với chi tiết.
- Phân tích kỳ thành `year`, `period`, `time_report_type`; chuẩn hóa số qua `norm_numeric`; tạo `metric_key` ổn định từ mã chỉ tiêu hoặc nhãn nguồn.
- Giữ `source_indicator`, `source_value` và `source_period` khi mapping không khớp hoặc giá trị không parse được.
- Đặt default `None` cho `PARENT_OF_BORROWINGS_FROM_CREDIT_INSTITUTIONS` và `NET_PROFIT_ATTRIBUTABLE_TO_PARENT`.
- Kiểm tra 92 nhãn mapping sau chuẩn hóa; không còn nhãn trùng mã.

### Bronze → Silver → Serving

- Contract Bronze cho income statement giữ `value` dạng chuỗi nguồn thay vì từ chối giá trị không parse được.
- Silver map dữ liệu thành một dòng cho mỗi metric, kiểm tra qua `FinancialStatementMetricContract` và dedup theo `metric_key`, không còn khóa chỉ theo mã cổ phiếu/kỳ báo cáo.
- Schema registry, staging và normalized migrations chuyển income statement/balance sheet sang mô hình metric dài với metadata, giá trị chuẩn và trường nguồn.
- Serving upsert theo `metric_key`.
- Migration V7 giữ bảng fixed-column cũ dưới tên `*_legacy` trước khi tạo bảng canonical mới. Không tự chuyển đổi dữ liệu cũ sang mô hình mới.

### Điều tra log và xử lý file Silver rỗng

Log crawl cho thấy `m.cophieu68.vn` không phân giải DNS; retry không thể sửa lỗi DNS của runtime.

Serving báo `expected at least 1 source` khi glob Silver không có file Parquet. `_read_silver()` hiện coi trường hợp không có nguồn là không có dữ liệu ở mức info; các lỗi đọc Parquet khác được ném rõ ràng thay vì trả kết quả rỗng.

Diễn giải các log:

- `fact_business_plan`: không có file Parquet Silver để đọc; staging V2 không phải nguyên nhân vì Serving chưa tới bước load staging.
- `fact_income_statement` và `fact_balance_sheet`: không có row Silver khớp `run_id` hiện tại.
- `dim_industry`: các trường bị bỏ là projection theo contract staging hiện tại. Nếu cần lưu quan hệ công ty–ngành, cần thiết kế bảng liên kết riêng.

## File/module liên quan

- `flows/cophieu68_deploy_full_pipeline/ingestion/dto/extract_models.py` — transformer, chuẩn hóa nhãn/kỳ/số và model đích.
- `flows/cophieu68_deploy_full_pipeline/data_contract/contracts.py` — contract raw và standardized metric.
- `flows/cophieu68_deploy_full_pipeline/silver.py` — chuyển đổi, validation và dedup.
- `flows/cophieu68_deploy_full_pipeline/schema/schema_registry.py` — schema Silver/Serving.
- `flows/cophieu68_deploy_full_pipeline/serving.py` — đọc Silver, staging và upsert theo metric key.
- `flows/sql/migrations/V2__create_staging_tables.sql` — staging columns.
- `flows/sql/migrations/V7__standard_financial_statement_metrics.sql` — schema canonical và lưu bảng cũ.
- `tests/unit/test_extract_models.py`, `tests/unit/test_silver_processor.py`, `tests/unit/test_serving_processor.py`, `tests/unit/test_financial_report_pipeline.py` — test mapping, lineage, dedup, SQL contract và đọc Silver rỗng.

## Kiểm chứng

Lệnh chạy:

```bash
dataops_webcraw_env/bin/python -m pytest -q \
  tests/unit/test_extract_models.py \
  tests/unit/test_silver_processor.py \
  tests/unit/test_serving_processor.py \
  tests/unit/test_financial_report_pipeline.py
```

Kết quả: **45 passed**.

Ruff trên các module/test liên quan, `py_compile` và `git diff --check` cho thay đổi Serving: **passed**. Test migration/schema là kiểm tra tĩnh; chưa chạy migration trên PostgreSQL thật.

## Việc còn lại / rủi ro triển khai

1. Khắc phục hoặc xác minh DNS/network cho `m.cophieu68.vn` từ container/runtime; xác nhận host mobile còn hoạt động và so sánh với host desktop.
2. Sau khi crawl hoạt động, chạy lại Bronze/Silver và kiểm tra có file `silver/fact_business_plan` cùng row `_pipeline_run_id` khớp run hiện tại.
3. Kiểm tra dữ liệu/report labels thực tế ngoài nhóm ngân hàng. Hiện nhãn chưa map được vẫn được lưu, nhưng `metric_code` sẽ rỗng.
4. Trước deploy, áp dụng và xác minh migration V7 trên PostgreSQL. Bảng legacy được lưu nguyên trạng; dữ liệu cũ chưa được backfill sang cấu trúc metric.
5. Nếu báo cáo cần phân tích thành viên từng ngành, tạo relation/fact công ty–ngành thay vì dùng riêng `dim_industry`.

Các thay đổi chưa commit khác đã có trong worktree trước khi thực hiện các phần việc của session; session này không revert hoặc ghi nhận chúng là phần việc mới.
