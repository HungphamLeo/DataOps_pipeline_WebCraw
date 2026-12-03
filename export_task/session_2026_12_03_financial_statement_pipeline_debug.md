# Tóm tắt session — Financial Statement Bronze → Silver → Serving

**Ngày:** 2026-12-03  
**Repository:** `DataOps_pipeline_WebCraw`  
**Trạng thái:** Đã xác định nguyên nhân gây rỗng staging/normalized, sửa lỗi Silver và chạy unit tests; chưa chạy lại pipeline trên PostgreSQL thật.

## Mục tiêu

Điều tra vì sao các bảng income statement và balance sheet vẫn trống trong PostgreSQL staging/normalized dù extract đã trả về nhiều dòng; đồng thời xác định các dataclass wide trong `extract_models.py` có cần tạo bảng PostgreSQL riêng hay không.

## Phát hiện từ `logs/etl/etl.log`

Run `run_20261203_040926_487689` chạy ngày `2026-12-03` với `FPT`, `VNM`, `HPG`.

- Bronze hoàn tất, tổng cộng 18.528 dòng, không lỗi.
- Silver Income Statement qua contract, ghi 2.640 dòng vào `silver/fact_income_statement`.
- Silver Balance Sheet qua contract với 12.960 dòng đầu vào, nhưng lỗi khi dựng Polars DataFrame:
  `could not append value: "TRADING_SECURITIES_GROSS" ...`
- Silver phase kết thúc `FAILED`. Orchestrator chủ động không chạy Serving khi Silver lỗi để tránh sync Silver stale.
- Vì vậy Serving chưa nạp Income Statement hoặc Balance Sheet vào staging/normalized; đây là lý do hai lớp PostgreSQL vẫn trống trong run này, không phải do thiếu định nghĩa bảng PostgreSQL.
- Financial metrics cũng có 3 dòng ở Silver, nhưng Serving không chạy trong run này.

## Nguyên nhân gốc

`pl.DataFrame(mapped_rows)` tự suy luận schema dựa trên số dòng đầu. Với Balance Sheet, những dòng đầu có thể chưa có `metric_code`; khi một metric được map xuất hiện muộn hơn (ví dụ `TRADING_SECURITIES_GROSS`), giá trị chuỗi không tương thích với kiểu đã suy luận và transform thất bại.

Lỗi được tái hiện bằng 110 dòng không map theo sau bởi một metric map thành công. Tạo frame với schema tường minh xử lý được trường hợp này.

## Thay đổi đã thực hiện trong session

- `flows/cophieu68_deploy_full_pipeline/silver.py`
  - Thêm helper dựng financial statement DataFrame với schema tường minh cho `metric_code`, các trường văn bản, `year` (`Int32`) và `metric_value` (`Float64`).
  - Dùng helper cho cả transform Income Statement và Balance Sheet.
  - Bỏ `update_time` khỏi bản ghi Silver vì cột này không thuộc contract/schema canonical của hai fact.
- `tests/unit/test_silver_processor.py`
  - Thêm regression test cho Balance Sheet có 110 dòng không map trước một metric được map; xác nhận transform ghi đủ dòng, `metric_code` là String và `year` là Int32.
- Trong các bước trước của cùng session, luồng extract cũng được điều chỉnh để:
  - Chọn bảng Income Statement/Balance Sheet theo indicator thay vì giả định cố định `table_0`/`table_1`.
  - Bảo toàn dòng indicator có giá trị rỗng/null.
  - Khai báo `year` của Silver income/balance là Int32 trong schema registry.

Các dataclass wide như `BalanceSheetAsset` và `InterbankPlacementsAndLoansDetails` hiện chỉ được định nghĩa, không được pipeline sử dụng trực tiếp. Mô hình đang triển khai là long-form `fact_balance_sheet`/`fact_income_statement`, giữ cả metric đã map lẫn source indicator/value chưa map. Chưa tạo bảng vật lý riêng cho từng dataclass wide.

## Kiểm chứng

Đã chạy:

```bash
dataops_webcraw_env/bin/python -m pytest -q \
  tests/unit/test_silver_processor.py \
  tests/unit/test_extract_models.py \
  tests/unit/test_serving_processor.py \
  tests/unit/test_financial_report_pipeline.py
```

Kết quả: **47 passed**. `py_compile` cho `silver.py` và `git diff --check` trên phần sửa Silver/test cũng thành công.

## Việc còn lại / triển khai

1. Đảm bảo container `pipeline-runner` nhận phiên bản code Silver mới.
2. Chạy lại full pipeline với các mã phù hợp. Run cũ đã dừng trước Serving, nên không thể làm các bảng PostgreSQL tự có dữ liệu chỉ bằng việc kiểm tra lại run đó.
3. Xác nhận log có `income_statement → fact_income_statement` và `balance_sheet → fact_balance_sheet` thành công, sau đó có log Serving với `rows_in > 0`, `rows_out > 0` cho cả hai bảng.
4. Truy vấn đúng database/schema và xác nhận số dòng trong `staging.fact_income_statement`, `staging.fact_balance_sheet`, `normalized.fact_income_statement`, `normalized.fact_balance_sheet`.
5. Chưa xác minh bằng PostgreSQL thật hoặc chạy lại pipeline sau patch; kết quả database sau triển khai còn cần xác nhận.
