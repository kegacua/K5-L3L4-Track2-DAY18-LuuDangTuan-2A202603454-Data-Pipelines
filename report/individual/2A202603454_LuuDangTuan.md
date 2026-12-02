# Báo cáo cá nhân — Lab 18 Data Pipelines

## 1. Thông tin

- Họ và tên — Lưu Đăng Tuấn
- MSSV — `2A202603454`
- Lớp — K5 · L3/L4 · Track2
- Repo bài nộp — [kegacua/K5-L3L4-Track2-DAY18-LuuDangTuan-2A202603454-Data-Pipelines](https://github.com/kegacua/K5-L3L4-Track2-DAY18-LuuDangTuan-2A202603454-Data-Pipelines)
- Commit code dùng để chạy kiểm thử — `711a3e5e2868bf9c0cdcc86e4943455a1262f9c1`
- Môi trường chạy — Windows build 10.0.26300, Python 3.11.0, pytest 8.4.2 trong `.venv`

## 2. Tóm tắt cách làm

CDC đọc lịch sử WAL để quan sát cập nhật, delete và tombstone. Transactional outbox ghi vận đơn và sự kiện trong cùng một transaction. Router lấy mã vận đơn làm Kafka key để các sự kiện của cùng một vận đơn vào cùng partition. Consumer đọc theo LSN, ghi sink rồi commit offset cho từng partition. Khi crash trước commit offset, consumer đọc lại batch và giữ các lần ghi sink đã hoàn tất. Thí nghiệm dùng SQLite trong RAM, broker và registry mô phỏng trên dữ liệu LogiX-VN.

## 3. Kết quả và bằng chứng

Các lệnh dưới đây chạy từ thư mục gốc với môi trường Python của bài. Hai log được tạo trực tiếp từ pytest. Core đạt 10/10, bộ edge/FROZEN đạt 18/18 và khi chạy toàn bộ `lab/tests` đạt 33/33. Checker báo 17/17 tệp khóa khớp. [Log core](../../lab/results/pytest-core.txt) · [Log edge/FROZEN](../../lab/results/pytest-edge.txt)

### M1 — Delete Visibility

Batch đọc được 9 vận đơn, thiếu `LX-DEL-001` đã bị xóa và chỉ thấy trạng thái cuối `COD_COLLECTED` của `LX-HOP-001`. CDC giữ chuỗi `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`. Với `LX-DEL-001`, CDC phát một sự kiện `op=d` ở LSN 14 với `before` chứa vận đơn và `after=null`, rồi một tombstone cùng key có `value=null`. [Code M1](../../lab/src/template.py#L36) · [Log core](../../lab/results/pytest-core.txt)

### M2 — Transactional Outbox

Lượt commit trên DB mới thu được 1 vận đơn và 1 sự kiện outbox. Tiêm lỗi giữa hai lần ghi làm cả hai bảng còn 0 dòng. Thử trùng ID sự kiện outbox sau khi ghi một vận đơn mới cũng rollback và giữ nguyên dữ liệu đã commit trước đó. Router gửi `LX-EVIDENCE-1` đến `logix.outbox.event.Shipment`, key `LX-EVIDENCE-1`, partition 3. Hai sự kiện có cùng key vào cùng partition, giữ header `event_id` và `event_type` tương ứng. [Code M2](../../lab/src/template.py#L100) · [Log core](../../lab/results/pytest-core.txt)

### M3 — Crash-and-Replay Proof

Mỗi lượt bắt đầu với broker và sink mới. Hai lượt có crash dừng ngay sau khi xử lý thông điệp thứ 4, trước khi commit offset. Replay dùng lại broker, consumer group và sink của lượt đó.

| Lượt đối chứng | Số dòng | Tổng COD (đồng) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge sau crash và replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append sau crash và replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Merge sau replay khớp cả ba chỉ số của golden. Append đã chênh **7 dòng và 5.200.000 đồng** so với merge khi chưa có crash vì append giữ các lần cập nhật và bỏ qua delete. Replay làm append tăng thêm **4 dòng và 3.050.000 đồng** so với lượt append không crash. Hai khoản chênh cộng lại thành 11 dòng và 8.250.000 đồng so với golden. [Code consumer](../../lab/src/template.py#L157) · [Code bốn lượt đối chứng](../../lab/src/template.py#L214) · [Log core](../../lab/results/pytest-core.txt) · [Log edge](../../lab/results/pytest-edge.txt)

### M4 — Replication Slot Hygiene

Khi connector tạm dừng và có 12 lượt ghi nền ngoài publication, lag đạt **50.918 byte**, vượt ngưỡng **32.768 byte**. Resume rồi heartbeat cập nhật `confirmed_flush_lsn` và lag về **0 byte**. Sau khi drop slot và reclaim, WAL giữ lại là **0 byte**. Lag đo phần WAL phía sau vị trí đã xác nhận, còn retained WAL đo phần WAL vẫn lưu trong mô phỏng. [Code M4](../../lab/src/template.py#L292) · [Log core](../../lab/results/pytest-core.txt)

### M5 — Schema Evolution BACKWARD

| Schema | Kết quả | Lý do |
|---|---|---|
| v1 | Đăng ký phiên bản 1 | Schema đầu tiên của subject |
| v2 | Đăng ký phiên bản 2 | `cod_fee_vnd` có default `0` |
| v3 | Từ chối | `customs_clearance_code` là trường bắt buộc mới thiếu default |
| v4 | Từ chối | `cod_amount_vnd` đổi kiểu từ `int` sang `string` |

Registry giữ đúng hai bản đã chấp nhận. Mỗi lần kiểm dùng schema đã đăng ký gần nhất của subject. [Code M5](../../lab/src/template.py#L332) · [Log core](../../lab/results/pytest-core.txt)

### Tham khảo Docker/dbt

Cấu hình Debezium chọn publication `logix_pub`, slot `logix_cod_slot` và heartbeat ghi vào bảng thuộc CDC. Predicate chỉ áp dụng Outbox Event Router lên sự kiện bảng outbox. Mô hình dbt xếp hạng theo LSN trên từng `shipment_id` rồi incremental merge bằng khóa này. dbt giữ bản ghi xóa với cờ `is_deleted`, còn merge sink của lab xóa dòng và giữ watermark trong bộ nhớ. Phần này được đối chiếu qua các tệp cấu hình và SQL. [Cấu hình Debezium](../../docs/references/docker/debezium-postgres-connector.json) · [Mô hình dbt](../../docs/references/docker/dbt_fct_cod_settlement.sql)

## 4. Quyết định kỹ thuật

Ghi sink trước commit offset giữ khả năng replay sau khi consumer dừng. Merge cần khóa `shipment_id` và LSN để giữ bản cập nhật mới hơn. Watermark của thao tác xóa ngăn bản ghi cũ hoặc trùng LSN làm vận đơn xuất hiện lại. Chứng minh trong lab giữ sink sống qua crash của consumer. Khi hệ thống sản xuất có thể mất cả tiến trình sink, watermark cần được lưu bền cùng trạng thái mà nó bảo vệ.

## 5. Kiểm tra các trường hợp biên

CDC có tombstone không mang payload. Consumer tính tombstone vào số thông điệp đã xử lý và vào offset của partition. Một lượt kiểm bổ sung đưa tombstone vào offset thấp hơn sự kiện có LSN nhưng sắp xếp tombstone sau sự kiện đó. Crash tại tombstone giữ nguyên cả hai thông điệp để đọc lại. Sau replay, partition được commit tới offset lớn nhất cộng một và sink chỉ có một dòng.

```powershell
python lab/tools/check_frozen.py
python lab/src/template.py
python lab/tools/test_lab.py lab/tests/autograder -q
python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q
python lab/tools/test_lab.py lab/tests -q
python -c "import sys; sys.path.insert(0, 'lab/src'); from template import run_crash_and_replay_proof; print(run_crash_and_replay_proof())"
```

## 6. Tự đánh giá và sử dụng AI

Kết quả chạy cục bộ đáp ứng các điều kiện kỹ thuật của CP1–CP5, gồm cả hai đối chứng bắt buộc của M3. Điểm chính thức còn phụ thuộc vào cách đánh giá của giảng viên và quy định về sử dụng AI. OpenAI Codex trực tiếp triển khai code, chạy chương trình và pytest, lưu hai log từ đầu ra thực, rồi soạn báo cáo theo kết quả đo. [Rubric](../../docs/RUBRIC.md) · [Quy định Lab 18](../../docs/RULES.md)

## 7. Tài liệu tham khảo

- [Hướng dẫn thực hành Lab 18](../../docs/student_guide.md)
- [Engine mô phỏng được cấp](../../lab/src/pipeline_engine.py)
- [Phạm vi mô phỏng và tài liệu Docker/dbt](../../docs/references/README.md)
