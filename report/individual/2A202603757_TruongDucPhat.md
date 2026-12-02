# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Trương Đức Phát
- MSSV: 2A202603757
- Lớp: K5 · L3/L4 · Track2 (theo thông tin repo)
- Bài thực hành: Day18 — Data Pipelines: CDC, Outbox và Crash/Replay
- Repo bài nộp: https://github.com/trdphat/K5-L3L4-Track2-DAY18-TruongDucPhat-2A202603757-Data-Pipelines
- Commit mã nguồn đối chiếu khi kiểm thử: `392e4c12a377a3e047141926f767af9b852e8978`.
- Thời điểm đối chiếu số liệu: 20:33 ngày 02/12/2026, GMT+7.
- Môi trường thực tế: Python 3.13.17, môi trường ảo `.venv`, Windows 11 build 26100, pytest 8.4.2. Core dùng thư viện chuẩn Python và pytest, theo `lab/config/requirements.txt`.

## 2. Tóm tắt cách làm

Bài thực hành mô phỏng luồng xử lý thay đổi dữ liệu vận đơn LogiX-VN. Ở nguồn, đơn hàng và bản ghi outbox được ghi trong cùng một transaction. CDC đọc lịch sử thay đổi; router chuyển sự kiện outbox sang topic theo loại aggregate và dùng mã vận đơn làm key. Consumer áp dụng sự kiện vào sink rồi mới commit offset. Cách tổ chức này cho phép kiểm tra hai vấn đề: tránh ghi đơn hàng thành công nhưng thiếu sự kiện, và giữ kết quả sink đúng khi consumer nhận lại dữ liệu sau crash.

Các milestone được triển khai thành những drill độc lập trong `lab/src/template.py`. M1 đối chiếu batch với CDC; M2 kiểm tra transaction và routing; M3 nạp trực tiếp fixture CDC `logix_cod_events.jsonl` để chạy bốn lượt đối chứng; M4 mô phỏng WAL retention khi connector dừng; M5 kiểm tra schema BACKWARD. M3 dùng broker và sink riêng cho từng lượt để kết quả của các lượt không ảnh hưởng lẫn nhau.

Code sử dụng engine được cấp sẵn: SQLite cho dữ liệu nguồn và sink, `LocalKafkaBroker` cho topic/partition/offset, `LocalSchemaRegistry` cho version schema và các API mô phỏng WAL/replication slot. Phạm vi kiểm chứng là hành vi của mô hình cục bộ này. Các giới hạn vận hành được trình bày ở mục 4.

Commit theo milestone:

| Milestone | Commit | Hàm triển khai |
|---|---|---|
| M1 | `f09a4bd` | `run_delete_visibility_drill` |
| M2 | `46e265f` | `write_order_and_outbox_atomic`, `route_outbox_event` |
| M3 | `c89ac82` | `consume_batch_with_sink`, `run_crash_and_replay_proof` |
| M4 | `9956934` | `run_slot_hygiene_drill` |
| M5 | `a3e8509` | `check_schema_evolution_backward` |

## 3. Kết quả và bằng chứng

Các lệnh sau được chạy từ root bằng Python trong `.venv`; cả bốn đều trả exit code 0:

```powershell
.\.venv\Scripts\python.exe lab/tools/check_frozen.py
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q
.\.venv\Scripts\python.exe lab/src/template.py
```

- Code: [`lab/src/template.py`](../../lab/src/template.py).
- Log core M1–M5: [`pytest-core.txt`](../../lab/results/pytest-core.txt), `10 passed in 0.05s`.
- Log edge và FROZEN: [`pytest-edge.txt`](../../lab/results/pytest-edge.txt), `18 passed in 3.51s`.
- Checker: `FROZEN OK: 17/17 protected files match.`
- Smoke chạy hết M1–M5 và kết thúc bình thường. Smoke chỉ thử schema v1; kết quả v2–v4 được đối chiếu riêng bằng kiểm thử và lần gọi các hàm.
- Dữ liệu trả về khi gọi các hàm M1–M5, môi trường, commit, SHA-256 của `template.py` và output các lệnh: [`report-evidence.json`](../../lab/results/report-evidence.json). Hai file log pytest được lưu trực tiếp từ output tiến trình chạy test.

### M1 — Delete Visibility

Hai test M1 trong bộ core đều đạt. Với 10 vận đơn seed, sau khi cập nhật `LX-HOP-001` và xóa `LX-DEL-001`:

- Batch còn 9 dòng; `batch_saw_delete=False`, `batch_saw_intermediate_failed=False`. Vận đơn `LX-HOP-001` chỉ còn trạng thái `COD_COLLECTED`.
- CDC có một sự kiện `op="d"` cho `LX-DEL-001`, với `after=None` và `before.shipment_id="LX-DEL-001"`, cùng một tombstone có `value=None`.
- Lịch sử trạng thái của `LX-HOP-001` theo LSN là `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`.

Batch đọc ảnh chụp trạng thái hiện tại nên dòng đã hard delete biến mất và các trạng thái trung gian bị thay thế bởi lần cập nhật sau. CDC đọc các thay đổi từ log nên vẫn thể hiện được cả cập nhật và xóa. Replication slot được tạo tại LSN 0 trước khi nạp seed để giữ lịch sử từ đầu. Khi lọc sự kiện, code kiểm tra payload là `dict` trước khi đọc `op` hoặc `after`, vì tombstone mang giá trị `None`. Sự kiện delete cung cấp thông tin xóa cho sink; tombstone mang ý nghĩa phục vụ log compaction trong mô hình Kafka.

### M2 — Transactional Outbox

Ba test M2 trong bộ core đều đạt:

- Trường hợp thành công: `cod_shipments` có một dòng, `outbox_events` có một dòng với `aggregateid="LX-OBX-01"`.
- Trường hợp `fail_after_order=True`: phát sinh `RuntimeError("Simulated mid-tx failure")`; cả hai bảng đều rỗng sau rollback.
- Ba sự kiện của `LX-KEY-99` được route vào `logix.outbox.event.Shipment`, cùng key `LX-KEY-99`, cùng một partition và giữ thứ tự `CREATED → IN_TRANSIT → COD_COLLECTED`. Headers chứa `event_id` và `event_type`.

Hai lần ghi được đặt trong `with db.transaction():`, vì vậy lỗi giữa chừng hủy cả thay đổi của đơn hàng. Điều này tránh trạng thái đơn hàng đã được lưu nhưng không có bản ghi outbox để phát sự kiện. Router giải mã payload nếu đầu vào là chuỗi JSON, tạo topic từ `aggregatetype` và đặt key theo `aggregateid`. Với số partition cố định trong drill, các sự kiện cùng vận đơn đi vào cùng partition và giữ thứ tự gửi. Transaction này bảo đảm tính nguyên tử tại nguồn; việc phát và xử lý sự kiện vẫn cần cơ chế replay và sink xử lý lặp an toàn.

### M3 — Crash-and-Replay Proof

Hai test M3 trong bộ core đều đạt. Với `crash_after_n=4`, bốn lượt đối chứng có kết quả:

| Lượt | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge có crash + replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash (baseline) | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append có crash + replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

`merge_matches_golden=True`, `append_corrupted=True` và `replay_extra_rows=4`.

Consumer ghi sink trước, sau đó mới commit offset tiếp theo (`highest_offset + 1`) cho từng partition khi batch hoàn tất. Khi crash sau bốn thông điệp, sink đã nhận dữ liệu nhưng offset chưa được commit. Lần gọi lại consumer đọc lại các thông điệp chưa commit, thể hiện cơ chế at-least-once.

Merge dùng `shipment_id` làm khóa và gọi API upsert/delete có kiểm tra LSN của engine. Gửi lại cùng sự kiện không tạo thêm dòng; LSN cũ không ghi đè trạng thái mới hơn. Delete watermark của engine chặn dữ liệu cũ hoặc cùng LSN làm sống lại vận đơn đã xóa. Do đó số dòng, tổng COD và checksum sau replay trùng golden. Tombstone được bỏ qua khi ghi sink nhưng vẫn được tính là thông điệp đã xử lý để offset có thể tiến lên.

Append thêm một dòng cho mỗi sự kiện tạo/cập nhật/snapshot và bỏ qua delete, nên chứa cả các trạng thái lịch sử. Cần tách hai loại sai số:

- Sai số do kiểu sink, ngay cả khi không replay: `12 − 5 = 7` dòng và `7.850.000 − 2.650.000 = 5.200.000 VND` so với golden.
- Phần tăng thêm do replay: `16 − 12 = 4` dòng và `10.900.000 − 7.850.000 = 3.050.000 VND`. Đây là bốn thông điệp đầu theo LSN 101–104 được xử lý lại.

Bộ edge còn kiểm tra crash tại mốc 2 và 8 thông điệp, batch chỉ có tombstone, stale LSN và delete watermark. Các trường hợp này đều đạt trong lần chạy lại.

### M4 — Replication Slot Hygiene

Test M4 trong bộ core đạt. Với `noise_writes=12`, mỗi lần ghi thêm 4.096 byte noise (chưa tính phần thông tin bao quanh sự kiện) và ngưỡng cảnh báo 32.768 byte:

- `lag_while_paused_bytes=50918`, lớn hơn ngưỡng nên `alert_triggered=True`.
- Sau `resume_connector` và `emit_heartbeat`, `lag_after_heartbeat_bytes=0`.
- Sau `drop_replication_slot` và `reclaim_wal`, `retained_wal_after_drop_bytes=0`.

Khi connector dừng nhưng slot còn tồn tại, vị trí đã xác nhận không tiến lên trong khi nguồn vẫn tạo WAL. Vì vậy WAL bị giữ lại, kể cả phần noise ngoài luồng dữ liệu CDC quan tâm. Trong mô hình, connector hoạt động lại rồi phát heartbeat giúp tiến vị trí xác nhận và giảm lag về 0. Khi kết thúc sử dụng pipeline, drop slot rồi reclaim gỡ ràng buộc giữ WAL. Drop slot làm mất vị trí tiếp tục đọc của lượt CDC đó, nên chỉ phù hợp khi đã quyết định ngừng hoặc thiết lập lại lượt CDC.

### M5 — Schema Evolution BACKWARD

Hai test M5 trong bộ core đều đạt. Các schema được thử lần lượt trên cùng subject `logix.public.cod_shipments-value`:

| Schema đầu vào | compatible | registered_version | breaking_fields | Lý do |
|---|---|---|---|---|
| v1_baseline | True | 1 | `[]` | Chưa có schema trước đó |
| v2_additive_with_default | True | 2 | `[]` | Thêm `cod_fee_vnd` có default 0 |
| v3_breaking_required_no_default | False | None | `["customs_clearance_code"]` | Trường mới bắt buộc nhưng không có default |
| v4_breaking_type_change | False | None | `["cod_amount_vnd"]` | Đổi type `int` thành `string` |

BACKWARD xét khả năng schema mới đọc dữ liệu do schema cũ tạo ra. Default 0 của v2 cung cấp giá trị khi bản ghi cũ chưa có `cod_fee_vnd`. V3 yêu cầu trường mà dữ liệu cũ không có và không cung cấp default; v4 thay kiểu trường đang tồn tại, vi phạm quy tắc của bộ kiểm cục bộ. Hàm trả về tên trường và lý do cụ thể cho hai trường hợp bị từ chối.

Hàm chỉ đăng ký khi tương thích, nên v3 và v4 không làm tăng version registry; schema mới nhất được chấp nhận vẫn là v2. Việc so sánh dùng schema mới nhất đã đăng ký, với tập quy tắc giản lược của bài lab.

### Tham khảo Docker/dbt

Không làm phần tham khảo S1. Các kết quả trên thuộc core M1–M5 và được chạy cục bộ bằng Python.

## 4. Quyết định kỹ thuật

Quyết định ảnh hưởng trực tiếp đến tính đúng là commit offset sau khi toàn bộ batch đã được áp dụng vào sink, kết hợp merge theo `shipment_id` và LSN. Đầu vào của consumer là các thông điệp chưa commit, gồm payload CDC và tombstone. Đầu ra là trạng thái sink cùng offset tiếp theo của từng partition. Với merge, các thao tác `c/u/r` đi qua upsert và `d` đi qua delete; với append, các thao tác `c/u/r` thêm dòng mới.

Nếu commit offset trước khi ghi sink, crash ở khoảng giữa có thể khiến thông điệp được đánh dấu đã xử lý dù dữ liệu chưa được ghi. Ghi sink trước tránh khoảng mất dữ liệu đó, nhưng tạo khả năng nhận lại sự kiện. Đánh đổi là một batch lớn có thể phải replay nhiều thông điệp sau crash, đồng thời sink phải hỗ trợ xử lý lặp an toàn. Bốn lượt đối chứng ở M3 cho thấy merge phù hợp với bảng trạng thái vận đơn hiện tại; append cần thêm bước dựng trạng thái cuối nếu dùng làm lịch sử sự kiện.

Các giới hạn của bằng chứng:

- SQLite, WAL/slot, broker và registry đều chạy cục bộ. Crash là ngoại lệ được tiêm rồi gọi lại consumer trên cùng đối tượng broker/sink; bài chưa kiểm chứng phục hồi dữ liệu sau khi tiến trình hoặc máy chết thật.
- `poll_ordered_by_lsn` cung cấp thứ tự LSN toàn cục trong mô hình. Trong Kafka thực tế, bảo đảm thứ tự gắn với từng partition; thiết kế cần xét thêm các trường hợp vận hành như thay đổi partition và rebalance.
- LSN guard và delete watermark do `pipeline_engine.py` cung cấp. Phần triển khai trong `template.py` chịu trách nhiệm gọi đúng API và commit offset đúng lúc.
- Bộ kiểm schema chỉ bao phủ quy tắc đã nêu trong đề và so với schema mới nhất, chưa bao phủ toàn bộ quy tắc Avro hoặc Schema Registry thực tế.

## 5. Khó khăn và cách xử lý

Các tình huống dưới đây được tái hiện có chủ đích trong drill hoặc bộ kiểm thử; chúng là bằng chứng về xử lý lỗi, không phải lịch sử các lỗi lập trình đã gặp:

| Tình huống | Cách tái hiện | Cách xử lý trong code | Bằng chứng kiểm tra lại |
|---|---|---|---|
| Ghi đơn hàng nhưng chưa ghi outbox | Gọi `write_order_and_outbox_atomic` với `fail_after_order=True` | Đặt hai lần ghi trong cùng transaction, để ngoại lệ kích hoạt rollback | Test M2 và dữ liệu M2 trong `report-evidence.json`: cả hai bảng rỗng |
| Sink nhận lại dữ liệu sau crash | Chạy M3 với `crash_after_n=4` | Giữ offset chưa commit khi lỗi; gọi lại consumer; dùng merge có LSN guard | Merge khớp golden; append tăng thêm 4 dòng |
| Tombstone không có payload | Đưa batch chỉ chứa `value=None` vào consumer | Kiểm tra `None` trước khi đọc payload, vẫn tính thông điệp để commit offset | `test_tombstone_only_batch_does_not_crash_consumer` đạt |
| Sự kiện cũ ghi đè hoặc làm sống lại dòng đã xóa | Gửi upsert có LSN cũ; delete rồi gửi lại upsert cũ/cùng LSN | Dùng API merge có kiểm tra LSN và delete watermark của engine | Hai test edge về stale LSN và delete watermark đạt |
| WAL tăng khi connector tạm dừng | Pause slot rồi tạo 12 noise writes | Đo lag để cảnh báo; resume và heartbeat; drop/reclaim khi ngừng sử dụng | M4: lag 50.918 byte, sau phục hồi còn 0 |

Một điểm dễ nhầm khi phân tích là quy toàn bộ sai lệch append cho replay. Việc thêm lượt append không crash làm baseline giúp tách được 5.200.000 VND sai lệch do cách lưu lịch sử khỏi 3.050.000 VND tăng thêm do replay.

## 6. Tự đánh giá và sử dụng AI

Đối chiếu với [`docs/RUBRIC.md`](../../docs/RUBRIC.md):

| Checkpoint | Trọng số | Tự đối chiếu bằng chứng |
|---|---:|---|
| CP0 | Chuẩn bị | Có môi trường `.venv`, FROZEN đạt và smoke chạy hết |
| CP1 / M1 | 15 | Đạt các hành vi batch/CDC, delete, tombstone và trạng thái trung gian; 2 test core đạt |
| CP2 / M2 | 20 | Đạt commit/rollback nguyên tử và routing theo aggregate; 3 test core đạt |
| CP3 / M3 | 35 | Đủ bốn lượt đối chứng; merge khớp golden cả count, COD, SHA-256; tách được 4 dòng tăng thêm do replay; 2 test core đạt |
| CP4 / M4 | 15 | Lag vượt ngưỡng; heartbeat và drop/reclaim đưa các chỉ số yêu cầu về 0; 1 test core đạt |
| CP5 / M5 | 15 | Chấp nhận v1/v2, từ chối v3/v4 với trường và lý do cụ thể; 2 test core đạt |

Theo kết quả tự kiểm, các yêu cầu chức năng của năm milestone đều có bằng chứng, bao gồm cả hai điều kiện bắt buộc của M3. Trọng số trong bảng là mức điểm của rubric; điểm chính thức còn phụ thuộc việc TA đối chiếu code, nguồn bằng chứng và phần giải thích/vấn đáp. Phần S1 chưa thực hiện; giới hạn kiểm chứng trên dịch vụ thực được nêu ở mục 4.

**Sử dụng AI:** Trong lần hoàn thiện báo cáo này, Codex (OpenAI) hỗ trợ đọc code, tài liệu, lịch sử commit; chạy lại lệnh kiểm tra; đối chiếu kết quả và soạn nội dung giải thích, bảng kết quả, tự đánh giá. Bản báo cáo có nội dung do AI hỗ trợ viết. Các số liệu được kiểm chứng bằng lần chạy chương trình và bộ test, lưu tại `lab/results`; các tình huống khó khăn được đối chiếu với code và test có sẵn. Thông tin này mô tả phần AI hỗ trợ trong lần cập nhật hiện tại, không xác nhận thay người học việc tự giải thích khi vấn đáp. Quy định về phạm vi sử dụng AI của bài nằm tại [`docs/RULES.md`](../../docs/RULES.md).

## 7. Tài liệu tham khảo

Các nguồn được dùng để hoàn thiện báo cáo đều nằm trong repo:

- [`docs/student_guide.md`](../../docs/student_guide.md) và [`docs/exercises.md`](../../docs/exercises.md): yêu cầu triển khai, cách tái hiện các drill M1–M5.
- [`docs/CHECKPOINTS.md`](../../docs/CHECKPOINTS.md) và [`docs/RUBRIC.md`](../../docs/RUBRIC.md): tiêu chí hoàn thành và trọng số tự đánh giá.
- [`docs/RULES.md`](../../docs/RULES.md) và [`docs/SUBMISSION.md`](../../docs/SUBMISSION.md): quy định chỉnh sửa, bằng chứng, khai báo AI và sản phẩm nộp.
- [`lab/src/template.py`](../../lab/src/template.py) và [`lab/src/pipeline_engine.py`](../../lab/src/pipeline_engine.py): đối chiếu implementation, API sink, LSN guard, delete watermark và giới hạn mô phỏng.
- [`lab/tests/autograder/test_lab.py`](../../lab/tests/autograder/test_lab.py), [`lab/tests/test_edge_cases.py`](../../lab/tests/test_edge_cases.py), [`lab/raw-data`](../../lab/raw-data): kiểm tra hành vi mong đợi và dữ liệu đầu vào.
- [`lab/results`](../../lab/results): log kiểm thử và số liệu thực tế của lần đối chiếu.

Không sử dụng nguồn tài liệu ngoài repo trong lần hoàn thiện báo cáo này.
