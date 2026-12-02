# Báo cáo cá nhân — Lab 18

> **[TODO — tự viết]** Các mục ghi `[TODO — tự viết]` là phần giải thích bạn phải tự trình bày (theo docs/RULES.md, AI không được viết thay báo cáo). Các số liệu ở mục 3 lấy từ lần chạy thật trên máy; trước khi nộp, hãy chạy lại và đối chiếu. Xóa dòng ghi chú này khi hoàn tất.

## 1. Thông tin

- Họ và tên: Trương Đức Phát
- MSSV: 2A202603757
- Lớp: [TODO]
- Repo bài nộp: https://github.com/trdphat/K5-L3L4-Track2-DAY18-TruongDucPhat-2A202603757-Data-Pipelines
- Commit được nộp: [TODO — điền hash commit cuối cùng sau khi push]
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.13.17 (venv `.venv`), Windows 11 Pro 10.0.26100, pytest 8.4.2

## 2. Tóm tắt cách làm

[TODO — tự viết] Mô tả luồng CDC → outbox → sink, bốn lượt đối chứng crash/replay và các checkpoint đã hoàn thành. Nêu giới hạn mô phỏng SQLite/Kafka/WAL cục bộ.

Commit theo milestone:

| Milestone | Commit | Hàm |
|---|---|---|
| M1 | `f09a4bd` | `run_delete_visibility_drill` |
| M2 | `46e265f` | `write_order_and_outbox_atomic`, `route_outbox_event` |
| M3 | `c89ac82` | `consume_batch_with_sink`, `run_crash_and_replay_proof` |
| M4 | `9956934` | `run_slot_hygiene_drill` |
| M5 | `a3e8509` | `check_schema_evolution_backward` |

## 3. Kết quả và bằng chứng

- Code: [`../../lab/src/template.py`](../../lab/src/template.py)
- Log core (M1–M5): [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt): `10 passed`, exit code 0
- Log edge + FROZEN: [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt): `18 passed`, exit code 0
- `python lab/tools/check_frozen.py`: `FROZEN OK: 17/17 protected files match.`

### M1 — Delete Visibility

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` → `2 passed`

Quan sát được:
- Nightly batch: 9 dòng (10 seed − 1 bị xóa), `batch_saw_delete=False`, `batch_saw_intermediate_failed=False` (LX-HOP-001 chỉ còn `COD_COLLECTED`).
- CDC: 1 sự kiện `op="d"` cho LX-DEL-001 (`after=None`, `before.shipment_id="LX-DEL-001"`), 1 tombstone (`value=None`); trạng thái LX-HOP-001 theo LSN: `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`.

Giải thích: [TODO — tự viết]

### M2 — Transactional Outbox

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q` → `3 passed`

Quan sát được:
- Ghi thành công: `cod_shipments` 1 dòng, `outbox_events` 1 dòng (`aggregateid="LX-OBX-01"`).
- `fail_after_order=True`: `RuntimeError` được ném, cả hai bảng đều rỗng sau rollback.
- Routing: 3 sự kiện của `LX-KEY-99` vào topic `logix.outbox.event.Shipment`, key `LX-KEY-99`, cùng 1 partition, đúng thứ tự `CREATED → IN_TRANSIT → COD_COLLECTED`; headers có `event_id`, `event_type`.

Giải thích: [TODO — tự viết]

### M3 — Crash-and-Replay Proof

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q` → `2 passed` (edge: crash sau 2 và sau 8 thông điệp vẫn khớp golden)

Bốn lượt đối chứng (`crash_after_n=4`):

| Lượt | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge có crash + replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash (baseline) | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append có crash + replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- `merge_matches_golden = True`, `append_corrupted = True`, `replay_extra_rows = 16 − 12 = 4`.
- Sai số do kiểu sink append (không replay): 12 − 5 = 7 dòng, 7.850.000 − 2.650.000 = 5.200.000 VND.
- Sai số tăng thêm do replay: 4 dòng, 10.900.000 − 7.850.000 = 3.050.000 VND (4 thông điệp đầu theo LSN: 101–104).

Giải thích: [TODO — tự viết: vì sao merge idempotent, vì sao append nhân đôi, vai trò của việc commit offset sau khi ghi sink]

### M4 — Replication Slot Hygiene

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q` → `1 passed`

Quan sát được (`noise_writes=12`, ngưỡng 32.768 byte):
- `lag_while_paused_bytes = 50918` > 32.768 → `alert_triggered = True`
- `lag_after_heartbeat_bytes = 0`
- `retained_wal_after_drop_bytes = 0`

Giải thích: [TODO — tự viết]

### M5 — Schema Evolution BACKWARD

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q` → `2 passed`

| Schema | compatible | registered_version | breaking_fields | Lý do |
|---|---|---|---|---|
| v1_baseline | True | 1 | [] | chưa có schema trước |
| v2_additive_with_default | True | 2 | [] | thêm `cod_fee_vnd` có default 0 |
| v3_breaking_required_no_default | False | None | `customs_clearance_code` | trường mới bắt buộc, không có default |
| v4_breaking_type_change | False | None | `cod_amount_vnd` | đổi type `int` → `string` |

Giải thích: [TODO — tự viết]

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

[TODO — tự viết, hoặc ghi rõ "Không làm phần tham khảo S1".]

## 4. Quyết định kỹ thuật

[TODO — tự viết] Chọn một quyết định ảnh hưởng kết quả, giải thích đầu vào/đầu ra và đánh đổi. Phân biệt khái niệm production với phần engine mô phỏng.

## 5. Khó khăn và cách xử lý

[TODO — tự viết] Ghi lỗi thực tế, cách tái hiện, sửa đổi và kiểm tra lại.

## 6. Tự đánh giá và sử dụng AI

[TODO — tự viết] Đối chiếu từng CP với docs/RUBRIC.md, nêu phần chưa đạt.

Sử dụng AI: [TODO — tự viết: công cụ AI đã dùng (Claude Code), dùng cho phần nào, và bạn đã tự kiểm chứng ra sao.]

## 7. Tài liệu tham khảo

[TODO — tự viết] Liệt kê nguồn và phần tham khảo, hoặc ghi không dùng nguồn ngoài.
