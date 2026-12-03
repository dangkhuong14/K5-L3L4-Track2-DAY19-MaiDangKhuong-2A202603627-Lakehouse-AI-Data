# Báo cáo cá nhân — Lab 19

Đổi tên thành MSSV_HoTen.md. Thay hướng dẫn bằng phần trình bày của bạn; không dùng AI viết thay báo cáo hoặc tạo kết quả.

## 1. Thông tin

- Họ và tên: Mai Đăng Khương
- MSSV: 2A202603627
- Lớp: L3A-Track2
- Repo bài nộp: K5-L3L4-Track2-DAY19-MaiDangKhuong-2A202603627-Lakehouse-AI-Data
- Commit được nộp: 40d6004f2f77e8e40d5e37a903d0fe8c9478fe99
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.12.16; numpy 2.0.2, pytest 8.4.2.

## 2. Tóm tắt cách làm

Mọi bước đều đi qua `LocalIcebergCatalog`: tạo bảng, ghi, rồi đọc theo snapshot. Mỗi lần chạy dùng một warehouse tạm riêng. Cách làm từng phần:

- **Ghim run manifest (M1):** nạp corpus v1, được snapshot 1001. Ghi `run_manifest.json` gồm `snapshot_id`, `model_id`, `dimension`, `prompt_version` và `index_version`. Sau đó cập nhật corpus v2, được snapshot 1002. Đọc lại manifest từ đĩa rồi time travel về `snapshot_id` đã ghim: thấy phí COD 1.5%, còn bản mới nhất là 2.0%; `current_snapshot_id` vẫn là 1002 (đọc lịch sử không làm rollback).
- **Đọc snapshot qua catalog và direct path (M2):** reader đọc thẳng theo đường dẫn file metadata chỉ đọc được 8 dòng và bị chặn khi ghi. Ghi qua catalog thì thành công, ra 9 dòng: catalog commit bằng compare-and-swap, nhảy lên version 3. Reader cũ vẫn thấy 8 dòng vì nó giữ đường dẫn tới file metadata cũ.
- **Xóa logic, rồi xóa vật lý (M3):**
  - `logical_delete` làm chunk thu hồi biến mất khỏi bản mới nhất. Snapshot cũ và file dữ liệu vẫn còn.
  - `expire_snapshots(keep_last=1)` bỏ snapshot cũ khỏi metadata, nhưng file vẫn nằm trên đĩa.
  - `remove_orphan_files()` mới xóa file thu hồi.
- **Cập nhật vector theo content hash (M4):** khóa `(chunk_hash, model_id, dimension)` quyết định chunk nào phải embed lại.
  - Số lần gọi embed: 8 ở lần đầu, 2 khi lên v2 (chỉ 2 chunk COD đổi nội dung), 8 khi đổi từ 64 chiều sang 128 chiều.
  - Hàng cũ được giữ nguyên: tổng 18 hàng, vector 64 chiều và 128 chiều cùng tồn tại.
- **Partition pruning (M5):** dùng `bucket(4, depot_id)` và `truncate(2, region)`, mỗi document ghi thành một file riêng. Truy vấn `HN-CG`/`HN` chỉ đọc 1 trong 4 file và trả đúng `CHUNK-COD-01A`, `CHUNK-COD-01B`.
- **Stretch S1:** nâng bảng từ v2 lên v3, rồi xóa logic bằng sidecar deletion vector theo `_row_id`. Đọc snapshot v2 được 8 dòng, snapshot v3 được 7 dòng.

**Checkpoint đã hoàn thành:**
- CP1–CP5 (M1–M5) và stretch S1 đều xong.
- Test: core 8/8, edge 20/20, stretch 2/2; `check_frozen` báo OK.
- Log nằm trong `lab/results/`: `pytest-core.txt`, `pytest-edge.txt`, `pytest-stretch.txt`.

**Giới hạn của engine mô phỏng:**
- Metadata, manifest và data đều là JSON/JSONL, không phải Iceberg/Parquet/Avro thật. Catalog là một file `catalog.json` cộng khóa file cục bộ, không phải REST catalog. Deletion vector là JSON liệt kê `_row_id`, không phải Puffin/roaring bitmap.
- Embedder `DeterministicMrlEmbedder` sinh vector từ hash của token, không chạy model Qwen nên vector không có nghĩa ngữ nghĩa. Số lần gọi embed thì đo được thật, nên vẫn chứng minh được logic re-embed tăng dần.

## 3. Kết quả và bằng chứng

Dẫn đến code `../../lab/src/template.py` và log đã tạo trong `../../lab/results`. Không thay hướng dẫn bằng số mẫu của đề nếu chưa chạy ra kết quả đó.

### M1 — Time Travel và Run Manifest

**Code:** `build_run_manifest`, `run_time_travel_proof` (và 2 hàm phụ `_load_chunks_with_hash`, `_text_of`) trong [`lab/src/template.py`](../../lab/src/template.py).

**Lệnh kiểm tra và kết quả:**

```bash
python lab/tools/check_frozen.py          # FROZEN OK: 17/17 protected files match.
python lab/tools/test_lab.py lab/tests/autograder -k m1 -v
# test_m1_run_manifest_pins_snapshot_model_prompt_and_index PASSED
# test_m1_time_travel_reconstructs_v1_from_manifest_without_rollback PASSED
# 2 passed, 8 deselected
```

**Bằng chứng:**
- Log pytest: [`lab/results/pytest-m1.txt`](../../lab/results/pytest-m1.txt)
- Manifest tạo ra từ lượt chạy: [`lab/results/run_manifest.json`](../../lab/results/run_manifest.json)
- Giá trị trả về quan sát được: [`lab/results/m1-observed.txt`](../../lab/results/m1-observed.txt)
- Commit: d039c21a7ff3508d4da46e2e02b148128981443e

**Hành vi quan sát được:**

| Kiểm tra | Kết quả |
|---|---|
| `snap_v1` (sau khi nạp corpus v1) | `1001` |
| `snap_v2` (sau `replace_rows_by_key` với corpus v2) | `1002` |
| `snapshot_id` trong `run_manifest.json` | `1001` (trùng `snap_v1`) |
| `CHUNK-COD-01A` đọc tại snapshot ghim trong manifest | "…Phi dich vu COD ap dung la **1.5%**…" |
| `CHUNK-COD-01A` đọc ở latest | "…cap nhat thanh **2.0%**…" |
| `current_snapshot_id` sau khi time travel | `1002`, nghĩa là bảng không bị rollback |
| Số chunk_hash ở snapshot lịch sử | 8 |

**Giải thích:**
- Mỗi lần ghi vào bảng tạo một snapshot mới; file dữ liệu cũ không bị sửa. Vì vậy snapshot 1001 vẫn đọc được dù bảng đã sang 1002.
- `run_manifest.json` ghim `snapshot_id` cùng `model_id`, `dimension`, `prompt_version`, `index_version`. Nhờ đó dựng lại được toàn bộ đầu vào của lượt chạy `run-20261202-1610-001`, không chỉ phần dữ liệu. Trợ lý trả lời 1.5% vì lượt chạy đó dùng snapshot 1001.
- Manifest được đọc lại từ đĩa (`json.loads(manifest_path.read_text())`), không dùng biến trong bộ nhớ. Như vậy mới chứng minh được rằng file manifest đủ để tái lập lượt chạy.
- `read_rows(snapshot_id=...)` chỉ đọc. Nó khác `rollback_to_snapshot`, hàm sẽ dời con trỏ hiện tại. Sau khi đọc, `current_snapshot_id` vẫn là 1002.
- Giới hạn: engine lưu metadata và dữ liệu bằng JSON/JSONL mô phỏng Iceberg, không phải bảng Iceberg/Parquet thật. Snapshot id là số tăng dần do engine cấp.

### M2 — Direct Path và Catalog

**Code:** `run_direct_vs_catalog_drill` (TODO 3) trong [`lab/src/template.py`](../../lab/src/template.py).

**Lệnh kiểm tra và kết quả:**

```bash
python lab/tools/check_frozen.py          # FROZEN OK: 17/17 protected files match.
python lab/tools/test_lab.py lab/tests/autograder -k m2 -v
# test_m2_direct_path_blocks_writes_and_catalog_commits_atomically PASSED
# 1 passed, 9 deselected
```

**Bằng chứng:**
- Log pytest: [`lab/results/pytest-m2.txt`](../../lab/results/pytest-m2.txt)
- Giá trị quan sát được: [`lab/results/m2-observed.txt`](../../lab/results/m2-observed.txt)
- Commit: e3dcfec87c7d7d43a49d747c9166e63f8e299df3

**Hành vi quan sát được:**

| Kiểm tra | Kết quả |
|---|---|
| `DirectPathTableReader(metadata_path).read_rows()` | 8 dòng |
| `direct_reader.write_rows(...)` | `PermissionError`: "Direct path access is READ-ONLY…", nên `direct_write_blocked = True` |
| `catalog.load_table(...).append_rows([extra_chunk])` rồi `read_rows()` | 9 dòng |
| Snapshot trước / sau khi ghi qua catalog | 1001 → 1002 (`catalog_snapshot_advanced = True`) |
| `catalog.json` sau khi ghi | `version: 3`, trỏ tới `v3-*.metadata.json` |
| Direct reader tạo **trước** lần ghi, đọc lại **sau** lần ghi | vẫn 8 dòng, trong khi catalog thấy 9 |

**Giải thích:**
- Direct path đọc thẳng một file metadata cụ thể, không qua catalog. Đọc thì an toàn vì file metadata và data bất biến. Ghi thì bị chặn, vì ghi kiểu này không cập nhật con trỏ trong `catalog.json`: không ai biết có phiên bản mới, và hai người ghi cùng lúc có thể đè lên nhau.
- Ghi qua catalog: engine ghi data file + manifest + metadata mới (`v3-*.metadata.json`), rồi `compare_and_swap` kiểm tra version hiện tại vẫn là 2 mới dời con trỏ sang 3. Nếu ai đó đã commit trước, version không khớp nên lệnh bị từ chối (optimistic concurrency). Catalog được thay bằng `os.replace`, nên người đọc chỉ thấy bản cũ hoặc bản mới, không thấy bản ghi dở.
- Quan sát ở dòng cuối của bảng: direct reader giữ đường dẫn cố định tới `v2-*.metadata.json`, nên sau khi catalog commit nó vẫn thấy 8 dòng. Đọc theo path cho ra **ảnh chụp cố định**; muốn thấy bản mới nhất phải hỏi catalog.
- Giới hạn: catalog ở đây là file `catalog.json` + khóa file cục bộ. Production dùng REST catalog / Hive Metastore / Glue / Nessie với cơ chế CAS phía server. `extra_chunk` (`CHUNK-EXTRA-05A`) là chunk tự tạo cho bài tập, không thuộc corpus.

### M3 — Delete-But-Still-There

**Code:** `run_delete_but_still_there_drill` (TODO 4) trong [`lab/src/template.py`](../../lab/src/template.py).

**Lệnh kiểm tra và kết quả:**

```bash
python lab/tools/check_frozen.py          # FROZEN OK: 17/17 protected files match.
python lab/tools/test_lab.py lab/tests/autograder -k m3 -v
# test_m3_logical_delete_hides_from_latest_but_keeps_prior_snapshot_and_file PASSED
# test_m3_expire_snapshots_and_orphan_cleanup_physically_purge_recalled_file PASSED
# 2 passed, 8 deselected
```

**Bằng chứng:**
- Log pytest: [`lab/results/pytest-m3.txt`](../../lab/results/pytest-m3.txt)
- Giá trị trả về và trạng thái sau từng pha: [`lab/results/m3-observed.txt`](../../lab/results/m3-observed.txt)
- Commit: 4c7a930b93298e4fa920b1fbb7a19097bae56e2e

**Hành vi quan sát được** (tên file `part-*.jsonl` là ngẫu nhiên, khác nhau giữa các lần chạy):

| Pha | Snapshot trong metadata | Đọc `CHUNK-RECALL-01` | File thu hồi trên đĩa |
|---|---|---|---|
| Trước khi xóa | `[1001, 1002]`, current 1002 (1002 = append chunk thu hồi) | có | còn |
| 1. `logical_delete(["CHUNK-RECALL-01"])` | `[1001, 1002, 1003]`, current 1003 | latest: **không**; `read_rows(snapshot_id=1002)`: **có** | **còn** |
| 2. `expire_snapshots(keep_last=1)` → trả về `[1001, 1002]` | `[1003]` | `read_rows(snapshot_id=1002)` → `KeyError` | **vẫn còn** |
| 3. `remove_orphan_files()` → trả về `['data/part-….jsonl']` | `[1003]` | — | **đã xóa** |

Giá trị hàm trả về: `present_in_latest=False`, `present_in_prior_snapshot=True`, `physical_file_exists_after_delete=True`, `prior_snapshot_readable_after_expire=False`, `physical_file_exists_after_expire_before_orphan=True`, `physical_file_exists_after_orphan_cleanup=False`, `removed_orphan_files` có 1 file.

**Giải thích:**
- Xóa logic chỉ tạo snapshot mới (1003) không còn tham chiếu tới chunk. File dữ liệu bất biến nên không bị sửa hay xóa; snapshot 1002 vẫn trỏ tới nó, vì vậy time travel về 1002 vẫn đọc được chunk thu hồi. Với yêu cầu "xóa thật" (thu hồi chính sách, quyền riêng tư), dừng ở bước này là **chưa đủ**.
- `expire_snapshots` chỉ sửa metadata: bỏ 1001, 1002 khỏi danh sách snapshot nên API qua catalog không đọc lại được nữa. Nhưng file vật lý vẫn nằm trong `data/`, ai đọc thẳng file vẫn thấy dữ liệu.
- `remove_orphan_files` quét `data/` (và `puffin/`), tìm file không còn snapshot nào tham chiếu, rồi xóa. Chỉ sau bước này chunk thu hồi mới biến mất khỏi đĩa. Thứ tự bắt buộc: expire trước rồi mới dọn orphan, vì khi snapshot cũ còn sống thì file vẫn đang được tham chiếu, không phải orphan.
- Quan sát thêm: chunk thu hồi được append riêng nên nằm một mình trong một file. Vì vậy ở bảng v2 engine bỏ cả manifest của file đó, không cần ghi position delete; thư mục `data/` không có thêm file nào ở pha 1.
- Đánh đổi: `keep_last=1` làm mất toàn bộ lịch sử time travel, kể cả snapshot mà run manifest ở M1 có thể đang ghim. Production thường expire theo thời gian (vd. giữ 7 ngày) và cần quy trình riêng cho yêu cầu xóa bắt buộc.
- Giới hạn: engine mô phỏng bằng JSON/JSONL; `remove_orphan_files` ở đây xóa ngay. Iceberg thật có `older_than` để tránh xóa nhầm file của một lượt ghi đang chạy dở.

### M4 — Hash-Keyed Incremental Re-Embed

**Code:** `reembed_incremental` (TODO 5) trong [`lab/src/template.py`](../../lab/src/template.py); `run_hash_keyed_reembed_drill` có sẵn, gọi hàm này 3 lần.

**Lệnh kiểm tra và kết quả:**

```bash
python lab/tools/check_frozen.py          # FROZEN OK: 17/17 protected files match.
python lab/tools/test_lab.py lab/tests/autograder -k m4 -v
# test_m4_incremental_reembed_only_embeds_changed_content_hashes PASSED
# test_m4_vector_coexistence_preserves_old_and_new_mrl_dimensions PASSED
# 2 passed, 8 deselected
```

**Bằng chứng:**
- Log pytest: [`lab/results/pytest-m4.txt`](../../lab/results/pytest-m4.txt)
- Số lần gọi, chunk được embed và số hàng sau từng bước: [`lab/results/m4-observed.txt`](../../lab/results/m4-observed.txt)
- Commit: b967b99b17e374dcff73cfdf45cb3c791bafd029

**Hành vi quan sát được:**

| Bước | Số lần gọi `embed` | Chunk được embed | Số hàng vector (theo dimension) |
|---|---|---|---|
| 1. Corpus v1, 64d, kho rỗng | 8 | cả 8 chunk | 8 → `{64: 8}` |
| 2. Corpus v2, 64d | **2** | chỉ `CHUNK-COD-01A`, `CHUNK-COD-01B` (2 chunk đổi text) | 10 → `{64: 10}` |
| 3. Corpus v2, 128d (cutover MRL) | 8 | cả 8 chunk | 18 → `{64: 10, 128: 8}` |

`CHUNK-COD-01A` cuối cùng có 3 hàng: hash cũ `0c8eea13…`/64d, hash mới `1c44ea8e…`/64d và hash mới `1c44ea8e…`/128d.

**Giải thích:**
- Khóa để quyết định có embed hay không là `(chunk_hash, model_id, dimension)`, không phải `chunk_id`. `chunk_hash` là SHA-256 của text, nên 6 chunk không đổi nội dung ở v2 có hash trùng v1 và được bỏ qua; chỉ 2 chunk COD đổi phí 1.5% → 2.0% mới bị gọi embed. Nếu khóa theo `chunk_id`, sẽ không phát hiện được text đã đổi (bỏ sót) hoặc phải embed lại tất cả (lãng phí).
- Khi đổi dimension 64 → 128, khóa đổi nên mọi chunk đều phải embed lại (8 lần gọi), dù nội dung không đổi. Đổi `model_id` cũng vậy. Vector khác model/dimension không so sánh được với nhau.
- Hàm giữ nguyên mọi hàng cũ và chỉ thêm hàng mới, nên 64d và 128d cùng tồn tại. Trong lúc cutover, index 64d vẫn phục vụ truy vấn; khi 128d sẵn sàng mới chuyển `index_version` (xem run manifest ở M1). Muốn quay lại 64d cũng không phải embed lại.
- Các hàng 64d của hash cũ (`0c8eea13…`, nội dung 1.5%) vẫn còn trong kết quả. Hàm không tự dọn: dọn vector cũ là một bước riêng, cùng ý với M3 (xóa logic khác xóa vật lý).
- Trong hàm có `seen.add(key)` sau khi embed để hai chunk trùng nội dung trong cùng lô chỉ gọi embed một lần. Corpus lab không có trường hợp này; đây là phòng hờ.
- Giới hạn: `DeterministicMrlEmbedder` sinh vector từ hash của token, không chạy model Qwen thật và không mang nghĩa ngữ nghĩa. Vector 128d ở đây là phần đầu của một vector 1024d rồi chuẩn hóa, mô phỏng cách MRL cho phép cắt bớt số chiều.

### M5 — Partition Pruning

**Code:** `run_partition_pruning_drill` (TODO 6) trong [`lab/src/template.py`](../../lab/src/template.py).

**Lệnh kiểm tra và kết quả:**

```bash
python lab/tools/check_frozen.py          # FROZEN OK: 17/17 protected files match.
python lab/tools/test_lab.py lab/tests/autograder -k m5 -v
# test_m5_partition_pruning_skips_non_matching_depot_and_region_files PASSED
# 1 passed, 9 deselected
python lab/tools/test_lab.py lab/tests/autograder -m "not stretch" -q
# 8 passed, 2 deselected   (toàn bộ test core M1–M5)
```

**Bằng chứng:**
- Log pytest: [`lab/results/pytest-m5.txt`](../../lab/results/pytest-m5.txt)
- Plan pruning và partition summary của từng file: [`lab/results/m5-observed.txt`](../../lab/results/m5-observed.txt)
- Commit: e8fd7dc694f0cb03f55d90071229288ca5e7076f

**Hành vi quan sát được:** truy vấn `explain_pruning(region_prefix="HN", depot_id="HN-CG")`; `bucket(4, "HN-CG") = 1`, `truncate(2, "HN") = "HN"`.

| File (mỗi document 1 file) | depot / region | Partition trong manifest | Quyết định |
|---|---|---|---|
| POL-COD-01 | HN-CG / HN-NORTH | bucket `[1]`, prefix `["HN"]` | **SCAN** |
| POL-CUS-02 | HN-DD / HN-CENTRAL | bucket `[0]`, prefix `["HN"]` | PRUNE (bucket không khớp) |
| POL-SUP-03 | SG-Q1 / SG-SOUTH | bucket `[0]`, prefix `["SG"]` | PRUNE (bucket + prefix không khớp) |
| POL-SLA-04 | DN-HC / DN-CENTRAL | bucket `[3]`, prefix `["DN"]` | PRUNE (bucket + prefix không khớp) |

Kết quả: `total_files=4`, `files_scanned=1`, `files_pruned=3`, `matched_chunk_ids=["CHUNK-COD-01A", "CHUNK-COD-01B"]`.

**Giải thích:**
- Lúc append, engine tính partition cho các dòng của file (bucket của `depot_id`, 2 ký tự đầu của `region`) và ghi tóm tắt đó vào manifest. Lúc truy vấn, planner chỉ đọc manifest để so điều kiện, file nào chắc chắn không chứa dòng khớp thì bỏ qua, không mở file. Ở đây chỉ mở 1/4 file.
- Phải append mỗi document thành một file riêng thì pruning mới có tác dụng. Nếu dồn 8 chunk vào một file, partition summary của file đó gồm mọi bucket và mọi prefix, nên không file nào bị loại (`files_pruned = 0`).
- `POL-CUS-02` cùng vùng "HN" nhưng bị loại nhờ bucket (0 ≠ 1). Nếu chỉ partition theo `truncate(region)` thì file này vẫn phải đọc. Hai điều kiện kết hợp lọc chặt hơn từng điều kiện riêng.
- Bucket là hash, nên các depot khác nhau có thể rơi vào cùng bucket (`HN-DD` và `SG-Q1` đều bucket 0). Vì vậy pruning chỉ loại được file "chắc chắn không khớp"; với file được scan, engine vẫn lọc lại từng dòng theo `depot_id` và `region`.
- Đánh đổi: bucket(4) giới hạn số partition (tránh quá nhiều file nhỏ) nhưng gây va chạm; truncate(2) gom theo vùng lớn nhưng không phân biệt `HN-NORTH` với `HN-CENTRAL`.
- Giới hạn: engine mô phỏng, partition summary là danh sách bucket/prefix trong manifest JSON. Iceberg thật lưu partition tuple và thống kê min/max cột trong manifest Avro, và còn có data skipping trong file Parquet.

### Stretch S1: v2→v3 (tùy chọn, +5)

Đã làm S1 (điểm +5 tính riêng ngoài 100 điểm core).

**Code:** `run_v2_to_v3_upgrade_drill` (TODO 7) trong [`lab/src/template.py`](../../lab/src/template.py).

**Lệnh kiểm tra và kết quả:**

```bash
python lab/tools/check_frozen.py          # FROZEN OK: 17/17 protected files match.
python lab/tools/test_lab.py lab/tests/autograder -m stretch -v
# test_s1_iceberg_v2_to_v3_upgrade_creates_puffin_dv_and_preserves_time_travel PASSED
# test_s1_v2_and_v3_time_travel_diff_matches_deleted_chunk PASSED
# 2 passed, 8 deselected
python lab/tools/test_lab.py lab/tests/autograder -v
# 10 passed   (5 milestone core + stretch)
```

**Bằng chứng:**
- Log pytest stretch: [`lab/results/pytest-s1.txt`](../../lab/results/pytest-s1.txt); log toàn bộ 10 test: [`lab/results/pytest-all.txt`](../../lab/results/pytest-all.txt)
- Snapshot, file trên đĩa, nội dung DV, `_row_id`: [`lab/results/s1-observed.txt`](../../lab/results/s1-observed.txt)
- Commit: 70043822b1e1885ddef5d74144b714ffc0dc0fa6

**Hành vi quan sát được:**

| Bước | Kết quả |
|---|---|
| Tạo bảng `format_version=2`, append 8 chunk | snapshot 1001 (`format-version=2`); engine gán `_row_id` 1…8 |
| `upgrade_to_v3()` | metadata `format-version=3`; không tạo snapshot mới, không viết lại data file |
| `logical_delete(["CHUNK-COD-01A"])` | snapshot 1002 (`format-version=3`); tạo `puffin/dv-*.json` với `deleted_row_ids: [1]`, trỏ tới data file duy nhất |
| `read_rows(snapshot_id=1001)` / `read_rows(snapshot_id=1002)` | 8 dòng / 7 dòng; chênh lệch đúng `CHUNK-COD-01A` |
| Thư mục `data/` sau delete | vẫn 1 file `part-*.jsonl` với đủ 8 dòng, không có file position delete |

Giá trị trả về: `format_version_after_upgrade=3`, `v2_snapshot_count=8`, `v3_snapshot_count=7`, `puffin_dv_created=True`, `row_ids_present=True`. Hàm trả thêm `snap_v2`, `snap_v3`, `removed_chunk_ids`, `dv_deleted_row_ids` để đối chiếu.

**Giải thích:**
- So với M3 (bảng v2): ở v2, khi chunk bị xóa nằm chung file với chunk khác, engine ghi **position delete** (đường dẫn file + vị trí dòng). Ở v3, engine ghi **deletion vector**: một sidecar gắn với đúng một data file, liệt kê `_row_id` bị xóa. Cả hai đều không sửa data file (merge-on-read); lúc đọc, engine bỏ các dòng có trong DV.
- `_row_id` là định danh ổn định của dòng (row lineage), không phụ thuộc vị trí trong file. Engine gán từ lúc append ở v2, nên sau khi nâng v3 DV dùng được ngay mà không phải viết lại dữ liệu.
- Nâng format chỉ là một commit metadata. Snapshot 1001 vẫn ghi `format-version=2` và vẫn đọc được 8 dòng, nên time travel chạy qua cả hai format. Một run manifest cũ ghim 1001 (như M1) vẫn tái lập được.
- Chọn xóa `CHUNK-COD-01A` (phí COD 1.5% cũ) vì cả 8 chunk nằm chung một file. Đây là trường hợp xóa một phần file, nơi DV khác với việc bỏ cả manifest như ở M3.
- Giới hạn: Puffin thật là file nhị phân chứa roaring bitmap theo vị trí dòng; ở đây chỉ là JSON liệt kê `_row_id`. DV vẫn chỉ là xóa logic: muốn xóa vật lý vẫn phải expire snapshot rồi dọn orphan như M3, và dữ liệu còn trong data file cho tới khi file được viết lại (compaction).

## 4. Quyết định kỹ thuật

**Quyết định:** ở M4, khóa để bỏ qua embed là `(chunk_hash, model_id, dimension)` thay vì `chunk_id`.

- **Đầu vào:** danh sách chunk (có `chunk_hash` = SHA-256 của text đã `strip()`), danh sách vector đã có, `model_id`, `dimension`.
- **Đầu ra:** toàn bộ vector cũ cộng vector mới cho những khóa chưa có. Kết quả đo: 8 → 2 → 8 lần gọi embed, tổng 18 hàng.
- **Phương án so sánh:**
  - Khóa theo `chunk_id`: v2 sửa text của `CHUNK-COD-01A/B` nhưng `chunk_id` không đổi, nên sẽ bỏ sót, index vẫn trả phí 1.5%.
  - Embed lại tất cả mỗi lần: luôn đúng nhưng tốn 8 lần gọi thay vì 2, và với corpus lớn chi phí tăng theo toàn bộ dữ liệu chứ không theo phần thay đổi.
- **Đánh đổi:**
  - Kho vector phình ra vì giữ hàng cũ: 18 hàng cho 8 chunk. Cần bước dọn vector của hash/dimension đã ngừng dùng, sau khi index mới ổn định.
  - Hash nhạy với mọi thay đổi text (kể cả sửa chính tả) nên có thể embed lại những thay đổi không đáng kể.
  - Đổi `chunker_version` hay `parser_version` mà text không đổi sẽ không kích hoạt embed lại. Nếu muốn, phải đưa các trường đó vào khóa.
- **Production và mô phỏng:**
  - Production lưu vector trong một bảng Iceberg/vector store, khóa tương tự, ghi bằng `MERGE INTO`, và gọi model embedding thật (tốn tiền/GPU nên tiết kiệm lần gọi rất có giá trị).
  - Lab dùng list trong bộ nhớ và `DeterministicMrlEmbedder` (vector từ hash của token). Số lần gọi đo được là thật, nhưng chất lượng ngữ nghĩa của vector thì không.

## 5. Khó khăn và cách xử lý

1. **`UnicodeEncodeError` khi lưu bằng chứng M3.**
   - Tái hiện: chạy script quan sát (in nhãn tiếng Việt) bằng `python -I script.py > lab/results/m3-observed.txt` trên Windows. Khi stdout bị chuyển hướng ra file, Python dùng code page `cp1252`, nên lỗi `'charmap' codec can't encode characters`. Đặt `PYTHONIOENCODING=utf-8` cũng không có tác dụng vì cờ `-I` bỏ qua mọi biến môi trường `PYTHON*`.
   - Sửa: thêm `sys.stdout.reconfigure(encoding="utf-8")` ở đầu script.
   - Kiểm tra lại: chạy lại, exit code 0, file `m3-observed.txt` đọc được tiếng Việt. Áp dụng luôn cho script M4, M5, S1.
2. **`ValueError: Table already exists` khi chạy lại với warehouse cố định.**
   - Tái hiện: gọi `run_time_travel_proof(Path("warehouse/m1"))` hai lần. Lần hai `create_table` báo lỗi vì `catalog.json` đã có bảng `logix.policy_chunks`.
   - Xử lý: giữ mặc định là thư mục tạm mới cho mỗi lần chạy (`tempfile.mkdtemp`); test của autograder cũng dùng `tmp_path` riêng. Khi muốn mở warehouse ra xem thì truyền `warehouse/...` (đã có trong `.gitignore`) và xóa thư mục trước mỗi lần chạy.
3. **Commit M1 thiếu file báo cáo.**
   - Commit `d039c21` chỉ có code và `lab/results`, còn `report/individual/...md` chưa được `git add`.
   - Sửa: đưa báo cáo vào commit M2 (`e3dcfec`). Từ đó kiểm tra `git status` trước mỗi commit; `notes/` cố ý không commit.
4. **Nhãn sai trong bằng chứng M5.**
   - Bản đầu của script quan sát chỉ in một lý do PRUNE, nên `POL-SUP-03` và `POL-SLA-04` bị ghi là "bucket không khớp", trong khi cả bucket lẫn prefix đều không khớp.
   - Sửa: in mọi điều kiện không khớp và chạy lại để ghi đè `m5-observed.txt`.
   - Kiểm tra lại: đối chiếu với partition summary in cùng dòng.

## 6. Tự đánh giá và sử dụng AI

Đối chiếu từng CP với docs/RUBRIC.md, nêu phần chưa đạt. Ghi công cụ AI, mục đích sử dụng và việc bạn đã tự kiểm chứng.

**Sử dụng AI (ghi nhận cho M1):** Dùng Claude Code (Claude Opus 5.5) để giải thích khái niệm lakehouse (file `notes/lab19_giai_thich_truc_quan.html`), viết code TODO 1–2 của M1, chạy test và soạn nháp mục M1 của báo cáo.

**Sử dụng AI (ghi nhận cho M2):** Dùng Claude Code (Claude Opus 5.5) viết code TODO 3, chạy test M2, ghi lại các giá trị quan sát và soạn nháp mục M2 của báo cáo.

**Sử dụng AI (ghi nhận cho M3):** Dùng Claude Code (Claude Opus 5.5) viết code TODO 4, chạy test M3, viết script quan sát trạng thái snapshot/file sau từng pha (kết quả trong `lab/results/m3-observed.txt`).

**Sử dụng AI (ghi nhận cho M4):** Dùng Claude Code (Claude Opus 5.5) viết code TODO 5, chạy test M4, viết script ghi số lần gọi embed và chunk được embed ở từng bước (kết quả trong `lab/results/m4-observed.txt`), soạn nháp mục M4 của báo cáo.

**Sử dụng AI (ghi nhận cho M5):** Dùng Claude Code (Claude Opus 5.5) viết code TODO 6, chạy test M5 và toàn bộ test core, viết script in partition summary và quyết định SCAN/PRUNE của từng file (kết quả trong `lab/results/m5-observed.txt`), soạn nháp mục M5 của báo cáo.

**Sử dụng AI (ghi nhận cho S1 và mục 1, 4, 5):** Dùng Claude Code (Claude Opus 5.5) viết code TODO 7, chạy test stretch và toàn bộ 10 test, viết script quan sát snapshot/DV/`_row_id` (kết quả trong `lab/results/s1-observed.txt`); điền phiên bản Python/dependency từ `.venv`.

## 7. Tài liệu tham khảo

Liệt kê nguồn và phần tham khảo, hoặc ghi không dùng nguồn ngoài.
