"""LAB 19 Starter Template — Day 19: Lakehouse & AI Data Management (LogiX-VN Zero-Key Edition).

Complete the 7 numbered TODO functions across the 5 Core Milestones + Stretch v2->v3:
- Milestone 1 (Core — Primary Grading Proof): build_run_manifest, run_time_travel_proof
- Milestone 2 (Core): run_direct_vs_catalog_drill
- Milestone 3 (Core — Primary Grading Proof): run_delete_but_still_there_drill
- Milestone 4 (Core — Primary Grading Proof): reembed_incremental, run_hash_keyed_reembed_drill
- Milestone 5 (Core): run_partition_pruning_drill
- Stretch S1 (Integrated Drill): run_v2_to_v3_upgrade_drill

Run smoke test anytime:
    python lab/src/template.py
"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional

from lakehouse_engine import (
    DeterministicMrlEmbedder,
    DirectPathTableReader,
    LocalIcebergCatalog,
    compute_chunk_hash,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


# =============================================================================
# MILESTONE 1 (Core · 25m — Primary Grading Proof): Time-Travel Proof & Run Manifest
# =============================================================================
def build_run_manifest(
    run_id: str,
    table_name: str,
    snapshot_id: int,
    model_id: str = "Qwen3-Embedding-0.6B-LocalZeroKey",
    dimension: int = 64,
    prompt_version: str = "ops-assistant-v2.3",
    index_version: str = "cosine-mrl64-v1",
) -> Dict[str, Any]:
    """TODO 1: Construct the reproducibility contract JSON object pinning
    snapshot_id alongside model_id, dimension, prompt_version, and index_version.
    """
    # "Biên lai" của một lượt chạy: snapshot cho biết DỮ LIỆU nào, các trường còn lại
    # cho biết MODEL / PROMPT / INDEX nào đã dùng. Ép kiểu int để JSON ghi ra là số.
    return {
        "run_id": str(run_id),
        "table": str(table_name),
        "snapshot_id": int(snapshot_id),
        "model_id": str(model_id),
        "dimension": int(dimension),
        "prompt_version": str(prompt_version),
        "index_version": str(index_version),
    }


def _load_chunks_with_hash(file_name: str) -> List[Dict[str, Any]]:
    """Đọc một file corpus trong raw-data và gắn chunk_hash (hash nội dung) cho từng chunk."""
    rows = json.loads((RAW_DATA_DIR / file_name).read_text(encoding="utf-8"))
    for r in rows:
        r["chunk_hash"] = compute_chunk_hash(r["text"])
    return rows


def _text_of(rows: List[Dict[str, Any]], chunk_id: str) -> str:
    """Lấy text của chunk có chunk_id cho trước (chuỗi rỗng nếu không có)."""
    return next((str(r["text"]) for r in rows if r.get("chunk_id") == chunk_id), "")


def run_time_travel_proof(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """TODO 2: Reconstruct the exact historical index input of an older agent answer
    using `run_manifest.json` after the policy corpus has been updated to v2.

    Steps:
        1. Create LocalIcebergCatalog(base_dir) and table 'logix.policy_chunks'.
        2. Load `raw-data/logix_corpus_v1.json` (attach chunk_hash to each chunk) and append -> snap_v1.
        3. Build & write `run_manifest.json` inside `base_dir` pinning `snap_v1`.
        4. Load `raw-data/logix_corpus_v2_update.json` (POL-COD-01 updated 1.5% -> 2.0%),
           commit via `table.replace_rows_by_key(...)` -> snap_v2.
        5. Reload `run_manifest.json` from disk and Time-Travel read `table.read_rows(snapshot_id=manifest['snapshot_id'])`.
        6. Also read latest rows `table.read_rows()` and confirm `table.current_snapshot_id == snap_v2`
           (proving Time Travel read does NOT rollback the table!).

    Expected return keys:
        - manifest_path: str
        - snap_v1: int
        - snap_v2: int
        - current_snapshot_after_time_travel: int
        - historical_cod_text: str   (text of CHUNK-COD-01A at snap_v1 — must contain '1.5%')
        - latest_cod_text: str       (text of CHUNK-COD-01A at snap_v2 — must contain '2.0%')
        - historical_chunk_hashes: List[str]
        - read_did_not_rollback: bool
    """
    base_dir = Path(warehouse_dir) if warehouse_dir is not None else Path(tempfile.mkdtemp(prefix="lab19_m1_"))

    # 1. Tạo catalog (con trỏ "HEAD") và bảng qua catalog.
    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table("logix.policy_chunks", format_version=2)

    # 2. Nạp corpus v1 (COD 1.5%) -> snapshot v1.
    v1_rows = _load_chunks_with_hash("logix_corpus_v1.json")
    snap_v1, _ = table.append_rows(v1_rows)

    # 3. Ghim snap_v1 vào run_manifest.json trên đĩa (biên lai của lượt chạy "hôm qua").
    manifest = build_run_manifest("run-20261202-1610-001", "logix.policy_chunks", snap_v1)
    manifest_path = base_dir / "run_manifest.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

    # 4. Cập nhật v2 (COD 2.0%): thay các chunk trùng chunk_id -> snapshot v2 mới.
    v2_rows = _load_chunks_with_hash("logix_corpus_v2_update.json")
    snap_v2 = table.replace_rows_by_key(v2_rows, key_field="chunk_id")

    # 5. Time travel: đọc LẠI manifest từ đĩa (không dùng biến trong RAM) rồi đọc snapshot đã ghim.
    loaded_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    historical_rows = table.read_rows(snapshot_id=int(loaded_manifest["snapshot_id"]))
    latest_rows = table.read_rows()

    # 6. Đọc snapshot cũ KHÔNG phải rollback: con trỏ hiện tại vẫn phải là snap_v2.
    current_after = table.current_snapshot_id

    return {
        "manifest_path": str(manifest_path),
        "snap_v1": int(snap_v1),
        "snap_v2": int(snap_v2),
        "current_snapshot_after_time_travel": int(current_after),
        "historical_cod_text": _text_of(historical_rows, "CHUNK-COD-01A"),
        "latest_cod_text": _text_of(latest_rows, "CHUNK-COD-01A"),
        "historical_chunk_hashes": [str(r["chunk_hash"]) for r in historical_rows],
        "read_did_not_rollback": current_after == snap_v2,
    }


# =============================================================================
# MILESTONE 2 (Core · 15m): Direct Path (Read-Only) vs. Catalog Read/Write
# =============================================================================
def run_direct_vs_catalog_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """TODO 3: Contrast reading directly by file path (read-only) vs. reading & writing
    atomically through LocalIcebergCatalog.

    Expected return keys:
        - direct_read_count: int
        - direct_write_blocked: bool
        - catalog_count_after_write: int
        - catalog_snapshot_advanced: bool
    """
    base_dir = Path(warehouse_dir) if warehouse_dir is not None else Path(tempfile.mkdtemp(prefix="lab19_m2_"))

    # 1. Tạo bảng qua catalog và nạp 8 chunk v1 -> snap_before.
    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table("logix.policy_chunks", format_version=2)
    snap_before, _ = table.append_rows(_load_chunks_with_hash("logix_corpus_v1.json"))

    # 2. Đọc trực tiếp theo đường dẫn file metadata (giống DuckDB iceberg_scan(path)).
    #    Không đi qua catalog -> chỉ được ĐỌC.
    direct_reader = DirectPathTableReader(table.metadata_path)
    direct_rows = direct_reader.read_rows()

    direct_write_blocked = False
    try:
        direct_reader.write_rows([{"chunk_id": "X", "text": "fail"}])
    except PermissionError:
        # Ghi thẳng vào file thì catalog không biết có phiên bản mới -> bị chặn.
        direct_write_blocked = True

    # 3. Mở lại bảng THEO TÊN qua catalog rồi ghi thêm 1 chunk.
    #    Engine ghi metadata mới rồi compare-and-swap con trỏ trong catalog.json.
    cat_table = catalog.load_table("logix.policy_chunks")
    extra_text = "Chinh sach bo sung LogiX-VN: Buu cuc Hoang Mai mo cua tu 7h den 21h moi ngay."
    extra_chunk = {
        "doc_id": "POL-EXTRA-05",
        "doc_version": 1,
        "team": "dispatch",
        "depot_id": "HN-HM",
        "region": "HN-SOUTH",
        "parser_version": "md-parser-1.0",
        "chunker_version": "fixed-512-v1",
        "chunk_id": "CHUNK-EXTRA-05A",
        "text": extra_text,
        "chunk_hash": compute_chunk_hash(extra_text),
    }
    snap_after, _ = cat_table.append_rows([extra_chunk])
    after_rows = cat_table.read_rows()

    return {
        "direct_read_count": len(direct_rows),
        "direct_write_blocked": direct_write_blocked,
        "catalog_count_after_write": len(after_rows),
        "catalog_snapshot_advanced": snap_after > snap_before,
    }


# =============================================================================
# MILESTONE 3 (Core · 20m — Primary Grading Proof): Delete-But-Still-There
# =============================================================================
def run_delete_but_still_there_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """TODO 4: Prove that logical DELETE only hides a recalled chunk from the latest snapshot
    while keeping it readable in prior snapshots and physically on disk until BOTH
    `expire_snapshots(keep_last=1)` AND `remove_orphan_files()` run.

    Steps:
        1. Create table 'logix.policy_chunks', append `logix_corpus_v1.json`.
        2. Append `logix_recalled_chunk.json` (`CHUNK-RECALL-01`) in its own commit -> `(snap_before_delete, recall_file)`.
        3. Call `table.logical_delete(['CHUNK-RECALL-01'])` -> `snap_after_delete`.
        4. Verify:
           - `present_in_latest` is False
           - `present_in_prior_snapshot` is True (via Time Travel on `snap_before_delete`)
           - `physical_file_exists_after_delete` is True (`recall_file.exists()`)
        5. Call `table.expire_snapshots(keep_last=1)` -> check reading `snap_before_delete` raises KeyError
           (`prior_snapshot_readable_after_expire == False`), and verify `recall_file.exists()` is STILL True!
        6. Call `table.remove_orphan_files()` -> verify `physical_file_exists_after_orphan_cleanup == False`.
    """
    base_dir = Path(warehouse_dir) if warehouse_dir is not None else Path(tempfile.mkdtemp(prefix="lab19_m3_"))
    recall_id = "CHUNK-RECALL-01"

    def _has_recall(rows: List[Dict[str, Any]]) -> bool:
        return any(r.get("chunk_id") == recall_id for r in rows)

    # 1. Tạo bảng, nạp 8 chunk v1.
    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table("logix.policy_chunks", format_version=2)
    table.append_rows(_load_chunks_with_hash("logix_corpus_v1.json"))

    # 2. Nạp chunk thu hồi trong MỘT COMMIT RIÊNG để nó nằm trong một data file riêng
    #    (recall_file) -> quan sát được file đó tồn tại hay không trên đĩa.
    snap_before_delete, recall_file = table.append_rows(_load_chunks_with_hash("logix_recalled_chunk.json"))

    # 3. Pha 1 — xóa LOGIC: tạo snapshot mới không còn thấy chunk thu hồi.
    table.logical_delete([recall_id])
    present_in_latest = _has_recall(table.read_rows())
    present_in_prior_snapshot = _has_recall(table.read_rows(snapshot_id=snap_before_delete))  # time travel
    physical_file_exists_after_delete = recall_file.exists()

    # 4. Pha 2 — expire: xóa các snapshot cũ khỏi metadata, chỉ giữ snapshot mới nhất.
    #    Snapshot cũ không đọc được nữa, NHƯNG file vật lý vẫn còn trên đĩa.
    table.expire_snapshots(keep_last=1)
    try:
        table.read_rows(snapshot_id=snap_before_delete)
        prior_snapshot_readable_after_expire = True
    except KeyError:
        prior_snapshot_readable_after_expire = False
    physical_file_exists_after_expire_before_orphan = recall_file.exists()

    # 5. Pha 3 — dọn file mồ côi: file không còn snapshot sống nào trỏ tới bị xóa khỏi đĩa.
    removed_orphans = table.remove_orphan_files()
    physical_file_exists_after_orphan_cleanup = recall_file.exists()

    return {
        "present_in_latest": present_in_latest,
        "present_in_prior_snapshot": present_in_prior_snapshot,
        "physical_file_exists_after_delete": physical_file_exists_after_delete,
        "prior_snapshot_readable_after_expire": prior_snapshot_readable_after_expire,
        "physical_file_exists_after_expire_before_orphan": physical_file_exists_after_expire_before_orphan,
        "physical_file_exists_after_orphan_cleanup": physical_file_exists_after_orphan_cleanup,
        "removed_orphan_files": list(removed_orphans),
    }


# =============================================================================
# MILESTONE 4 (Core · 25m — Primary Grading Proof): Hash-Keyed Incremental Re-Embed
# =============================================================================
def reembed_incremental(
    chunks: List[Dict[str, Any]],
    existing_embeddings: List[Dict[str, Any]],
    embedder: DeterministicMrlEmbedder,
    model_id: str,
    dimension: int,
) -> List[Dict[str, Any]]:
    """TODO 5: Incrementally embed ONLY chunks whose composite key
    `(chunk_hash, model_id, dimension)` does not yet exist in `existing_embeddings`.

    CRITICAL: Preserve ALL prior rows in `existing_embeddings` so old and new vectors
    coexist on separate rows during model/dimension cutover!
    """
    # Khóa tổng hợp: cùng nội dung (chunk_hash) + cùng model + cùng số chiều => đã có vector, bỏ qua.
    # Chỉ đổi 1 trong 3 thành phần (sửa text, đổi model, đổi dimension) là phải embed lại.
    seen = {
        (r["chunk_hash"], r["model_id"], int(r["dimension"]))
        for r in existing_embeddings
    }

    # Giữ NGUYÊN mọi dòng cũ (vector 64d cũ vẫn phục vụ trong lúc cutover sang 128d).
    result: List[Dict[str, Any]] = [dict(r) for r in existing_embeddings]
    for chunk in chunks:
        key = (chunk["chunk_hash"], model_id, int(dimension))
        if key in seen:
            continue  # nội dung chưa đổi → không gọi embedder
        result.append(
            {
                "chunk_id": chunk["chunk_id"],
                "chunk_hash": chunk["chunk_hash"],
                "model_id": model_id,
                "dimension": int(dimension),
                "vector": embedder.embed(chunk["text"], dimension=dimension),
            }
        )
        seen.add(key)  # tránh embed 2 lần nếu trong cùng lô có 2 chunk trùng nội dung
    return result


def run_hash_keyed_reembed_drill() -> Dict[str, Any]:
    """Run incremental re-embedding on v1 (8 chunks) -> v2 (2 changed chunks) -> MRL dim cutover (64 -> 128).

    Expected return keys:
        - initial_embed_calls: int          (should be 8)
        - incremental_embed_calls: int      (should be 2 — ONLY changed chunks!)
        - cutover_dim128_calls: int         (should be 8)
        - total_embedding_rows: int         (8 initial + 2 changed at dim64 + 8 at dim128 = 18)
        - has_both_dim64_and_dim128: bool   (True — vector coexistence!)
    """
    embedder = DeterministicMrlEmbedder()
    v1_chunks = json.loads((RAW_DATA_DIR / "logix_corpus_v1.json").read_text(encoding="utf-8"))
    v2_chunks = json.loads((RAW_DATA_DIR / "logix_corpus_v2_update.json").read_text(encoding="utf-8"))
    for c in v1_chunks:
        c["chunk_hash"] = compute_chunk_hash(c["text"])
    for c in v2_chunks:
        c["chunk_hash"] = compute_chunk_hash(c["text"])

    embedder.reset_counter()
    embs_v1 = reembed_incremental(v1_chunks, [], embedder, embedder.model_id, dimension=64)
    initial_calls = embedder.call_count

    embedder.reset_counter()
    embs_v2 = reembed_incremental(v2_chunks, embs_v1, embedder, embedder.model_id, dimension=64)
    incremental_calls = embedder.call_count

    embedder.reset_counter()
    embs_cutover = reembed_incremental(v2_chunks, embs_v2, embedder, embedder.model_id, dimension=128)
    cutover_calls = embedder.call_count

    dims_present = {int(r["dimension"]) for r in embs_cutover}
    return {
        "initial_embed_calls": initial_calls,
        "incremental_embed_calls": incremental_calls,
        "cutover_dim128_calls": cutover_calls,
        "total_embedding_rows": len(embs_cutover),
        "has_both_dim64_and_dim128": (64 in dims_present and 128 in dims_present),
    }


# =============================================================================
# MILESTONE 5 (Core · 10m): Partition Pruning (bucket + truncate)
# =============================================================================
def run_partition_pruning_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """TODO 6: Create a partitioned table with `bucket(4, depot_id)` and `truncate(2, region)`,
    append each document's chunks into separate data files by depot/region, and verify
    `explain_pruning(region_prefix='HN', depot_id='HN-CG')` skips non-matching files (`files_pruned >= 2`).
    """
    base_dir = Path(warehouse_dir) if warehouse_dir is not None else Path(tempfile.mkdtemp(prefix="lab19_m5_"))
    catalog = LocalIcebergCatalog(base_dir)
    # Partition spec: bucket(4, depot_id) + truncate(2, region) — ví dụ "HN-NORTH" -> "HN".
    table = catalog.create_table(
        "logix.policy_chunks",
        format_version=2,
        partition_spec={"depot_buckets": 4, "region_truncate": 2},
    )

    # Mỗi document (cùng depot/region) được append thành 1 data file riêng.
    # Khi append, engine ghi vào manifest tóm tắt partition của file (bucket nào, prefix nào),
    # nhờ đó lúc truy vấn có thể bỏ qua file mà KHÔNG cần mở file.
    chunks_by_doc: Dict[str, List[Dict[str, Any]]] = {}
    for row in _load_chunks_with_hash("logix_corpus_v1.json"):
        chunks_by_doc.setdefault(str(row["doc_id"]), []).append(row)
    for doc_rows in chunks_by_doc.values():
        table.append_rows(doc_rows)

    # Truy vấn depot HN-CG ở vùng HN: chỉ file có bucket(HN-CG) VÀ prefix "HN" mới được đọc.
    plan = table.explain_pruning(region_prefix="HN", depot_id="HN-CG")
    return {
        "total_files": plan["total_files"],
        "files_scanned": plan["files_scanned"],
        "files_pruned": plan["files_pruned"],
        "matched_chunk_ids": sorted(str(r["chunk_id"]) for r in plan["matched_rows"]),
    }


# =============================================================================
# STRETCH S1 (Bonus / Integrated): Iceberg v2 -> v3 Upgrade Drill (Puffin DV + _row_id)
# =============================================================================
def run_v2_to_v3_upgrade_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """TODO 7: Start with a format-version=2 table, commit snap_v2, upgrade to format-version=3,
    perform a logical delete (writing a JSON sidecar simulating a deletion vector) creating snap_v3,
    and verify Time Travel works across BOTH v2 and v3 snapshots.
    """
    base_dir = Path(warehouse_dir) if warehouse_dir is not None else Path(tempfile.mkdtemp(prefix="lab19_s1_"))
    deleted_chunk_id = "CHUNK-COD-01A"  # chunk phí COD 1.5% cũ cần gỡ khỏi bản mới nhất

    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table("logix.policy_chunks", format_version=2)

    # Bước 1 (v2): nạp 8 chunk. Engine gán `_row_id` cho mỗi dòng lúc append (dùng ở bước 3).
    snap_v2, _ = table.append_rows(_load_chunks_with_hash("logix_corpus_v1.json"))

    # Bước 2: nâng format 2 -> 3. Chỉ đổi metadata (format-version, row-lineage), KHÔNG viết lại data file
    # và không tạo snapshot mới; snapshot cũ vẫn giữ nguyên.
    table.upgrade_to_v3()

    # Bước 3 (v3): xóa logic -> engine ghi sidecar puffin/dv-*.json liệt kê `_row_id` bị xóa
    # của từng data file (mô phỏng deletion vector), thay vì position delete như v2.
    snap_v3 = table.logical_delete([deleted_chunk_id])

    # Time travel qua cả hai snapshot (đọc, không rollback).
    rows_v2 = table.read_rows(snapshot_id=snap_v2)
    rows_v3 = table.read_rows(snapshot_id=snap_v3)
    removed_ids = sorted({r["chunk_id"] for r in rows_v2} - {r["chunk_id"] for r in rows_v3})

    dv_files = sorted((table.table_dir / "puffin").glob("dv-*.json"))
    dv_docs = [json.loads(p.read_text(encoding="utf-8")) for p in dv_files]
    puffin_dv_created = any(d.get("format") == "iceberg-v3-puffin-dv" and d.get("deleted_row_ids") for d in dv_docs)

    return {
        "format_version_after_upgrade": table.format_version,
        "v2_snapshot_count": len(rows_v2),
        "v3_snapshot_count": len(rows_v3),
        "puffin_dv_created": puffin_dv_created,
        "row_ids_present": all("_row_id" in r for r in rows_v2),
        # Thêm để đối chiếu: snapshot nào, chunk nào biến mất, DV trỏ tới row id nào.
        "snap_v2": snap_v2,
        "snap_v3": snap_v3,
        "removed_chunk_ids": removed_ids,
        "dv_deleted_row_ids": [rid for d in dv_docs for rid in d.get("deleted_row_ids", [])],
    }


def main() -> None:
    """Smoke runner so the starter executes cleanly out of the box (Gate G7)."""
    print("=== LAB 19 Smoke Run (Starter Template) ===")
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        m1 = run_time_travel_proof(base / "m1")
        print(f"[M1 Time Travel]        read_did_not_rollback={m1['read_did_not_rollback']}")
        m2 = run_direct_vs_catalog_drill(base / "m2")
        print(f"[M2 Direct vs Catalog]  direct_write_blocked={m2['direct_write_blocked']}")
        m3 = run_delete_but_still_there_drill(base / "m3")
        print(
            f"[M3 Delete-Still-There] exists_after_delete={m3['physical_file_exists_after_delete']} "
            f"| exists_after_purge={m3['physical_file_exists_after_orphan_cleanup']}"
        )
        m4 = run_hash_keyed_reembed_drill()
        print(
            f"[M4 Hash Re-Embed]      initial={m4['initial_embed_calls']} "
            f"| incremental={m4['incremental_embed_calls']}"
        )
        m5 = run_partition_pruning_drill(base / "m5")
        print(f"[M5 Partition Pruning]  files_pruned={m5['files_pruned']}")
        s1 = run_v2_to_v3_upgrade_drill(base / "s1")
        print(f"[S1 Iceberg v2 -> v3]   format_version={s1['format_version_after_upgrade']}")
    print("Starter template ran cleanly without crashing. Now complete TODO 1-7!")


if __name__ == "__main__":
    main()
