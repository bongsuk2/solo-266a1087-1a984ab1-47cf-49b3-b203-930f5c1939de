"""两个“PVC 卷”上的地图数据布局、发布写入、快照拷贝与一致性校验。

卷布局（瓦片卷 TILES_ROOT / 索引卷 INDEX_ROOT 各自是一个独立目录，
在 Compose 中分别挂载到两个命名卷，模拟两块 PVC）：

  <VOL>/current.json                 派生指针（仅供展示/兼容；在线版本取自发布记录）
  <VOL>/versions/<v>/...             不可变的版本数据（发布提交后不再修改）

索引卷 versions/<v>/index.json：版本清单（瓦片路径 / 大小 / sha256）。
瓦片卷 versions/<v>/tiles.json：同一版本的瓦片清单（用于重启时两卷核对）。
瓦片卷 versions/<v>/<z>/<x>/<y>.png：该版本的真实 PNG 瓦片。

发布流程先把两个卷的新版本写进临时目录，读回校验后 rename 为
``versions/<v>``；最后由 engine 写发布记录作为唯一提交点。新版本在提交前
不被 ``current`` 引用，因此写盘期间在线读图仍使用旧版。

快照流程把整个卷复制到 staging 中间副本，再原子 rename 为快照组目录，
因此试读读到的是快照组自己的副本，与在线卷完全隔离。
"""
from __future__ import annotations

import hashlib
import os
import re
import shutil
import struct
import threading
import time
import zlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterator

from . import config

TILE_REL_RE = re.compile(r"^(\d{1,2})/(\d{1,3})/(\d{1,3})\.png$")
VERSION_RE = re.compile(r"^v\d{4,}$")


# --------------------------------------------------------------------------- #
# 字节计量：统计 staging 中间副本当前占用与历史峰值
# --------------------------------------------------------------------------- #
class ByteMeter:
    """按逻辑字节（文件 st_size 之和）计量中间副本。

    key 形如 ``staging/<gid>/<vol>/<相对路径>``；文件复制完成后 add，
    提升为正式快照或失败清理后按前缀 remove。
    """

    def __init__(self, peak_baseline: int = 0) -> None:
        self._lock = threading.Lock()
        self._bytes: dict[str, int] = {}
        self.current = 0
        self.peak = peak_baseline

    def add(self, key: str, size: int) -> None:
        with self._lock:
            old = self._bytes.get(key, 0)
            self._bytes[key] = size
            self.current += size - old
            if self.current > self.peak:
                self.peak = self.current

    def remove_prefix(self, prefix: str) -> int:
        with self._lock:
            removed = 0
            for key in [k for k in self._bytes if k.startswith(prefix)]:
                removed += self._bytes.pop(key)
            self.current -= removed
            return removed

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return {"current_intermediate_bytes": self.current,
                    "peak_intermediate_bytes": self.peak}


# --------------------------------------------------------------------------- #
# 基础文件工具
# --------------------------------------------------------------------------- #
def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def atomic_write_bytes(path: Path, data: bytes) -> None:
    """同目录临时文件 + os.replace 原子落盘。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(
        f".{path.name}.tmp-{os.getpid()}-{threading.get_ident()}-{time.time_ns()}"
    )
    try:
        with open(tmp, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def _png_chunk(tag: bytes, payload: bytes) -> bytes:
    return (
        struct.pack(">I", len(payload))
        + tag
        + payload
        + struct.pack(">I", zlib.crc32(tag + payload) & 0xFFFFFFFF)
    )


def make_tile_png(seed: int, z: int, x: int, y: int, px: int = config.TILE_PX) -> bytes:
    """生成一张带版本/坐标特征的最小合法 PNG（纯色底 + 网格 + 版本色条）。

    同一种子（版本序号）产出同一字节；不同版本颜色与图案不同，
    便于在试读时肉眼/哈希区分快照到底固定了哪个发布。
    """
    base_r = (seed * 37 + z * 11 + x * 5 + y * 3) & 0xFF
    base_g = (seed * 71 + z * 17 + x * 13 + y * 7) & 0xFF
    base_b = (seed * 109 + z * 23 + x * 19 + y * 11) & 0xFF

    raw = bytearray()
    stripe = px // 4
    for row in range(px):
        raw.append(0)  # PNG filter type 0 (None) per scanline
        for col in range(px):
            is_grid = (row % 8 == 0) or (col % 8 == 0)
            is_stripe = (row < stripe and ((col + row + seed) % 16 < 6))
            if is_grid:
                raw.extend((20, 24, 32))
            elif is_stripe:
                raw.extend((min(255, base_r + 60), min(255, base_g + 60),
                            min(255, base_b + 60)))
            else:
                raw.extend((base_r, base_g, base_b))

    ihdr = struct.pack(">IIBBBBB", px, px, 8, 2, 0, 0, 0)  # 8-bit RGB
    return (
        b"\x89PNG\r\n\x1a\n"
        + _png_chunk(b"IHDR", ihdr)
        + _png_chunk(b"IDAT", zlib.compress(bytes(raw), level=6))
        + _png_chunk(b"IEND", b"")
    )


def iter_tile_relpaths() -> Iterator[tuple[int, int, int, str]]:
    for z in range(config.MAX_Z + 1):
        for x in range(2 ** z):
            for y in range(2 ** z):
                yield z, x, y, f"{z}/{x}/{y}.png"


# --------------------------------------------------------------------------- #
# 发布：在两个 PVC 上写入一个不可变新版本
# --------------------------------------------------------------------------- #
@dataclass
class Release:
    """一次已经完成（两卷数据 + 发布记录均写妥）的发布。"""

    version: str
    seq: int
    published_at: str
    tiles: list[dict] = field(default_factory=list)
    index: dict = field(default_factory=dict)
    index_bytes: int = 0
    tiles_bytes: int = 0

    @property
    def total_bytes(self) -> int:
        return self.index_bytes + self.tiles_bytes

    @property
    def index_sha256(self) -> str:
        return sha256_bytes(_json_bytes(self.index))

    def to_record(self) -> dict:
        return {
            "version": self.version,
            "seq": self.seq,
            "published_at": self.published_at,
            "tile_count": len(self.tiles),
            "index_bytes": self.index_bytes,
            "tiles_bytes": self.tiles_bytes,
            "total_bytes": self.total_bytes,
            "index_sha256": self.index_sha256,
            "tiles": self.tiles,
            "index": self.index,
        }


class PublishError(Exception):
    """发布失败：卷写入、读回校验或发布记录提交未完成。"""


def _json_bytes(obj: object) -> bytes:
    import json
    return json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8")


def _read_json(path: Path) -> dict | None:
    import json
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def release_tiles_dir(version: str) -> Path:
    return config.TILES_ROOT / "versions" / version


def release_index_file(version: str) -> Path:
    return config.INDEX_ROOT / "versions" / version / "index.json"


def _stage_dir(volume_root: Path, version: str, kind: str) -> Path:
    return volume_root / "versions" / (
        f".{version}-{kind}-tmp-{os.getpid()}-{threading.get_ident()}-{time.time_ns()}"
    )


def _rmtree(path: Path) -> None:
    shutil.rmtree(path, ignore_errors=True)


def _promote_tmp_dir(tmp: Path, final: Path) -> None:
    """同卷内 rename：版本目录要么不存在，要么就是完整数据。"""
    final.parent.mkdir(parents=True, exist_ok=True)
    if final.exists():
        _rmtree(final)
    os.replace(tmp, final)


def prepare_release(
    seq: int,
    published_at: str,
    failpoint: str | None = None,
    slow_ms: float = 0.0,
) -> Release:
    """把两卷的新版本数据完整写到不可变目录并读回校验。

    此时还没有写发布记录，因此新版对在线读图与新快照都不可见；旧版继续
    从各自不可变的 ``versions/<old>`` 目录读取。任何失败都抛
    ``PublishError``，不会留下被引用的半成品（调用方还会 best-effort 清理）。

    failpoint 仅供演练/自测注入故障：``tiles``（瓦片卷写入失败）、
    ``tiles_partial``（写一半瓦片后失败）、``index``（索引卷写入失败）。
    ``record`` 的故障由 engine 在提交发布记录前注入。
    """
    if seq < 1:
        raise PublishError("发布序号必须为正整数")
    version = f"v{seq:04d}"
    release = Release(version=version, seq=seq, published_at=published_at)

    tile_entries: list[dict] = []
    tile_blob_total = 0
    tiles_tmp = _stage_dir(config.TILES_ROOT, version, "tiles")
    index_tmp = _stage_dir(config.INDEX_ROOT, version, "index")

    try:
        tiles_tmp.mkdir(parents=True, exist_ok=False)
        if failpoint == "tiles":
            raise PublishError("演练注入：瓦片卷写入失败（磁盘不可写）")

        for index, (z, x, y, rel) in enumerate(iter_tile_relpaths()):
            data = make_tile_png(seq, z, x, y)
            digest = sha256_bytes(data)
            atomic_write_bytes(tiles_tmp / rel, data)
            tile_entries.append({
                "path": rel, "z": z, "x": x, "y": y,
                "size": len(data), "sha256": digest,
            })
            tile_blob_total += len(data)
            if slow_ms > 0 and index == 20:
                time.sleep(min(float(slow_ms), 5000) / 1000.0)
            if failpoint == "tiles_partial" and index == 20:
                raise PublishError("演练注入：瓦片卷写盘中途失败（部分瓦片未完成）")

        tiles_manifest = {
            "version": version,
            "seq": seq,
            "published_at": published_at,
            "tile_count": len(tile_entries),
            "tiles_bytes": tile_blob_total,
            "tiles": tile_entries,
        }
        atomic_write_bytes(tiles_tmp / "tiles.json", _json_bytes(tiles_manifest))
        _promote_tmp_dir(tiles_tmp, release_tiles_dir(version))

        if failpoint == "index":
            raise PublishError("演练注入：索引卷写入失败（磁盘不可写）")

        manifest = {
            "version": version,
            "seq": seq,
            "published_at": published_at,
            "map_name": "GSB 演练地图",
            "tile_format": "image/png",
            "tile_size_px": config.TILE_PX,
            "max_zoom": config.MAX_Z,
            "tile_count": len(tile_entries),
            "tiles_bytes": tile_blob_total,
            "tiles": tile_entries,
        }
        index_data = _json_bytes(manifest)
        index_tmp.mkdir(parents=True, exist_ok=False)
        atomic_write_bytes(index_tmp / "index.json", index_data)
        _promote_tmp_dir(index_tmp, config.INDEX_ROOT / "versions" / version)

        # 读回两个不可变副本，确认同版、完整、哈希一致（发布记录之前的最后防线）
        read_tiles = _read_json(release_tiles_dir(version) / "tiles.json")
        read_index = _read_json(release_index_file(version))
        if not read_tiles or not read_index:
            raise PublishError(f"发布 {version} 卷副本不完整")
        if read_tiles.get("version") != version or read_index.get("version") != version:
            raise PublishError(f"发布 {version} 两卷副本版本不一致")
        if _json_bytes(read_index) != index_data:
            raise PublishError(f"发布 {version} 索引副本内容与写入不一致")
        checked = 0
        for entry in read_index.get("tiles", []):
            tile_path = release_tiles_dir(version) / entry["path"]
            try:
                actual = tile_path.read_bytes()
            except OSError as exc:
                raise PublishError(
                    f"发布 {version} 读回瓦片 {entry['path']} 失败：{exc}"
                ) from exc
            if len(actual) != entry["size"] or sha256_bytes(actual) != entry["sha256"]:
                raise PublishError(f"发布 {version} 瓦片校验失败 {entry['path']}")
            checked += 1
        if checked != len(tile_entries):
            raise PublishError(f"发布 {version} 瓦片数量不一致")

        release.tiles = tile_entries
        release.index = read_index
        release.index_bytes = len(index_data)
        release.tiles_bytes = tile_blob_total
        return release
    except PublishError:
        _rmtree(tiles_tmp)
        _rmtree(index_tmp)
        raise
    except OSError as exc:
        _rmtree(tiles_tmp)
        _rmtree(index_tmp)
        raise PublishError(f"发布 {version} 卷写入失败：{exc}") from exc
    except BaseException:
        _rmtree(tiles_tmp)
        _rmtree(index_tmp)
        raise


def discard_release_data(version: str) -> None:
    """best-effort 删除某次失败发布留下的两卷版本目录（不会被引用）。"""
    if not VERSION_RE.match(version):
        return
    _rmtree(release_tiles_dir(version))
    _rmtree(config.INDEX_ROOT / "versions" / version)


def release_data_intact(version: str) -> bool:
    """重启/恢复时核对两卷上的版本数据是否完整且与同一版本对应。

    新布局的瓦片卷还有 ``tiles.json``；旧布局（迁移用）只有 index.json，
    此时直接按 index 清单核对瓦片文件。
    """
    index_manifest = _read_json(release_index_file(version))
    if not index_manifest or index_manifest.get("version") != version:
        return False
    tiles_manifest = _read_json(release_tiles_dir(version) / "tiles.json")
    if tiles_manifest is not None:
        if tiles_manifest.get("version") != version:
            return False
        tiles_by_path = {t.get("path"): t for t in tiles_manifest.get("tiles", [])}
        for entry in index_manifest.get("tiles", []):
            other = tiles_by_path.get(entry.get("path"))
            if not other or other.get("sha256") != entry.get("sha256") \
                    or other.get("size") != entry.get("size"):
                return False
    for entry in index_manifest.get("tiles", []):
        try:
            data = (release_tiles_dir(version) / entry["path"]).read_bytes()
        except OSError:
            return False
        if len(data) != entry["size"] or sha256_bytes(data) != entry["sha256"]:
            return False
    return bool(index_manifest.get("tiles"))


def cleanup_orphan_versions(keep: set[str]) -> list[str]:
    """启动时清理不属于任何已完成发布的版本目录与写盘临时目录。

    ``keep`` 是发布记录中所有已完成版本；记录本身不在卷上，因此只有
    ledger 存在时才调用，避免把唯一副本误删。
    """
    removed: list[str] = []
    for root in (config.TILES_ROOT / "versions", config.INDEX_ROOT / "versions"):
        if not root.exists():
            continue
        for entry in list(root.iterdir()):
            if entry.is_dir() and entry.name not in keep:
                _rmtree(entry)
                removed.append(str(entry))
    return removed


def resolve_release_tile(version: str, rel: str) -> Path | None:
    if not VERSION_RE.match(version) or not TILE_REL_RE.match(rel):
        return None
    return _safe_resolve(config.TILES_ROOT / "versions" / version, rel)


def resolve_release_index(version: str) -> Path | None:
    if not VERSION_RE.match(version):
        return None
    return _safe_resolve(config.INDEX_ROOT / "versions" / version, "index.json")


def read_current(volume_root: Path) -> dict | None:
    """读取卷上的派生 current 指针（仅用于展示；在线版本取自发布记录）。"""
    path = volume_root / "current.json"
    if not path.exists():
        return None
    import json
    return json.loads(path.read_text(encoding="utf-8"))


# --------------------------------------------------------------------------- #
# 快照：整卷复制为中间副本，计量字节，成功后提升
# --------------------------------------------------------------------------- #
def copy_volume_to_staging(
    src_root: Path,
    staging_vol: Path,
    meter: ByteMeter,
    meter_prefix: str,
    on_file: Callable[[int, int], None] | None = None,
) -> tuple[int, int]:
    """把一个卷目录完整复制到 staging_vol，逐文件计入 meter。

    返回 (总字节, 文件数)。复制采用“先写临时文件再替换”，避免中间副本里
    出现半成品文件被其他流程读到。
    """
    staging_vol.mkdir(parents=True, exist_ok=True)
    total_bytes = 0
    file_count = 0
    for src_path in sorted(src_root.rglob("*")):
        if src_path.is_dir():
            staging_vol.joinpath(src_path.relative_to(src_root)).mkdir(
                parents=True, exist_ok=True
            )
            continue
        rel = src_path.relative_to(src_root)
        dst_path = staging_vol / rel
        dst_path.parent.mkdir(parents=True, exist_ok=True)
        size = src_path.stat().st_size
        tmp_dst = dst_path.with_name(f".copy-{threading.get_ident()}-{time.time_ns()}")
        with open(src_path, "rb") as fin, open(tmp_dst, "wb") as fout:
            shutil.copyfileobj(fin, fout, length=1024 * 256)
            fout.flush()
            os.fsync(fout.fileno())
        os.replace(tmp_dst, dst_path)
        meter.add(f"{meter_prefix}/{rel.as_posix()}", size)
        total_bytes += size
        file_count += 1
        if on_file is not None:
            on_file(total_bytes, file_count)
    return total_bytes, file_count


def promote_staging(staging_vol: Path, final_vol: Path) -> None:
    """同一 STATE_DIR 文件系统内 rename 提升，原子可见。"""
    final_vol.parent.mkdir(parents=True, exist_ok=True)
    if final_vol.exists():
        shutil.rmtree(final_vol)
    os.replace(staging_vol, final_vol)


def discard_staging(group_id: str, volume: str, meter: ByteMeter) -> None:
    staging_vol = config.STAGING_ROOT / group_id / volume
    shutil.rmtree(staging_vol, ignore_errors=True)
    meter.remove_prefix(f"staging/{group_id}/{volume}")


def cleanup_all_staging() -> None:
    """进程启动时清理上次异常退出残留的中间副本。"""
    if config.STAGING_ROOT.exists():
        shutil.rmtree(config.STAGING_ROOT, ignore_errors=True)
    config.STAGING_ROOT.mkdir(parents=True, exist_ok=True)


# --------------------------------------------------------------------------- #
# 快照组一致性校验：组副本中的索引与瓦片必须同属固定版本且哈希一致
# --------------------------------------------------------------------------- #
def verify_group(
    group_id: str,
    pinned_version: str,
    tiles_manifest: list[dict],
    expected_index_sha: str | None = None,
) -> dict:
    import json

    snap_index_dir = config.SNAPSHOT_ROOT / group_id / "index"
    snap_tiles_dir = config.SNAPSHOT_ROOT / group_id / "tiles"
    result = {
        "pinned_version": pinned_version,
        "index_present": False,
        "index_version_match": False,
        "index_sha_match": False,
        "tiles_total": len(tiles_manifest),
        "tiles_checked": 0,
        "tiles_ok": 0,
        "mismatches": [],
        "ok": False,
    }

    index_file = snap_index_dir / "versions" / pinned_version / "index.json"
    if index_file.is_file():
        result["index_present"] = True
        data = index_file.read_bytes()
        manifest = json.loads(data.decode("utf-8"))
        result["index_version_match"] = manifest.get("version") == pinned_version
        result["index_sha256"] = sha256_bytes(data)
        if expected_index_sha:
            result["index_sha_match"] = result["index_sha256"] == expected_index_sha
        result["manifest_tile_count"] = manifest.get("tile_count")

    for entry in tiles_manifest:
        rel = entry["path"]
        tile_file = snap_tiles_dir / "versions" / pinned_version / rel
        result["tiles_checked"] += 1
        if not tile_file.is_file():
            result["mismatches"].append({"path": rel, "problem": "missing"})
            continue
        actual = tile_file.read_bytes()
        if len(actual) != entry["size"] or sha256_bytes(actual) != entry["sha256"]:
            result["mismatches"].append({"path": rel, "problem": "checksum_mismatch"})
            continue
        result["tiles_ok"] += 1

    sha_ok = (not expected_index_sha) or result["index_sha_match"]
    result["ok"] = (
        result["index_present"]
        and result["index_version_match"]
        and sha_ok
        and result["tiles_checked"] == result["tiles_total"]
        and result["tiles_ok"] == result["tiles_total"]
        and not result["mismatches"]
    )
    return result


# --------------------------------------------------------------------------- #
# 路径安全解析：只允许访问快照组固定版本树 / 已完成发布的不可变版本树
# --------------------------------------------------------------------------- #
def _safe_resolve(base: Path, *parts: str) -> Path | None:
    try:
        root = base.resolve()
        target = root.joinpath(*parts).resolve()
    except (OSError, ValueError):
        return None
    if target == root or root in target.parents:
        return target
    return None


def resolve_group_tile(group_id: str, pinned_version: str, rel: str) -> Path | None:
    if not TILE_REL_RE.match(rel):
        return None
    return _safe_resolve(
        config.SNAPSHOT_ROOT / group_id / "tiles" / "versions" / pinned_version,
        rel,
    )


def resolve_group_index(group_id: str, pinned_version: str) -> Path | None:
    return _safe_resolve(
        config.SNAPSHOT_ROOT / group_id / "index" / "versions" / pinned_version,
        "index.json",
    )
