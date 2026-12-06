"""快照演练编排引擎：发布记录、停写屏障、快照组状态机、字节计量与试读。

发布一致性（与需求逐条对应）：

1. 一次发布先在两个卷把新版本的不可变数据完整写好、读回校验（见
   ``storage.prepare_release``），此时新版还不可见，在线读图继续使用旧版。
2. 随后把该发布写入持久“发布记录”（``STATE_DIR/releases.json``）。记录
   落盘成功是唯一的提交点：在线读图、试读对照和“新发起的快照目标”都只认
   发布记录，不认卷上的 current 指针。两卷数据 + 发布记录都写妥之后，新版
   才被使用。
3. 卷写入、读回校验或发布记录落盘任一失败，接口返回错误；该版本的两卷
   目录被 best-effort 删除，记录不追加。重启后仍以发布记录中最后一次完成
   的发布为准，故障解除后可直接再发版。
4. 快照组在发起请求内同步固定发布记录中最后一次完成的版本；停写、到点
   强制恢复与组状态机语义保持不变。
5. 在线读图支持“按版本读取”：页面先取一份索引后，所有同版瓦片都用该
   ``version`` 的固定路径读取；换版后仍能读完同一版瓦片。
6. 重启恢复：以 ``STATE_DIR/releases.json`` 中最后一条两卷数据校验通过的
   记录为在线版本；旧版 ``drill.json`` 仅在无新发布记录时迁移，且不会沿用
   可能错位的卷上 ``current`` 指针。
"""
from __future__ import annotations

import copy
import json
import os
import threading
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from . import config, storage


# --------------------------------------------------------------------------- #
# 异常 -> HTTP 状态
# --------------------------------------------------------------------------- #
class DrillError(Exception):
    status = 400
    code = "drill_error"

    def __init__(self, message: str, code: str | None = None, status: int | None = None):
        super().__init__(message)
        if code:
            self.code = code
        if status:
            self.status = status


class WriteStopped(DrillError):
    status = 409
    code = "write_stopped"


class StopAlreadyActive(DrillError):
    status = 409
    code = "stop_already_active"


class NoCompletedPublish(DrillError):
    status = 409
    code = "no_completed_publish"


class GroupNotFound(DrillError):
    status = 404
    code = "group_not_found"


class GroupNotReadable(DrillError):
    status = 409
    code = "group_not_readable"


class PublishFailed(DrillError):
    status = 500
    code = "publish_failed"


class LiveVersionNotFound(DrillError):
    status = 404
    code = "live_version_not_found"


def _now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def _clamp(value: Any, default: float, lo: float, hi: float) -> float:
    try:
        v = float(value)
    except (TypeError, ValueError):
        return default
    if v != v:  # NaN
        return default
    return min(hi, max(lo, v))


PUBLISH_FAILPOINTS = ("tiles", "tiles_partial", "index", "record")


# --------------------------------------------------------------------------- #
# 停写会话
# --------------------------------------------------------------------------- #
class StopSession:
    def __init__(self, group_id: str, limit_s: float):
        now = datetime.now().astimezone()
        self.group_id = group_id
        self.limit_s = limit_s
        self.started_mono = time.monotonic()
        self.started_iso = now.isoformat(timespec="seconds")
        self.deadline_iso = (now + timedelta(seconds=limit_s)).isoformat(timespec="seconds")
        self.deadline_mono = self.started_mono + limit_s
        self.active = True
        self.expired = False      # 是否由截止定时器强制结束
        self.forced = False
        self.pinned = False
        self.ended_mono: float | None = None
        self.ended_iso: str | None = None
        self.duration_ms: float | None = None
        self.rejected_writes = 0
        self.timer: threading.Timer | None = None

    def finish_locked(self, forced: bool) -> float:
        self.active = False
        self.forced = forced
        if forced:
            self.expired = True
        self.ended_mono = time.monotonic()
        self.ended_iso = _now_iso()
        self.duration_ms = round((self.ended_mono - self.started_mono) * 1000, 1)
        return self.duration_ms


# --------------------------------------------------------------------------- #
# 引擎
# --------------------------------------------------------------------------- #
class DrillEngine:
    VOLUMES = ("tiles", "index")
    VOLUME_CN = {"tiles": "瓦片卷", "index": "索引卷"}

    def __init__(self) -> None:
        config.ensure_layout()
        storage.cleanup_all_staging()  # 清理上次残留的中间副本

        self.state_lock = threading.RLock()
        self.write_lock = threading.RLock()  # 串行化发布写操作

        self.publishes: list[dict] = []  # 已完成发布记录（含 index/tiles 清单）
        self.publish_seq = 0
        self.group_seq = 0
        self.groups: dict[str, dict] = {}
        self.group_order: list[str] = []
        self.active_version: str | None = None
        self.release_source = "none"  # ledger / legacy / none
        self.settings: dict[str, float] = {
            "stop_limit_s": config.DEFAULT_STOP_LIMIT_S,
            "pin_delay_s": 0.2,
        }
        self.stats: dict[str, int] = {
            "publishes_total": 0,
            "groups_total": 0,
            "groups_completed": 0,
            "groups_failed": 0,
            "rejected_writes_total": 0,
            "publish_failures_total": 0,
            "intermediate_bytes_copied": 0,
            "peak_intermediate_bytes": 0,
        }
        self.events: deque[dict] = deque(maxlen=200)
        self.event_seq = 0
        self.stop: StopSession | None = None
        self.meter = storage.ByteMeter(peak_baseline=0)

        self._load_state()
        self._load_releases()
        self.meter.peak = int(self.stats.get("peak_intermediate_bytes", 0))
        if self.active_version:
            self._log(
                f"引擎已启动；按发布记录恢复最后一次完成的发布 {self.active_version}"
                f"（来源：{self.release_source}）",
                "ok",
            )
        else:
            self._log("引擎已启动，两个 PVC 卷与快照目录就绪；尚无完成的发布", "ok")

    # --------------------------- 持久化 --------------------------- #
    def _load_state(self) -> None:
        if not config.STATE_FILE.exists():
            return
        try:
            data = json.loads(config.STATE_FILE.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return
        self.publish_seq = int(data.get("publish_seq", 0))
        self.group_seq = int(data.get("group_seq", 0))
        self.settings.update(data.get("settings", {}))
        self.stats.update(data.get("stats", {}))
        for g in data.get("groups", []):
            gid = g["id"]
            if g.get("status") == "running":
                g["status"] = "failed"
                g["error_code"] = "interrupted_by_restart"
                g["error"] = "服务重启时该快照组仍在运行，演练标记为失败"
                g["readable"] = False
                g.setdefault("events", []).append(
                    {"t": _now_iso(), "level": "error", "msg": g["error"]}
                )
            self.groups[gid] = g
            self.group_order.append(gid)
        for ev in data.get("events", [])[-100:]:
            self.events.append(ev)
            self.event_seq = max(self.event_seq, ev.get("id", 0))

    def _normalize_release(self, rec: dict) -> dict | None:
        """校验一条发布记录的字段；缺 index 清单或结构的记录不可用。"""
        try:
            version = str(rec["version"])
            seq = int(rec["seq"])
            if not storage.VERSION_RE.match(version):
                return None
            if not isinstance(rec.get("tiles"), list):
                return None
            index = rec.get("index")
            if not isinstance(index, dict):
                return None
            out = {
                "version": version,
                "seq": seq,
                "published_at": rec.get("published_at") or "",
                "tile_count": int(index.get("tile_count") or len(rec["tiles"])),
                "index_bytes": int(rec.get("index_bytes") or 0),
                "tiles_bytes": int(rec.get("tiles_bytes") or index.get("tiles_bytes") or 0),
                "index_sha256": rec.get("index_sha256") or "",
                "tiles": rec["tiles"],
                "index": index,
                "legacy": bool(rec.get("legacy")),
            }
            out["total_bytes"] = out["index_bytes"] + out["tiles_bytes"]
            return out
        except (KeyError, TypeError, ValueError):
            return None

    def _load_releases(self) -> None:
        """从持久发布记录恢复；无记录时迁移旧版 drill.json 的 publishes。

        旧实现先切 current 指针、后写台账：指针可能指向一个未完成发布，
        因此迁移只采用旧台账（最后一次完成发布）中两卷数据均可校验的记录。
        """
        ledger: list[dict] | None = None
        if config.RELEASES_FILE.exists():
            try:
                raw = json.loads(config.RELEASES_FILE.read_text(encoding="utf-8"))
                ledger = raw.get("releases", []) if isinstance(raw, dict) else None
                self.release_source = "ledger"
            except (OSError, json.JSONDecodeError):
                self._log("发布记录文件损坏，改从旧台账恢复", "error")
                ledger = None
        if ledger is None:
            ledger = self._migrate_legacy_publishes()
            if ledger:
                self.release_source = "legacy"
        else:
            ledger = [r for r in (self._normalize_release(x) for x in ledger) if r]

        # 记录只保留 seq 唯一且连续可用的条目（防止手改记录造成版本号错乱）
        deduped: list[dict] = []
        seen: set[str] = set()
        for rec in sorted(ledger, key=lambda r: r["seq"]):
            if rec["version"] in seen:
                continue
            seen.add(rec["version"])
            deduped.append(rec)
        ledger = deduped
        self.publishes = ledger
        seqs = [r["seq"] for r in self.publishes]
        self.publish_seq = max([self.publish_seq] + seqs)

        # 从最新记录向前找两卷数据仍完整的发布；最新损坏则回退到最后可用版本
        for rec in reversed(self.publishes):
            if storage.release_data_intact(rec["version"]):
                self.active_version = rec["version"]
                break
            self._log(
                f"发布 {rec['version']} 的卷数据缺失或损坏，回退到更早的已完成发布",
                "warn",
            )

        if self.publishes:
            # 记录已存在：清理未提交 / 写盘失败留下的版本目录，避免复用序号撞车
            keep = {r["version"] for r in self.publishes}
            removed = storage.cleanup_orphan_versions(keep)
            if removed:
                self._log(f"启动清理 {len(removed)} 个未完成发布的孤儿版本目录", "warn")
            self._sync_pointers_best_effort()
        else:
            self._log("未找到完成的发布记录；在线读图等待首次发布", "warn")

    def _migrate_legacy_publishes(self) -> list[dict]:
        """把旧版 drill.json 的 publishes 迁移为带 index 清单的发布记录。"""
        if not config.STATE_FILE.exists():
            return []
        try:
            data = json.loads(config.STATE_FILE.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return []
        migrated: list[dict] = []
        for rec in data.get("publishes", []):
            try:
                version = str(rec["version"])
                if not storage.VERSION_RE.match(version):
                    continue
                if not storage.release_data_intact(version):
                    continue
                index = storage._read_json(storage.release_index_file(version))
                if not index or index.get("version") != version:
                    continue
                # 旧版索引按原始字节哈希记录；不同序列化方式不可重算比较，
                # 两卷数据完整性已由 release_data_intact 全量核对。
                norm = self._normalize_release({**rec, "index": index, "legacy": True})
                if norm:
                    migrated.append(norm)
            except (KeyError, TypeError, ValueError):
                continue
        if migrated:
            self._log(
                f"已从旧台账迁移 {len(migrated)} 条两卷数据完整的发布记录",
                "ok",
            )
        return migrated

    def _persist_release_ledger_locked(self, releases: list[dict]) -> None:
        """原子写发布记录；失败抛 PublishFailed（该次发布不得被使用）。"""
        payload = {"updated_at": _now_iso(), "schema": 2, "releases": releases}
        data = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        try:
            storage.atomic_write_bytes(config.RELEASES_FILE, data)
        except OSError as exc:
            raise PublishFailed(
                f"发布记录写入失败（{config.RELEASES_FILE}）：{exc}；"
                "本次发布未提交，原卷仍使用上一次完成的发布"
            ) from exc

    def _sync_pointers_best_effort(self) -> None:
        """把派生 current 指针指向账本中的活动版本（仅供展示/兼容）。

        权威版本来自发布记录；这里失败只记警告，不影响按记录读图。
        """
        if not self.active_version:
            return
        rec = next((r for r in self.publishes if r["version"] == self.active_version), None)
        if rec is None:
            return
        tiles_pointer = {
            "version": rec["version"],
            "published_at": rec["published_at"],
            "tile_root": f"versions/{rec['version']}",
            "tile_count": rec["tile_count"],
            "tiles_bytes": rec["tiles_bytes"],
            "index_sha256": rec["index_sha256"],
        }
        index_pointer = {
            "version": rec["version"],
            "published_at": rec["published_at"],
            "index_path": f"versions/{rec['version']}/index.json",
            "index_sha256": rec["index_sha256"],
            "tile_count": rec["tile_count"],
        }
        try:
            storage.atomic_write_bytes(
                config.TILES_ROOT / "current.json",
                storage._json_bytes(tiles_pointer),
            )
            storage.atomic_write_bytes(
                config.INDEX_ROOT / "current.json",
                storage._json_bytes(index_pointer),
            )
        except OSError as exc:
            self._log(f"派生 current 指针写入失败（不影响按发布记录读图）：{exc}", "warn")

    def _persist_locked(self) -> None:
        self.stats["peak_intermediate_bytes"] = max(
            int(self.stats.get("peak_intermediate_bytes", 0)), self.meter.peak
        )
        payload = {
            "publish_seq": self.publish_seq,
            "group_seq": self.group_seq,
            "settings": self.settings,
            "stats": self.stats,
            "groups": [self.groups[gid] for gid in self.group_order],
            "events": list(self.events)[-100:],
        }
        tmp = config.STATE_FILE.with_name(f".drill-{time.time_ns()}.tmp")
        try:
            tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(tmp, config.STATE_FILE)
        except OSError:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass

    def persist(self) -> None:
        with self.state_lock:
            self._persist_locked()

    # --------------------------- 事件 --------------------------- #
    def _log(self, msg: str, level: str = "info") -> None:
        self.event_seq += 1
        self.events.append(
            {"id": self.event_seq, "t": _now_iso(), "level": level, "msg": msg}
        )

    def _gev_locked(self, g: dict, msg: str, level: str = "info") -> None:
        g.setdefault("events", []).append({"t": _now_iso(), "level": level, "msg": msg})
        self._log(f"[{g['id']}] {msg}", level)

    # --------------------------- 设置 --------------------------- #
    def update_settings(self, patch: dict) -> dict:
        with self.state_lock:
            if "stop_limit_s" in patch:
                self.settings["stop_limit_s"] = _clamp(
                    patch["stop_limit_s"], self.settings["stop_limit_s"], 0.2, 60.0
                )
            if "pin_delay_s" in patch:
                self.settings["pin_delay_s"] = _clamp(
                    patch["pin_delay_s"], self.settings["pin_delay_s"], 0.0, 10.0
                )
            self._persist_locked()
            return dict(self.settings)

    # --------------------------- 发布 --------------------------- #
    def _active_release_locked(self) -> dict | None:
        if not self.active_version:
            return None
        return next(
            (r for r in self.publishes if r["version"] == self.active_version), None
        )

    def publish(self, slow_ms: float = 0.0, failpoint: str | None = None) -> dict:
        """两阶段发布：先写两卷数据，再提交发布记录（唯一可见点）。"""
        slow_ms = _clamp(slow_ms, 0.0, 0.0, 5000.0)
        failpoint = failpoint if failpoint in PUBLISH_FAILPOINTS else None

        # 快速路径：停写中直接拒绝（计数在锁内补记）
        with self.state_lock:
            if self.stop is not None and self.stop.active:
                self._reject_write_locked()
                raise WriteStopped("停写窗口内禁止发布；到达停写上限后会自动恢复写入")

        with self.write_lock:
            with self.state_lock:
                if self.stop is not None and self.stop.active:
                    self._reject_write_locked()
                    raise WriteStopped("停写窗口内禁止发布；到达停写上限后会自动恢复写入")
                seq = max([self.publish_seq] + [r["seq"] for r in self.publishes]) + 1
                published_at = _now_iso()

            version = f"v{seq:04d}"
            try:
                release = storage.prepare_release(
                    seq, published_at, failpoint=failpoint, slow_ms=slow_ms
                )
            except storage.PublishError as exc:
                storage.discard_release_data(version)
                with self.state_lock:
                    self.stats["publish_failures_total"] += 1
                    self._log(f"发布 {version} 失败：{exc}", "error")
                    self._persist_locked()
                raise PublishFailed(
                    f"{exc}；本次发布未完成，在线读图与快照仍使用 "
                    f"{self.active_version or '无（尚无完成发布）'}"
                ) from exc
            except BaseException as exc:
                storage.discard_release_data(version)
                with self.state_lock:
                    self.stats["publish_failures_total"] += 1
                    self._log(f"发布 {version} 异常失败：{exc!r}", "error")
                    self._persist_locked()
                raise PublishFailed(f"发布 {version} 失败：{exc!r}") from exc

            if failpoint == "record":
                # 演练注入：两卷数据已写好，但发布记录提交失败 -> 回滚不可见
                storage.discard_release_data(version)
                with self.state_lock:
                    self.stats["publish_failures_total"] += 1
                    self._log(
                        f"发布 {version} 的两卷数据已写入，但发布记录提交失败；"
                        "按回滚处理，在线读图仍用上一次完成发布",
                        "error",
                    )
                    self._persist_locked()
                raise PublishFailed(
                    f"发布 {version} 发布记录写入失败（演练注入）；本次发布未提交，"
                    f"在线读图仍使用 {self.active_version or '无（尚无完成发布）'}"
                )

            record = release.to_record()
            with self.state_lock:
                candidate = [*copy.deepcopy(self.publishes), record]
                try:
                    self._persist_release_ledger_locked(candidate)
                except PublishFailed as exc:
                    storage.discard_release_data(version)
                    self.stats["publish_failures_total"] += 1
                    self._log(
                        f"发布 {version} 发布记录写入失败：{exc}；"
                        f"本次发布未提交，在线读图仍使用 "
                        f"{self.active_version or '无（尚无完成发布）'}",
                        "error",
                    )
                    self._persist_locked()
                    raise PublishFailed(
                        f"发布 {version} 发布记录写入失败：{exc}；"
                        f"本次发布未提交，在线读图仍使用 "
                        f"{self.active_version or '无（尚无完成发布）'}"
                    ) from exc
                # 提交成功：从这里开始新版才用于在线读图与新发起的快照
                self.publishes = candidate
                self.publish_seq = seq
                self.active_version = version
                self.stats["publishes_total"] += 1
                self._log(
                    f"发布完成 {version}：{record['tile_count']} 张瓦片，"
                    f"共 {record['total_bytes']:,} 字节（索引 {record['index_bytes']:,} / "
                    f"瓦片 {record['tiles_bytes']:,}）；两卷数据与发布记录均已写妥",
                    "ok",
                )
                self._persist_locked()
                self._sync_pointers_best_effort()
            return copy.deepcopy(record)

    def _reject_write_locked(self) -> None:
        s = self.stop
        if s is None:
            return
        s.rejected_writes += 1
        self.stats["rejected_writes_total"] += 1
        g = self.groups.get(s.group_id)
        if g is not None:
            g["stop"]["rejected_writes"] = s.rejected_writes
        self._log(f"停写期间拦截一次发布请求（组 {s.group_id}，累计 {s.rejected_writes}）", "warn")

    # --------------------------- 发起快照组 --------------------------- #
    def create_group(self, params: dict) -> dict:
        stop_limit = _clamp(params.get("stop_limit_s"), self.settings["stop_limit_s"], 0.2, 60.0)
        pin_delay = _clamp(params.get("pin_delay_s"), self.settings["pin_delay_s"], 0.0, 10.0)

        vol_params: dict[str, dict] = {}
        raw_vols = params.get("volumes") or {}
        for vol in self.VOLUMES:
            raw = raw_vols.get(vol) or {}
            vol_params[vol] = {
                "duration_s": _clamp(raw.get("duration_s"), 1.0, 0.0, 30.0),
                "fail": bool(raw.get("fail", False)),
            }

        with self.state_lock:
            if self.stop is not None and self.stop.active:
                raise StopAlreadyActive(
                    f"已有停写窗口进行中（组 {self.stop.group_id}），请等待版本固定完成"
                )
            active = self._active_release_locked()
            if active is None:
                raise NoCompletedPublish("尚无任何完成的发布，请先发布新版地图再发起快照")

            self.group_seq += 1
            gid = f"G{self.group_seq:04d}"
            target = active["version"]  # 发布记录中最后一次完成的发布
            now = _now_iso()
            g: dict[str, Any] = {
                "id": gid,
                "seq": self.group_seq,
                "created_at": now,
                "status": "running",
                "target_version": target,
                "pinned_version": None,
                "pinned_at": None,
                "stop_limit_s": stop_limit,
                "pin_delay_s": pin_delay,
                "params": vol_params,
                "stop": {
                    "started_at": None,
                    "deadline_at": None,
                    "ended_at": None,
                    "duration_ms": None,
                    "capped": False,
                    "forced": False,
                    "pinned": False,
                    "rejected_writes": 0,
                },
                "volumes": {vol: None for vol in self.VOLUMES},
                "events": [],
                "error_code": None,
                "error": None,
                "readable": False,
                "verification": None,
                "bytes": {"snapshot_total": 0, "copied_total": 0},
            }
            self.groups[gid] = g
            self.group_order.append(gid)
            self.stats["groups_total"] += 1

            session = StopSession(gid, stop_limit)
            session.timer = threading.Timer(stop_limit, self._on_stop_deadline, args=(gid,))
            session.timer.daemon = True
            self.stop = session

            g["stop"]["started_at"] = session.started_iso
            g["stop"]["deadline_at"] = session.deadline_iso
            self._gev_locked(
                g,
                f"发起双卷快照；发布记录中最后一次完成发布为 {target}，记为固定目标",
            )
            self._gev_locked(
                g,
                f"进入停写窗口：上限 {stop_limit:.2f}s，到点强制恢复；"
                f"版本固定模拟耗时 {pin_delay:.2f}s",
                "warn",
            )
            session.timer.start()
            self._persist_locked()

        thread = threading.Thread(target=self._run_group, args=(gid,), name=f"snap-{gid}", daemon=True)
        thread.start()
        return self.get_group(gid)

    # --------------------------- 停写截止 --------------------------- #
    def _on_stop_deadline(self, gid: str) -> None:
        with self.state_lock:
            s = self.stop
            if s is None or s.group_id != gid or not s.active:
                return
            duration = s.finish_locked(forced=True)
            g = self.groups.get(gid)
            if g is not None:
                g["stop"].update({
                    "ended_at": s.ended_iso,
                    "duration_ms": duration,
                    "capped": True,
                    "forced": True,
                })
                self._gev_locked(
                    g,
                    f"到达停写上限 {s.limit_s:.2f}s（实际停写 {duration:.0f}ms），"
                    "强制恢复写入",
                    "error",
                )
            self._log(f"停写截止定时器触发：组 {gid} 已恢复写入", "error")
            self._persist_locked()

    def _release_stop_locked(self, gid: str) -> float | None:
        s = self.stop
        if s is None or s.group_id != gid or not s.active:
            return s.duration_ms if s else None
        duration = s.finish_locked(forced=False)
        if s.timer is not None:
            s.timer.cancel()
        g = self.groups.get(gid)
        if g is not None:
            g["stop"].update({
                "ended_at": s.ended_iso,
                "duration_ms": duration,
                "capped": False,
                "forced": False,
            })
        return duration

    # --------------------------- 快照组编排 --------------------------- #
    def _run_group(self, gid: str) -> None:
        g = self.groups[gid]
        target = g["target_version"]
        try:
            # 阶段 1：固定所需版本（演练用模拟耗时，可被截止定时器抢先）
            time.sleep(g["pin_delay_s"])

            with self.state_lock:
                s = self.stop
                expired = bool(s and s.group_id == gid and s.expired)
                if expired:
                    self._fail_group(
                        gid,
                        "version_not_pinned_by_deadline",
                        f"停写上限 {g['stop_limit_s']:.2f}s 到达时所需版本 {target} "
                        "尚未固定；写入已按要求恢复，该快照组不可试读",
                    )
                    return
                g["pinned_version"] = target
                g["pinned_at"] = _now_iso()
                g["stop"]["pinned"] = True
                duration = self._release_stop_locked(gid)
                self._gev_locked(
                    g,
                    f"所需版本已固定为 {target}；停写结束，恢复写入"
                    f"（实际停写 {duration:.0f}ms）",
                    "ok",
                )
                self._persist_locked()

            # 阶段 2：两个卷并行快照（各自耗时 / 成败注入）
            threads = [
                threading.Thread(
                    target=self._run_volume, args=(gid, vol), name=f"{gid}-{vol}", daemon=True
                )
                for vol in self.VOLUMES
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            self._finalize_group(gid)
        except Exception as exc:  # 编排兜底：任何意外都让组失败而不是悬挂
            with self.state_lock:
                self._fail_group(gid, "orchestrator_error", f"编排异常：{exc!r}")

    def _run_volume(self, gid: str, vol: str) -> None:
        g = self.groups[gid]
        cfg = g["params"][vol]
        cn = self.VOLUME_CN[vol]
        t0 = time.monotonic()
        with self.state_lock:
            self._gev_locked(
                g,
                f"{cn}快照任务开始：模拟快照耗时 {cfg['duration_s']:.2f}s，"
                f"失败注入={'是' if cfg['fail'] else '否'}",
            )
            self._persist_locked()

        time.sleep(cfg["duration_s"])

        if cfg["fail"]:
            result = {
                "ok": False,
                "volume": vol,
                "volume_cn": cn,
                "duration_ms": round((time.monotonic() - t0) * 1000, 1),
                "injected": True,
                "error_code": "injected_snapshot_failure",
                "error": f"按演练配置注入{cn}快照失败",
                "bytes": 0,
                "files": 0,
            }
            with self.state_lock:
                g["volumes"][vol] = result
                self._gev_locked(g, f"{cn}快照失败（配置注入）：{result['error']}", "error")
                self._persist_locked()
            return

        staging_vol = config.STAGING_ROOT / gid / vol
        prefix = f"staging/{gid}/{vol}"
        src_root = config.TILES_ROOT if vol == "tiles" else config.INDEX_ROOT
        try:
            copied_bytes, file_count = storage.copy_volume_to_staging(
                src_root, staging_vol, self.meter, prefix
            )
            copy_ms = round((time.monotonic() - t0) * 1000, 1)
            final_vol = config.SNAPSHOT_ROOT / gid / vol
            storage.promote_staging(staging_vol, final_vol)
            self.meter.remove_prefix(prefix)  # 已 rename 为正式快照，中间副本计量释放
            result = {
                "ok": True,
                "volume": vol,
                "volume_cn": cn,
                "duration_ms": copy_ms,
                "snapshot_delay_s": cfg["duration_s"],
                "bytes": copied_bytes,
                "files": file_count,
                "path": str(final_vol),
                "injected": False,
                "error": None,
            }
            with self.state_lock:
                g["volumes"][vol] = result
                g["bytes"]["copied_total"] += copied_bytes
                self.stats["intermediate_bytes_copied"] += copied_bytes
                self._gev_locked(
                    g,
                    f"{cn}快照完成：中间副本复制 {file_count} 个文件 / "
                    f"{copied_bytes:,} 字节，已提升为组快照",
                    "ok",
                )
                self._persist_locked()
        except Exception as exc:
            storage.discard_staging(gid, vol, self.meter)
            result = {
                "ok": False,
                "volume": vol,
                "volume_cn": cn,
                "duration_ms": round((time.monotonic() - t0) * 1000, 1),
                "injected": cfg["fail"],
                "error_code": "copy_error",
                "error": repr(exc),
                "bytes": 0,
                "files": 0,
            }
            with self.state_lock:
                g["volumes"][vol] = result
                self._gev_locked(g, f"{cn}快照复制异常：{exc!r}", "error")
                self._persist_locked()

    def _finalize_group(self, gid: str) -> None:
        with self.state_lock:
            g = self.groups[gid]
            vols = g["volumes"]
            failed_vols = [v for v in self.VOLUMES if not (vols.get(v) or {}).get("ok")]
            if failed_vols:
                names = "、".join(self.VOLUME_CN[v] for v in failed_vols)
                g["status"] = "failed"
                g["error_code"] = "volume_snapshot_failed"
                g["error"] = f"{'、'.join(failed_vols)} 快照失败（{names}），该组不可试读"
                g["readable"] = False
                self.stats["groups_failed"] += 1
                self._gev_locked(g, g["error"], "error")
                self._persist_locked()
                return

            target = g["pinned_version"]
            pin_rec = next((p for p in self.publishes if p["version"] == target), None)
            if pin_rec is None:
                self._fail_group(gid, "pin_record_missing", f"发布记录中找不到固定版本 {target}")
                return

            verification = storage.verify_group(
                gid, target, pin_rec["tiles"], pin_rec.get("index_sha256")
            )
            g["verification"] = verification
            g["bytes"]["snapshot_total"] = sum(
                int((vols[v] or {}).get("bytes", 0)) for v in self.VOLUMES
            )
            if not verification["ok"]:
                g["status"] = "failed"
                g["error_code"] = "consistency_verification_failed"
                g["error"] = "组副本校验失败：索引/瓦片未同时对应固定版本或哈希不一致"
                g["readable"] = False
                self.stats["groups_failed"] += 1
                self._gev_locked(g, f"{g['error']}；差异：{verification['mismatches'][:5]}", "error")
                self._persist_locked()
                return

            g["status"] = "completed"
            g["readable"] = True
            self.stats["groups_completed"] += 1
            self._gev_locked(
                g,
                f"快照组完成且校验通过：索引与 {verification['tiles_ok']} 张瓦片均对应 "
                f"{target}，可选中试读",
                "ok",
            )
            self._log(
                f"快照组 {gid} 完成（固定 {target}）；中间副本峰值 "
                f"{self.meter.peak:,} 字节",
                "ok",
            )
            self._persist_locked()

    def _fail_group(self, gid: str, code: str, message: str) -> None:
        g = self.groups.get(gid)
        if g is None:
            return
        g["status"] = "failed"
        g["error_code"] = code
        g["error"] = message
        g["readable"] = False
        self.stats["groups_failed"] += 1
        self._gev_locked(g, message, "error")
        # 若停写会话仍在（兜底），确保恢复
        s = self.stop
        if s is not None and s.group_id == gid and s.active:
            self._release_stop_locked(gid)
        self._persist_locked()

    # --------------------------- 查询 / 试读 --------------------------- #
    def get_group(self, gid: str) -> dict:
        with self.state_lock:
            g = self.groups.get(gid)
            if g is None:
                raise GroupNotFound(f"快照组 {gid} 不存在")
            return self._group_public_locked(g)

    def _group_public_locked(self, g: dict) -> dict:
        out = copy.deepcopy(g)
        s = self.stop
        if s is not None and s.group_id == g["id"] and s.active:
            out["stop"]["duration_ms_live"] = round(
                (time.monotonic() - s.started_mono) * 1000, 1
            )
            out["stop"]["rejected_writes"] = s.rejected_writes
        return out

    def _live_summary_locked(self) -> dict:
        rec = self._active_release_locked()
        if rec is None:
            return {"version": None, "published_at": None, "index_sha256": None,
                    "tile_count": 0}
        return {
            "version": rec["version"],
            "published_at": rec["published_at"],
            "index_sha256": rec["index_sha256"],
            "tile_count": rec["tile_count"],
        }

    def state(self) -> dict:
        with self.state_lock:
            stop_public = None
            if self.stop is not None:
                s = self.stop
                stop_public = {
                    "group_id": s.group_id,
                    "active": s.active,
                    "limit_s": s.limit_s,
                    "started_at": s.started_iso,
                    "deadline_at": s.deadline_iso,
                    "duration_ms": s.duration_ms,
                    "duration_ms_live": (
                        round((time.monotonic() - s.started_mono) * 1000, 1) if s.active else None
                    ),
                    "expired": s.expired,
                    "forced": s.forced,
                    "pinned": s.pinned,
                    "rejected_writes": s.rejected_writes,
                }
            return {
                "time": _now_iso(),
                "settings": dict(self.settings),
                "stop": stop_public,
                "live": self._live_summary_locked(),
                "volumes": {
                    "tiles": {
                        "name_cn": "瓦片卷（PVC: map-tiles-pvc）",
                        "path": str(config.TILES_ROOT),
                        "current": storage.read_current(config.TILES_ROOT),
                    },
                    "index": {
                        "name_cn": "索引卷（PVC: map-index-pvc）",
                        "path": str(config.INDEX_ROOT),
                        "current": storage.read_current(config.INDEX_ROOT),
                    },
                },
                "publishes": [
                    {k: v for k, v in p.items() if k not in ("tiles", "index")}
                    for p in copy.deepcopy(self.publishes)
                ],
                "groups": [
                    self._group_public_locked(self.groups[gid])
                    for gid in reversed(self.group_order)
                ],
                "events": list(self.events)[-120:],
                "stats": {**self.stats, **self.meter.snapshot()},
            }

    def live_index(self, version: str | None = None) -> dict:
        """在线索引；version 为空时取发布记录中的活动版本。"""
        with self.state_lock:
            if version is None:
                rec = self._active_release_locked()
                if rec is None:
                    raise LiveVersionNotFound("尚无任何完成的发布")
            else:
                rec = next((p for p in self.publishes if p["version"] == version), None)
                if rec is None:
                    raise LiveVersionNotFound(f"版本 {version} 不是已完成的发布")
            return {
                "version": rec["version"],
                "published_at": rec["published_at"],
                "index_sha256": rec["index_sha256"],
                "tile_count": rec["tile_count"],
                "index": copy.deepcopy(rec["index"]),
                "available_versions": [p["version"] for p in self.publishes],
            }

    def live_tile_path(self, rel: str, version: str | None = None) -> tuple[str, Path]:
        """返回 (版本, 路径)；用于“同版瓦片”读取。

        指定 version 时只允许读取该已完成发布的不可变版本树，即使期间又发布了
        新版，已取到索引的页面依然能按该 version 读完同版瓦片。
        """
        with self.state_lock:
            if version is None:
                rec = self._active_release_locked()
                if rec is None:
                    raise LiveVersionNotFound("尚无任何完成的发布")
                version = rec["version"]
            rec = next((p for p in self.publishes if p["version"] == version), None)
        if rec is None:
            raise LiveVersionNotFound(f"版本 {version} 不是已完成的发布")
        path = storage.resolve_release_tile(version, rel)
        if path is None or not path.is_file():
            raise LiveVersionNotFound(f"版本 {version} 中没有瓦片 {rel}")
        return version, path

    def trial_read(self, gid: str) -> dict:
        g = self.get_group(gid)
        if g["status"] != "completed" or not g["readable"]:
            raise GroupNotReadable(
                f"快照组 {gid} 状态为 {g['status']}"
                f"（{g.get('error_code') or '未完成'}），不可试读；旧的已完成快照组仍可使用"
            )
        target = g["pinned_version"]
        pin_rec = next((p for p in self.publishes if p["version"] == target), None)
        if pin_rec is None:
            raise GroupNotReadable(f"快照组 {gid} 固定版本 {target} 的发布记录缺失")

        index_path = storage.resolve_group_index(gid, target)
        if index_path is None or not index_path.is_file():
            raise GroupNotReadable(f"快照组 {gid} 内找不到索引副本")
        index_manifest = json.loads(index_path.read_text(encoding="utf-8"))

        # 瓦片清单同样取自该组副本内的索引（试读不回退读在线卷或记录数据）；
        # 记录中的哈希已在组完成时由 verify_group 对副本做过全量比对。
        tiles = [
            {
                "path": t["path"],
                "z": t["z"], "x": t["x"], "y": t["y"],
                "size": t["size"],
                "sha256": t["sha256"],
                "url": f"/api/groups/{gid}/tiles/{t['path']}",
            }
            for t in index_manifest["tiles"]
        ]
        with self.state_lock:
            live = self._live_summary_locked()
        # 对照列固定为本次试读开始时的在线版本；之后换版也不会混入新瓦片
        live_tile_base = (
            f"/api/live/versions/{live['version']}/tiles" if live["version"] else None
        )
        return {
            "group_id": gid,
            "pinned_version": target,
            "created_at": g["created_at"],
            "stop": g["stop"],
            "bytes": g["bytes"],
            "verification": g["verification"],
            "index": index_manifest,
            "tiles": tiles,
            "live": {
                **live,
                "tile_base": live_tile_base,
                "same_as_group": live["version"] == target,
            },
        }

    def readable_group_or_raise(self, gid: str) -> dict:
        g = self.get_group(gid)
        if g["status"] != "completed" or not g["readable"]:
            raise GroupNotReadable(
                f"快照组 {gid} 不可试读（{g.get('error_code') or g['status']}）"
            )
        return g

    def group_index_path(self, gid: str) -> Path:
        g = self.readable_group_or_raise(gid)
        path = storage.resolve_group_index(gid, g["pinned_version"])
        if path is None or not path.is_file():
            raise GroupNotReadable(f"快照组 {gid} 索引副本缺失")
        return path

    def group_tile_path(self, gid: str, rel: str) -> Path:
        g = self.readable_group_or_raise(gid)
        path = storage.resolve_group_tile(gid, g["pinned_version"], rel)
        if path is None or not path.is_file():
            raise GroupNotFound(f"快照组 {gid} 中没有瓦片 {rel}")
        return path
