#!/usr/bin/env python3
"""端到端自测：用真实 HTTP 驱动 Flask 应用，验证三个必测场景。

两种运行方式：
  1) 自带临时数据目录启动服务（默认）：
       python3 scripts/selftest.py
  2) 对已通过 Docker Compose 启动的服务运行：
       python3 scripts/selftest.py --base-url http://localhost:8000

输出：控制台逐项 PASS/FAIL，并写 selftest-report.json。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]

CHECKS: list[dict] = []
TIMINGS: dict[str, float] = {}


def check(name: str, cond: bool, detail: str = "") -> bool:
    CHECKS.append({"name": name, "ok": bool(cond), "detail": detail})
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail and not cond else ""))
    return bool(cond)


class Client:
    def __init__(self, base: str):
        self.base = base.rstrip("/")

    def get(self, path: str, **kw):
        return requests.get(self.base + path, timeout=30, **kw)

    def post(self, path: str, body: dict | None = None, **kw):
        return requests.post(self.base + path, json=body or {}, timeout=60, **kw)

    def state(self) -> dict:
        return self.get("/api/state").json()

    def group(self, gid: str) -> dict:
        return self.get(f"/api/groups/{gid}").json()["group"]

    def wait_terminal(self, gid: str, timeout: float = 30.0) -> dict:
        t0 = time.monotonic()
        last = None
        while time.monotonic() - t0 < timeout:
            g = self.group(gid)
            last = g
            if g["status"] in ("completed", "failed"):
                TIMINGS[f"wait_terminal_{gid}_s"] = round(time.monotonic() - t0, 2)
                return g
            time.sleep(0.1)
        raise TimeoutError(f"group {gid} not terminal within {timeout}s; last={last}")

    def wait_stop_forced(self, timeout: float = 6.0) -> dict:
        t0 = time.monotonic()
        while time.monotonic() - t0 < timeout:
            s = self.state().get("stop")
            if s and not s["active"] and s.get("forced"):
                TIMINGS["deadline_client_observed_s"] = round(time.monotonic() - t0, 2)
                return s
            time.sleep(0.05)
        raise TimeoutError("stop was not force-resumed")


def start_server(data_dir: Path | None = None) -> tuple[subprocess.Popen, Path, object]:
    if data_dir is None:
        tmp = Path(tempfile.mkdtemp(prefix="gsb-selftest-"))
        data = tmp / "data"
        data.mkdir(parents=True)
    else:
        tmp = data_dir.parent
        data = data_dir
    log_path = tmp / f"server-{int(time.time() * 1000)}.log"
    logf = open(log_path, "wb")
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT)
    env["MAP_DATA_ROOT"] = str(data)
    env["PORT"] = "8123"
    env["HOST"] = "127.0.0.1"
    env["MAP_STOP_LIMIT_DEFAULT"] = "8"
    proc = subprocess.Popen(
        [sys.executable, "-m", "app.server"],
        cwd=str(ROOT), env=env, stdout=logf, stderr=subprocess.STDOUT,
    )
    base = "http://127.0.0.1:8123"
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            logf.close()
            print(log_path.read_text(errors="replace")[-4000:])
            raise RuntimeError("server process exited early")
        try:
            r = requests.get(base + "/api/health", timeout=2)
            if r.status_code == 200:
                break
        except requests.RequestException:
            time.sleep(0.3)
    else:
        proc.terminate()
        raise RuntimeError("server health timeout")
    return proc, tmp, logf


def stop_server(proc: subprocess.Popen, logf) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=8)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)
    try:
        logf.close()
    except OSError:
        pass



def tile_sha(client: Client, gid: str | None, rel: str) -> tuple[int, str, bytes]:
    url = f"/api/groups/{gid}/tiles/{rel}" if gid else f"/api/live/tiles/{rel}"
    r = client.get(url)
    r.raise_for_status()
    return len(r.content), hashlib.sha256(r.content).hexdigest(), r.content


def run(base_url: str | None, owned_data_dir: Path | None = None) -> int:
    owned = False
    proc = None
    tmpdir = None
    logf = None
    if base_url:
        c = Client(base_url)
        c.get("/api/health", timeout=10).raise_for_status()
        print(f"使用外部服务：{base_url}")
    else:
        proc, tmpdir, logf = start_server(owned_data_dir)
        c = Client("http://127.0.0.1:8123")
        owned = True
        print(f"已启动临时服务，数据目录：{tmpdir / 'data'}")

    try:
        # ------------------------------------------------------------------ #
        print("\n== 0. 发布两个基线版本 ==")
        r1 = c.post("/api/publish", {})
        check("首次发布 201", r1.status_code == 201, f"status={r1.status_code} body={r1.text[:200]}")
        v1 = r1.json()["publish"]["version"]
        r2 = c.post("/api/publish", {})
        v2 = r2.json()["publish"]["version"]
        check("第二次发布版本递增", v2 == f"v{int(v1[1:]) + 1:04d}", f"{v1} -> {v2}")
        st = c.state()
        check("在线瓦片卷 current 指向最新", st["volumes"]["tiles"]["current"]["version"] == v2)
        check("在线索引卷 current 指向最新", st["volumes"]["index"]["current"]["version"] == v2)

        # ------------------------------------------------------------------ #
        print("\n== 1. 旧组 G_OLD：正常双卷快照 + 试读基线 ==")
        t0 = time.monotonic()
        r = c.post("/api/groups", {
            "stop_limit_s": 5, "pin_delay_s": 0.1,
            "volumes": {
                "tiles": {"duration_s": 0.4, "fail": False},
                "index": {"duration_s": 0.4, "fail": False},
            },
        })
        check("创建旧快照组 201", r.status_code == 201, r.text[:200])
        g_old = r.json()["group"]["id"]
        g_old_rec = c.wait_terminal(g_old)
        TIMINGS["gold_group_total_s"] = round(time.monotonic() - t0, 2)
        check("旧组最终 completed", g_old_rec["status"] == "completed", g_old_rec.get("error", ""))
        check("旧组 readable=True", g_old_rec["readable"] is True)
        check("旧组两卷均成功",
              g_old_rec["volumes"]["tiles"]["ok"] and g_old_rec["volumes"]["index"]["ok"])
        tr = c.get(f"/api/groups/{g_old}/trial-read")
        check("旧组试读 200", tr.status_code == 200, tr.text[:200])
        tro = tr.json()["trial_read"]
        check("旧组固定版本=发起时最后完成发布", tro["pinned_version"] == v2,
              f"pinned={tro['pinned_version']} target={g_old_rec['target_version']}")
        check("旧组校验全部通过", tro["verification"]["ok"] is True,
              json.dumps(tro["verification"], ensure_ascii=False)[:400])
        rel0 = tro["tiles"][0]["path"]
        size, digest, _ = tile_sha(c, g_old, rel0)
        want = tro["tiles"][0]
        check("旧组瓦片字节与台账 SHA256 一致", digest == want["sha256"] and size == want["size"],
              f"{rel0} {digest[:12]} vs {want['sha256'][:12]}")
        ri = c.get(f"/api/groups/{g_old}/index")
        check("旧组索引路由返回组副本 index.json", ri.status_code == 200
              and ri.json()["version"] == v2)

        # ------------------------------------------------------------------ #
        print("\n== 2. 交错发布：G_A 固定 V3，停写中发布被拒，恢复后并发发布 V4 ==")
        v3 = c.post("/api/publish", {}).json()["publish"]["version"]
        check("交错前发布 V3", v3 == f"v{int(v2[1:]) + 1:04d}", v3)

        t0 = time.monotonic()
        r = c.post("/api/groups", {
            "stop_limit_s": 10, "pin_delay_s": 1.2,
            "volumes": {
                "tiles": {"duration_s": 2.0, "fail": False},
                "index": {"duration_s": 2.0, "fail": False},
            },
        })
        check("创建交错场景组 G_A 201", r.status_code == 201, r.text[:200])
        g_a = r.json()["group"]["id"]

        # 停写窗口内尝试发布 -> 必须 409
        rr = c.post("/api/publish", {})
        check("停写期间发布被拒绝(409 write_stopped)",
              rr.status_code == 409 and rr.json().get("error_code") == "write_stopped",
              f"status={rr.status_code} body={rr.text[:160]}")

        # 等待版本固定
        pinned = None
        for _ in range(80):
            g = c.group(g_a)
            if g["pinned_version"]:
                pinned = g["pinned_version"]
                break
            time.sleep(0.05)
        check("G_A 在固定阶段后 pin 为发起时最新 V3", pinned == v3, f"pinned={pinned} want={v3}")

        # 停写已结束、卷快照仍在后台跑（2s）：此时交错发布 V4 必须成功
        rv4 = c.post("/api/publish", {})
        check("写入恢复后、快照拷贝期间交错发布 V4 成功", rv4.status_code == 201, rv4.text[:160])
        v4 = rv4.json()["publish"]["version"]
        check("交错发布版本为 V4", v4 == f"v{int(v3[1:]) + 1:04d}", v4)

        g_a_rec = c.wait_terminal(g_a, timeout=25)
        TIMINGS["interleave_group_total_s"] = round(time.monotonic() - t0, 2)
        check("G_A 最终 completed", g_a_rec["status"] == "completed", g_a_rec.get("error", ""))
        stop_ms = g_a_rec["stop"]["duration_ms"] or 0
        check("停写时长被记录且约等于固定模拟耗时(1.2s)",
              900 <= stop_ms <= 2600, f"duration_ms={stop_ms}")
        check("停写未触发到点强制", g_a_rec["stop"]["capped"] is False)
        check("停写期间拦截计数 >=1", g_a_rec["stop"]["rejected_writes"] >= 1,
              f"rejected={g_a_rec['stop']['rejected_writes']}")

        tr_a = c.get(f"/api/groups/{g_a}/trial-read")
        check("G_A 试读 200", tr_a.status_code == 200, tr_a.text[:200])
        tra = tr_a.json()["trial_read"]
        check("G_A 索引/瓦片均对应 V3（发起时最后完成发布）",
              tra["pinned_version"] == v3 and tra["index"]["version"] == v3
              and tra["verification"]["ok"],
              f"pinned={tra['pinned_version']} ver_ok={tra['verification']['ok']}")

        # 组副本瓦片哈希 == V3 台账；同一瓦片在线当前已是 V4 且内容不同
        rel_a = tra["tiles"][10]["path"]
        size_a, sha_a, _ = tile_sha(c, g_a, rel_a)
        want_a = next(t for t in tra["tiles"] if t["path"] == rel_a)
        check("G_A 组副本瓦片哈希匹配 V3", sha_a == want_a["sha256"], f"{sha_a[:12]}")
        live_idx = c.get("/api/live/index").json()["index"]
        check("在线索引已前进到 V4", live_idx["version"] == v4, live_idx["version"])
        live_tile_entry = next(t for t in live_idx["tiles"] if t["path"] == rel_a)
        _, sha_live, _ = tile_sha(c, None, rel_a)
        check("在线瓦片对应 V4 且与 G_A 的 V3 内容不同",
              sha_live == live_tile_entry["sha256"] and sha_live != sha_a,
              f"group={sha_a[:10]} live={sha_live[:10]}")

        # ------------------------------------------------------------------ #
        print("\n== 3. 停写到期：上限 1s < 固定延迟 2.5s，版本未固定 -> 组不可读 ==")
        v5 = c.post("/api/publish", {}).json()["publish"]["version"]
        t0 = time.monotonic()
        r = c.post("/api/groups", {
            "stop_limit_s": 1.0, "pin_delay_s": 2.5,
            "volumes": {
                "tiles": {"duration_s": 0.5, "fail": False},
                "index": {"duration_s": 0.5, "fail": False},
            },
        })
        check("到期场景组 G_B 已创建", r.status_code == 201, r.text[:200])
        g_b = r.json()["group"]["id"]

        forced = c.wait_stop_forced(timeout=6)
        elapsed = time.monotonic() - t0
        check("截止定时器到点强制恢复写入", forced["forced"] is True and forced["active"] is False,
              f"stop={forced}")
        check("客户端观测到约 1s 到期（容差 0.7~2.2s）", 0.7 <= elapsed <= 2.2, f"elapsed={elapsed:.2f}s")

        # 到点后发布必须立即恢复可用
        rp = c.post("/api/publish", {})
        check("到点恢复后发布成功（写入恢复）", rp.status_code == 201, rp.text[:160])
        v6 = rp.json()["publish"]["version"]

        g_b_rec = c.wait_terminal(g_b, timeout=12)
        TIMINGS["expiry_group_total_s"] = round(time.monotonic() - t0, 2)
        check("G_B 失败", g_b_rec["status"] == "failed", g_b_rec.get("status"))
        check("失败原因为 version_not_pinned_by_deadline",
              g_b_rec["error_code"] == "version_not_pinned_by_deadline",
              f"code={g_b_rec['error_code']}")
        check("G_B 不可试读", g_b_rec["readable"] is False)
        rb = c.get(f"/api/groups/{g_b}/trial-read")
        check("G_B 试读返回 409 group_not_readable",
              rb.status_code == 409 and rb.json().get("error_code") == "group_not_readable",
              f"status={rb.status_code}")
        check("G_B 停写时长按上限记录（约 1000ms）",
              700 <= (g_b_rec["stop"]["duration_ms"] or 0) <= 2200,
              f"ms={g_b_rec['stop']['duration_ms']}")

        # 旧组照常可用
        ro = c.get(f"/api/groups/{g_old}/trial-read")
        check("到期失败后旧组 G_OLD 仍可试读且仍为 V2",
              ro.status_code == 200 and ro.json()["trial_read"]["pinned_version"] == v2)
        ra = c.get(f"/api/groups/{g_a}/trial-read")
        check("到期失败后交错组 G_A 仍可试读且仍为 V3",
              ra.status_code == 200 and ra.json()["trial_read"]["pinned_version"] == v3)

        # ------------------------------------------------------------------ #
        print("\n== 4. 单卷失败：索引卷注入失败，瓦片卷成功 ==")
        r = c.post("/api/groups", {
            "stop_limit_s": 5, "pin_delay_s": 0.15,
            "volumes": {
                "tiles": {"duration_s": 0.6, "fail": False},
                "index": {"duration_s": 0.6, "fail": True},
            },
        })
        check("单卷失败场景组 G_C 已创建", r.status_code == 201, r.text[:200])
        g_c = r.json()["group"]["id"]
        g_c_rec = c.wait_terminal(g_c, timeout=15)
        check("G_C 失败", g_c_rec["status"] == "failed", g_c_rec.get("error", ""))
        check("失败原因为 volume_snapshot_failed",
              g_c_rec["error_code"] == "volume_snapshot_failed", g_c_rec.get("error_code"))
        check("索引卷结果为注入失败",
              g_c_rec["volumes"]["index"] is not None
              and g_c_rec["volumes"]["index"]["ok"] is False
              and g_c_rec["volumes"]["index"].get("injected") is True)
        check("瓦片卷结果成功",
              g_c_rec["volumes"]["tiles"] is not None and g_c_rec["volumes"]["tiles"]["ok"] is True)
        rc = c.get(f"/api/groups/{g_c}/trial-read")
        check("G_C 试读返回 409", rc.status_code == 409, f"status={rc.status_code}")
        ro2 = c.get(f"/api/groups/{g_old}/trial-read")
        check("单卷失败后旧组 G_OLD 依旧可试读", ro2.status_code == 200)

        # ------------------------------------------------------------------ #
        print("\n== 5. 计量、隔离与路由安全 ==")
        st = c.state()
        peak = st["stats"]["peak_intermediate_bytes"]
        check("中间副本峰值字节 > 0（真实目录拷贝计量）", peak > 0, f"peak={peak:,}")
        check("G_C 成功卷拷贝字节已计入组记录",
              (g_c_rec["bytes"]["copied_total"] or 0) > 0,
              f"copied={g_c_rec['bytes']['copied_total']}")
        check("当前中间副本已释放（提升/清理后为 0）",
              st["stats"]["current_intermediate_bytes"] == 0,
              f"current={st['stats']['current_intermediate_bytes']}")
        check("全局事件流包含停写/失败/完成记录", len(st["events"]) >= 10, f"events={len(st['events'])}")

        # 路径穿越必须被拒绝
        trav = c.get(f"/api/groups/{g_old}/tiles/%2e%2e%2f%2e%2e%2f%2e%2e%2fetc%2fpasswd")
        check("组瓦片路径穿越被拒(4xx)", 400 <= trav.status_code < 500, f"status={trav.status_code}")
        ok_tile = c.get(f"/api/groups/{g_old}/tiles/{rel0}")
        check("合法组瓦片路由 200 且为 PNG",
              ok_tile.status_code == 200 and ok_tile.headers.get("Content-Type") == "image/png"
              and ok_tile.content[:8] == b"\x89PNG\r\n\x1a\n")
        bad_g = c.get("/api/groups/G9999/trial-read")
        check("不存在的组返回 404", bad_g.status_code == 404)

        # 组列表完整
        ids = [g["id"] for g in c.get("/api/groups").json()["groups"]]
        check("四个快照组均在列表中", {g_old, g_a, g_b, g_c} <= set(ids), f"ids={ids}")

        # ------------------------------------------------------------------ #
        # 6. 发布流程：写盘失败报错、旧版可读、发布记录失败重启恢复
        # ------------------------------------------------------------------ #
        print("\n== 6. 发布流程：两卷数据 + 发布记录两阶段提交 ==")
        st = c.state()
        live_before = st["live"]["version"]
        base_url_live = st["live"]

        def live_index_bundle():
            return c.get("/api/live/index").json()

        def live_tile_bytes(version, rel):
            r = c.get(f"/api/live/versions/{version}/tiles/{rel}")
            r.raise_for_status()
            return r.content

        # 6a. 各写盘故障点都必须返回错误，且在线版本不变
        for fp, label in (
            ("tiles", "瓦片卷写入失败"),
            ("tiles_partial", "瓦片卷写到一半失败"),
            ("index", "索引卷写入失败"),
            ("record", "发布记录提交失败"),
        ):
            r = c.post("/api/publish", {"failpoint": fp})
            check(f"{label} -> 500 publish_failed",
                  r.status_code == 500 and r.json().get("error_code") == "publish_failed",
                  f"status={r.status_code} body={r.text[:200]}")
            if owned and proc is not None:
                # 失败版本的目录不得残留（下一次发布不能复用被污染的数据）
                next_seq = len(c.state()["publishes"]) + 1
                failed_ver = f"v{next_seq:04d}"
                check(f"{label} 未留下失败版本目录",
                      not (tmpdir / "data" / "pvc-tiles" / "versions" / failed_ver).exists()
                      and not (tmpdir / "data" / "pvc-index" / "versions" / failed_ver).exists(),
                      f"version={failed_ver}")
                check(f"{label} 后发布记录未追加",
                      [p["version"] for p in c.state()["publishes"]][-1] == live_before,
                      f"publishes={[p['version'] for p in c.state()['publishes']]}")
            now_live = c.state()["live"]["version"]
            check(f"{label} 后在线版本仍为 {live_before}", now_live == live_before,
                  f"live={now_live}")

        # 6b. 故障解除后可以再发布，版本号不与失败尝试冲突
        r = c.post("/api/publish", {})
        check("故障解除后再发布成功", r.status_code == 201, r.text[:200])
        v7 = r.json()["publish"]["version"]
        expect_v7 = f"v{int(live_before[1:]) + 1:04d}"
        check("再次发布使用下一个空闲版本号", v7 == expect_v7, f"{v7} want {expect_v7}")
        check("发布成功后在线版本前进", c.state()["live"]["version"] == v7)
        check("失败尝试被计数", c.state()["stats"]["publish_failures_total"] >= 4,
              f"failures={c.state()['stats'].get('publish_failures_total')}")

        # 6c. 页面“先取索引、后换版、再读瓦片”：带 version 的读取必须同版
        idx_v7 = live_index_bundle()
        check("在线索引返回 version 字段", idx_v7.get("version") == v7 and
              idx_v7["index"]["version"] == v7, f"version={idx_v7.get('version')}")
        v8 = c.post("/api/publish", {}).json()["publish"]["version"]
        rel_v7 = idx_v7["index"]["tiles"][12]
        body_after_switch = live_tile_bytes(v7, rel_v7["path"])
        check("换版后按旧索引的 version 仍能读完同版瓦片",
              hashlib.sha256(body_after_switch).hexdigest() == rel_v7["sha256"],
              f"{rel_v7['path']}")
        check("换版后不带版本的在线瓦片返回新版",
              (lambda r: hashlib.sha256(r.content).hexdigest()
               != rel_v7["sha256"])(c.get(f"/api/live/tiles/{rel_v7['path']}")),
              "live tile should be new version")
        live_now = c.get("/api/live/index").json()
        check("换版后在线索引为 V8", live_now["version"] == v8, live_now["version"])
        stale = c.get("/api/live/versions/v9999/index")
        check("按未发布的版本读索引返回 404", stale.status_code == 404, f"status={stale.status_code}")

        # 6d. 写盘期间（slow_ms）旧版地图仍可打开
        sample_rel = live_now["index"]["tiles"][20]
        old_version = live_now["version"]
        result_box = {}
        import threading as _threading

        def publish_in_background():
            result_box["resp"] = c.post("/api/publish", {"slow_ms": 1200})

        th = _threading.Thread(target=publish_in_background)
        th.start()
        time.sleep(0.5)  # 发布已进入慢写盘阶段，尚未提交记录
        during = c.state()
        check("写盘进行中在线版本未提前切换", during["live"]["version"] == old_version,
              f"live={during['live']['version']} old={old_version}")
        tile_during = c.get(f"/api/live/versions/{old_version}/tiles/{sample_rel['path']}")
        check("写盘进行中旧版瓦片仍可打开且哈希不变",
              tile_during.status_code == 200
              and hashlib.sha256(tile_during.content).hexdigest() == sample_rel["sha256"],
              f"status={tile_during.status_code}")
        old_index_during = c.get(f"/api/live/versions/{old_version}/index")
        check("写盘进行中旧版索引仍可打开", old_index_during.status_code == 200
              and old_index_during.json()["version"] == old_version)
        th.join(timeout=20)
        v10 = result_box["resp"].json()["publish"]["version"]
        check("慢写盘发布完成后在线版本前进", c.state()["live"]["version"] == v10,
              f"live={c.state()['live']['version']} want={v10}")

        v_after_restart_global = {"version": ""}

        # 6e. 发布记录提交失败后重启：仍用最后一次完成的发布，且可再发版
        r = c.post("/api/publish", {"failpoint": "record"})
        check("重启前注入发布记录失败返回 500", r.status_code == 500, f"status={r.status_code}")
        v_before_restart = c.state()["live"]["version"]
        if owned and proc is not None:
            stop_server(proc, logf)
            logf = None
            proc, tmpdir, logf = start_server(tmpdir / "data")
            after = c.state()["live"]["version"]
            check(f"发布记录失败后重启仍用最后一次完成发布 {v_before_restart}",
                  after == v_before_restart, f"live={after}")
            hist = [p["version"] for p in c.state()["publishes"]]
            check("重启后发布历史不含未提交版本",
                  len(hist) == int(v_before_restart[1:]) and hist[-1] == v_before_restart,
                  f"hist={hist}")
            r = c.post("/api/publish", {})
            check("故障解除后重启仍可再发版", r.status_code == 201, r.text[:200])
            v_after_restart = r.json()["publish"]["version"]
            v_after_restart_global["version"] = v_after_restart
            check("重启后再发版版本号继续递增",
                  v_after_restart == f"v{int(v_before_restart[1:]) + 1:04d}", v_after_restart)

            # 重启后快照组可以按恢复的最后发布固定版本
            r = c.post("/api/groups", {
                "stop_limit_s": 5, "pin_delay_s": 0.1,
                "volumes": {"tiles": {"duration_s": 0.3, "fail": False},
                            "index": {"duration_s": 0.3, "fail": False}},
            })
            check("重启后可发起快照组", r.status_code == 201, r.text[:200])
            g_restart = r.json()["group"]["id"]
            g_restart_rec = c.wait_terminal(g_restart, timeout=15)
            check("重启后快照组完成并固定最新已完成发布",
                  g_restart_rec["status"] == "completed"
                  and g_restart_rec["pinned_version"] == v_after_restart,
                  f"status={g_restart_rec['status']} pinned={g_restart_rec['pinned_version']}"
                  f" want={v_after_restart}")
            tr_r = c.get(f"/api/groups/{g_restart}/trial-read")
            check("重启后快照组可试读且校验通过",
                  tr_r.status_code == 200 and tr_r.json()["trial_read"]["verification"]["ok"])

        # 6f. 跨卷错版指针防回退：把 index 卷 current 强行改回旧版，
        #     在线读图仍以发布记录为准，不会被旧指针带回去
        if owned and proc is not None:
            wrong = {"version": v7, "published_at": "stale",
                     "index_path": f"versions/{v7}/index.json",
                     "index_sha256": "stale", "tile_count": 85}
            (tmpdir / "data" / "pvc-index" / "current.json").write_text(
                json.dumps(wrong), encoding="utf-8")
            live_after_wrong_pointer = c.get("/api/live/index").json()["version"]
        check("跨卷 current 错位不影响在线索引版本",
              live_after_wrong_pointer == c.state()["live"]["version"],
              f"live={live_after_wrong_pointer}")

        # 汇总实测数据
        report = {
            "base_url": c.base,
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
            "checks_total": len(CHECKS),
            "checks_passed": sum(1 for x in CHECKS if x["ok"]),
            "timings_s": TIMINGS,
            "versions": {"v1": v1, "v2": v2, "v3": v3, "v4": v4, "v5": v5, "v6": v6,
                         "after_failures": v7,
                         "recovery": v_after_restart_global["version"]},
            "groups": {
                g_old: {"status": g_old_rec["status"], "pinned": g_old_rec["pinned_version"],
                        "stop_ms": g_old_rec["stop"]["duration_ms"], "readable": True},
                g_a: {"status": g_a_rec["status"], "pinned": g_a_rec["pinned_version"],
                      "stop_ms": g_a_rec["stop"]["duration_ms"],
                      "rejected": g_a_rec["stop"]["rejected_writes"]},
                g_b: {"status": g_b_rec["status"], "code": g_b_rec["error_code"],
                      "stop_ms": g_b_rec["stop"]["duration_ms"]},
                g_c: {"status": g_c_rec["status"], "code": g_c_rec["error_code"],
                      "index_ok": g_c_rec["volumes"]["index"]["ok"],
                      "tiles_ok": g_c_rec["volumes"]["tiles"]["ok"]},
            },
            "peak_intermediate_bytes": peak,
            "publish_failures": st["stats"].get("publish_failures_total", 0),
            "live_version": st["live"]["version"],
            "checks": CHECKS,
        }
        out = ROOT / "selftest-report.json"
        out.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"\n报告已写入 {out}")
        return 0 if all(x["ok"] for x in CHECKS) else 1
    finally:
        if owned and proc is not None:
            stop_server(proc, logf)
        elif logf is not None:
            logf.close()
        if tmpdir is not None and "--keep-data" not in sys.argv:
            shutil.rmtree(tmpdir, ignore_errors=True)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default=None, help="测试已运行的 Compose/Flask 服务")
    parser.add_argument("--keep-data", action="store_true", help="保留临时数据目录（调试）")
    args = parser.parse_args()
    try:
        return run(args.base_url)
    except Exception as exc:  # noqa: BLE001
        print(f"\n[SELFTEST ERROR] {exc!r}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
