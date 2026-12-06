#!/usr/bin/env python3
"""发布故障与换版一致性专项自测（补充 scripts/selftest.py 的场景）。

覆盖：
  A. 四种发布写盘故障（瓦片卷 / 半途 / 索引卷 / 发布记录）都返回 500，
     在线版本不变，失败版本目录不残留，发布记录不追加。
  B. 写盘进行中（slow_ms）两次并发读取旧版索引与瓦片，均 200 且哈希不变。
  C. 先取索引 Vn → 期间发布 Vn+1 → 再按索引里的 version 读完 85 张瓦片，
     每张哈希与旧索引一致；不带版本的读取才是新版。
  D. 发布记录提交失败后重启：仍用最后一次完成的发布；故障解除后再发版、
     再发起快照并试读通过。
  E. 旧版跨卷 current 错位（index 指针回退）不影响在线版本。

用法：
  python3 scripts/selftest_publish.py                 # 自起临时服务
  python3 scripts/selftest_publish.py --base-url http://localhost:8000
结果写 publish-selftest-report.json；退出码 0 表示全过。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import selftest  # noqa: E402  复用 Client / start_server / stop_server

RESULTS: list[dict] = []


def check(name: str, cond: bool, detail: str = "") -> bool:
    RESULTS.append({"name": name, "ok": bool(cond), "detail": detail})
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    return bool(cond)


def sweep_tiles(c, version: str, tiles: list[dict]) -> tuple[int, list[str]]:
    ok = 0
    bad: list[str] = []
    for entry in tiles:
        r = c.get(f"/api/live/versions/{version}/tiles/{entry['path']}")
        if r.status_code != 200 or hashlib.sha256(r.content).hexdigest() != entry["sha256"]:
            bad.append(entry["path"])
        else:
            ok += 1
    return ok, bad


def run(base_url: str | None) -> int:
    owned = False
    proc = None
    tmp = None
    logf = None
    data_dir = None
    if base_url:
        c = selftest.Client(base_url)
        c.get("/api/health", timeout=10).raise_for_status()
        print(f"使用外部服务：{base_url}")
    else:
        tmp = Path(tempfile.mkdtemp(prefix="gsb-publish-selftest-"))
        data_dir = tmp / "data"
        data_dir.mkdir(parents=True)
        proc, tmp, logf = selftest.start_server(data_dir)
        c = selftest.Client("http://127.0.0.1:8123")
        owned = True
        print(f"已启动临时服务，数据目录：{data_dir}")

    try:
        print("\n== A. 发布写盘故障 ==")
        base = c.post("/api/publish").json()["publish"]["version"]
        for fp, label in (
            ("tiles", "瓦片卷写入失败"),
            ("tiles_partial", "瓦片卷写到一半失败"),
            ("index", "索引卷写入失败"),
            ("record", "发布记录提交失败"),
        ):
            before = c.state()
            before_live = before["live"]["version"]
            before_pubs = [p["version"] for p in before["publishes"]]
            r = c.post("/api/publish", {"failpoint": fp})
            check(f"{label}：返回 500 publish_failed",
                  r.status_code == 500 and r.json().get("error_code") == "publish_failed",
                  f"status={r.status_code} {r.text[:120]}")
            after = c.state()
            check(f"{label}：在线版本不变", after["live"]["version"] == before_live,
                  f"live={after['live']['version']} want={before_live}")
            check(f"{label}：发布记录不追加",
                  [p["version"] for p in after["publishes"]] == before_pubs,
                  f"{[p['version'] for p in after['publishes']]}")
            if owned and data_dir:
                next_ver = f"v{len(before_pubs) + 1:04d}"
                check(f"{label}：两卷均无失败版本目录",
                      not (data_dir / "pvc-tiles" / "versions" / next_ver).exists()
                      and not (data_dir / "pvc-index" / "versions" / next_ver).exists(),
                      next_ver)

        check("四次失败后连续再发布成功", c.post("/api/publish").status_code == 201)
        st = c.state()
        check("在线版本前进到新发布", st["live"]["version"] != base, st["live"]["version"])
        check("失败计数 >= 4", st["stats"].get("publish_failures_total", 0) >= 4,
              str(st["stats"].get("publish_failures_total")))

        print("\n== B. 写盘期间旧版仍可打开 ==")
        old_bundle = c.get("/api/live/index").json()
        old_ver = old_bundle["version"]
        sample = old_bundle["index"]["tiles"][7]
        out = {}

        def bg_publish():
            out["resp"] = c.post("/api/publish", {"slow_ms": 1200})

        th = threading.Thread(target=bg_publish)
        th.start()
        time.sleep(0.4)
        during_state = c.state()
        check("慢写盘期间在线版本未提前切换", during_state["live"]["version"] == old_ver,
              f"live={during_state['live']['version']}")
        i_resp = c.get(f"/api/live/versions/{old_ver}/index")
        check("慢写盘期间旧版索引可读",
              i_resp.status_code == 200 and i_resp.json()["version"] == old_ver)
        t_resp = c.get(f"/api/live/versions/{old_ver}/tiles/{sample['path']}")
        check("慢写盘期间旧版瓦片可读且哈希不变",
              t_resp.status_code == 200
              and hashlib.sha256(t_resp.content).hexdigest() == sample["sha256"],
              sample["path"])
        th.join(timeout=20)
        new_ver = out["resp"].json()["publish"]["version"]
        check("慢写盘发布完成后才切换在线版本",
              c.state()["live"]["version"] == new_ver, new_ver)

        print("\n== C. 页面先取索引、期间换版、再读完同版瓦片 ==")
        page_bundle = c.get("/api/live/index").json()
        page_ver = page_bundle["version"]
        page_tiles = page_bundle["index"]["tiles"]
        r = c.post("/api/publish")
        check("索引取到后交错发布成功", r.status_code == 201, r.text[:120])
        switched = r.json()["publish"]["version"]
        check("在线索引已换到新版本",
              c.get("/api/live/index").json()["version"] == switched, switched)
        ok_count, bad = sweep_tiles(c, page_ver, page_tiles)
        check(f"换版后按旧 version 读完 {len(page_tiles)} 张同版瓦片",
              ok_count == len(page_tiles) and not bad,
              f"ok={ok_count}/{len(page_tiles)} bad={bad[:5]}")
        fresh = c.get(f"/api/live/versions/{switched}/index").json()
        ok_new, bad_new = sweep_tiles(c, switched, fresh["index"]["tiles"])
        check("新版按新 version 同样可读完",
              ok_new == len(fresh["index"]["tiles"]) and not bad_new,
              f"ok={ok_new}/{len(fresh['index']['tiles'])}")
        no_ver = c.get(f"/api/live/tiles/{page_tiles[3]['path']}")
        check("不带版本读取走当前在线版本",
              no_ver.status_code == 200
              and hashlib.sha256(no_ver.content).hexdigest()
              != page_tiles[3]["sha256"],
              page_tiles[3]["path"])

        print("\n== D. 发布记录失败后重启 ==")
        before_restart = c.state()["live"]["version"]
        r = c.post("/api/publish", {"failpoint": "record"})
        check("重启前记录提交失败返回 500", r.status_code == 500, str(r.status_code))
        if owned:
            selftest.stop_server(proc, logf)
            logf = None
            proc, tmp, logf = selftest.start_server(data_dir)
            restored = c.state()["live"]["version"]
            check("重启后仍用最后一次完成的发布",
                  restored == before_restart, f"{restored} want {before_restart}")
            pubs = c.state()["publishes"]
            check("重启后发布记录完整且无未提交版本",
                  len(pubs) == int(before_restart[1:]) and pubs[-1]["version"] == before_restart,
                  f"len={len(pubs)}")
            r = c.post("/api/publish")
            check("故障解除后重启仍可再发版", r.status_code == 201, r.text[:120])
            v_new = r.json()["publish"]["version"]
            check("重启后新版本号连续", v_new == f"v{int(before_restart[1:]) + 1:04d}", v_new)
            g = c.post("/api/groups", {
                "stop_limit_s": 5, "pin_delay_s": 0.1,
                "volumes": {"tiles": {"duration_s": 0.3},
                            "index": {"duration_s": 0.3}},
            })
            check("重启后可发起快照", g.status_code == 201, g.text[:120])
            gid = g.json()["group"]["id"]
            grec = c.wait_terminal(gid, timeout=15)
            check("重启后快照固定的是恢复后的最新发布",
                  grec["status"] == "completed" and grec["pinned_version"] == v_new,
                  f"{grec['status']} {grec['pinned_version']}")
            tr = c.get(f"/api/groups/{gid}/trial-read")
            check("重启后快照试读通过",
                  tr.status_code == 200 and tr.json()["trial_read"]["verification"]["ok"])
        else:
            print("  [SKIP] 外部服务模式无法重启服务；本组重启检查跳过")

        print("\n== E. 跨卷指针错位不回落 ==")
        if owned:
            live_before = c.state()["live"]["version"]
            other = [p["version"] for p in c.state()["publishes"] if p["version"] != live_before][-1]
            stale = {
                "version": other,
                "published_at": "stale",
                "index_path": f"versions/{other}/index.json",
                "index_sha256": "stale",
                "tile_count": 85,
            }
            (data_dir / "pvc-index" / "current.json").write_text(
                json.dumps(stale), encoding="utf-8")
            bundle = c.get("/api/live/index").json()
            check("index 卷 current 被改回旧版后在线仍按发布记录",
                  bundle["version"] == live_before, f"{bundle['version']} want {live_before}")
        else:
            print("  [SKIP] 外部服务模式无数据目录；本组跳过")

        report = {
            "base_url": c.base,
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
            "checks_total": len(RESULTS),
            "checks_passed": sum(1 for x in RESULTS if x["ok"]),
            "checks": RESULTS,
        }
        (ROOT / "publish-selftest-report.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"\n共 {report['checks_total']} 项，通过 {report['checks_passed']} 项；"
              "报告 publish-selftest-report.json")
        return 0 if report["checks_passed"] == report["checks_total"] else 1
    finally:
        if owned and proc is not None:
            selftest.stop_server(proc, logf)
        if owned and tmp is not None and "--keep-data" not in sys.argv:
            import shutil
            shutil.rmtree(tmp, ignore_errors=True)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default=None)
    args = ap.parse_args()
    try:
        return run(args.base_url)
    except Exception as exc:  # noqa: BLE001
        print(f"\n[PUBLISH-SELFTEST ERROR] {exc!r}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
