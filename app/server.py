"""Flask 路由：演练页 + 发布/快照/试读 API + 在线地图与组副本文件服务。"""
from __future__ import annotations


from flask import Flask, jsonify, render_template, request, send_file

from . import config
from .engine import DrillEngine, DrillError


def create_app() -> Flask:
    app = Flask(
        __name__,
        template_folder="templates",
        static_folder="static",
    )
    app.json.ensure_ascii = False
    engine = DrillEngine()
    app.extensions["drill_engine"] = engine

    # ------------------------------------------------------------------ #
    # 页面与健康检查
    # ------------------------------------------------------------------ #
    @app.get("/")
    def index_page():
        return render_template("index.html")

    @app.get("/api/health")
    def health():
        return jsonify({
            "ok": True,
            "service": "map-snapshot-drill",
            "tiles_root": str(config.TILES_ROOT),
            "index_root": str(config.INDEX_ROOT),
            "state_dir": str(config.STATE_DIR),
        })

    # ------------------------------------------------------------------ #
    # 总状态
    # ------------------------------------------------------------------ #
    @app.get("/api/state")
    def api_state():
        return jsonify(engine.state())

    @app.post("/api/settings")
    def api_settings():
        body = request.get_json(silent=True) or {}
        settings = engine.update_settings(body)
        return jsonify({"ok": True, "settings": settings})

    # ------------------------------------------------------------------ #
    # 发布新版地图（写两个 PVC）
    # ------------------------------------------------------------------ #
    @app.post("/api/publish")
    def api_publish():
        body = request.get_json(silent=True) or {}
        slow_ms = body.get("slow_ms", 0)
        failpoint = body.get("failpoint")
        record = engine.publish(slow_ms=slow_ms, failpoint=failpoint)
        return jsonify({"ok": True, "publish": record}), 201

    # ------------------------------------------------------------------ #
    # 双卷快照组
    # ------------------------------------------------------------------ #
    @app.post("/api/groups")
    def api_create_group():
        body = request.get_json(silent=True) or {}
        group = engine.create_group(body)
        return jsonify({"ok": True, "group": group}), 201

    @app.get("/api/groups")
    def api_list_groups():
        return jsonify({"groups": engine.state()["groups"]})

    @app.get("/api/groups/<gid>")
    def api_get_group(gid: str):
        return jsonify({"group": engine.get_group(gid)})

    @app.get("/api/groups/<gid>/trial-read")
    def api_trial_read(gid: str):
        bundle = engine.trial_read(gid)
        return jsonify({"ok": True, "trial_read": bundle})

    @app.get("/api/groups/<gid>/index")
    def api_group_index(gid: str):
        path = engine.group_index_path(gid)
        return send_file(path, mimetype="application/json; charset=utf-8")

    @app.get("/api/groups/<gid>/tiles/<path:rel>")
    def api_group_tile(gid: str, rel: str):
        path = engine.group_tile_path(gid, rel)
        return send_file(path, mimetype="image/png", max_age=0)

    # ------------------------------------------------------------------ #
    # 在线地图服务：以发布记录中的活动版本为准
    #
    # /api/live/index 返回的索引带有 version；页面随后应使用
    # /api/live/versions/<version>/tiles/... 读取同一版瓦片。
    # 不带版本的 /api/live/tiles/... 只在请求瞬间取活动版本，适合单张读取；
    # 批量读图必须带版本，否则换版后可能混用两版索引/瓦片。
    # ------------------------------------------------------------------ #
    @app.get("/api/live/index")
    def api_live_index():
        bundle = engine.live_index()
        return jsonify({
            "ok": True,
            "version": bundle["version"],
            "pointer": {
                "version": bundle["version"],
                "published_at": bundle["published_at"],
                "index_sha256": bundle["index_sha256"],
                "tile_count": bundle["tile_count"],
            },
            "available_versions": bundle["available_versions"],
            "index": bundle["index"],
        })

    @app.get("/api/live/versions/<version>/index")
    def api_live_version_index(version: str):
        bundle = engine.live_index(version)
        return jsonify({
            "ok": True,
            "version": bundle["version"],
            "pointer": {
                "version": bundle["version"],
                "published_at": bundle["published_at"],
                "index_sha256": bundle["index_sha256"],
                "tile_count": bundle["tile_count"],
            },
            "index": bundle["index"],
        })

    @app.get("/api/live/versions/<version>/tiles/<path:rel>")
    def api_live_version_tile(version: str, rel: str):
        _version, path = engine.live_tile_path(rel, version)
        return send_file(path, mimetype="image/png", max_age=0)

    @app.get("/api/live/tiles/<path:rel>")
    def api_live_tile(rel: str):
        _version, path = engine.live_tile_path(rel)
        resp = send_file(path, mimetype="image/png", max_age=0)
        resp.headers["X-Map-Version"] = _version
        return resp

    # ------------------------------------------------------------------ #
    # 错误处理
    # ------------------------------------------------------------------ #
    @app.errorhandler(DrillError)
    def handle_drill_error(exc: DrillError):
        return jsonify({"ok": False, "error": str(exc), "error_code": exc.code}), exc.status

    @app.errorhandler(404)
    def handle_404(exc):
        if request.path.startswith("/api/"):
            return jsonify({"ok": False, "error": "not found", "error_code": "not_found"}), 404
        return jsonify({"ok": False, "error": "not found"}), 404

    @app.errorhandler(405)
    def handle_405(exc):
        return jsonify({"ok": False, "error": "method not allowed", "error_code": "method_not_allowed"}), 405

    return app


app = create_app()


if __name__ == "__main__":
    app.run(host=config.HOST, port=config.PORT, threaded=True)
