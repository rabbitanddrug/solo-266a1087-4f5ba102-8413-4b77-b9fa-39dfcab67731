"""Flask 入口：镜像卷掉盘在线补写演练网页。"""

from __future__ import annotations

import os

from flask import Flask, jsonify, render_template, request

from storage import MirrorError, MirrorVolume


def _resolve_data_dir() -> str:
    data_dir = os.environ.get("DATA_DIR")
    if data_dir:
        return data_dir

    # 容器中 Dockerfile/compose 会显式设置 DATA_DIR=/data。
    # 未设置环境变量且无权创建 /data 时（例如普通用户跑测试），回退到项目内 data/。
    try:
        os.makedirs("/data", exist_ok=True)
        with open(os.path.join("/data", ".write-test"), "wb"):
            pass
        os.remove(os.path.join("/data", ".write-test"))
        return "/data"
    except OSError:
        return os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")


DATA_DIR = _resolve_data_dir()

app = Flask(__name__)
volume = MirrorVolume(DATA_DIR)


@app.errorhandler(MirrorError)
def handle_mirror_error(err: MirrorError):
    return jsonify({"error": str(err)}), 400


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/api/state")
def get_state():
    return jsonify(volume.state())


@app.post("/api/write")
def write_block():
    payload = request.get_json(silent=True) or {}
    index = payload.get("index")
    data = payload.get("data", "")
    return jsonify(volume.write_primary(_as_int(index), data))


@app.post("/api/read")
def read_block():
    payload = request.get_json(silent=True) or {}
    index = payload.get("index")
    target = payload.get("target", "primary")
    return jsonify(volume.read_block(_as_int(index), target))


@app.post("/api/disconnect")
def disconnect():
    return jsonify(volume.disconnect_secondary())


@app.post("/api/reconnect")
def reconnect():
    return jsonify(volume.reconnect_secondary())


@app.post("/api/delay")
def set_delay():
    payload = request.get_json(silent=True) or {}
    return jsonify(volume.set_delay(_as_int(payload.get("delay_ms"))))


@app.post("/api/reset")
def reset():
    return jsonify(volume.reset())


def _as_int(value) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        raise MirrorError("参数必须是整数")


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, threaded=True)
