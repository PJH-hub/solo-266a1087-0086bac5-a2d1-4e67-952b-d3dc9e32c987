#!/usr/bin/env python3
"""炉温记录 / 卷交接服务（仅依赖 Python 标准库）。

落盘模型（DATA_DIR，容器内 /data）:
  handovers.jsonl            全局 append-only 交接台账（fsync）
  volumes/vol-000001/
      records.csv            该卷全部已确认记录（质检直接读取）
      volume.json            卷元数据（封卷状态等）
      handover_receipt.json  封卷回执（ack 后生成）

耐久性约定:
  * 每条记录写 CSV -> flush -> fsync 后才返回记录号；
  * 封卷意图先 append 台账并 fsync，再创建新卷，重启按台账对账；
  * 重启修复无换行的撕裂尾行，已确认记录恰好保留一份；
  * 下一号 = max(各卷 CSV 最大记录号, 台账分界号) + 1，旧卷目录取走也不影响发号。
"""

from __future__ import annotations

import csv
import io
import json
import os
import signal
import sys
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

DATA_DIR = os.environ.get("DATA_DIR", os.path.join(os.getcwd(), "data"))
VOLUMES_DIR = os.path.join(DATA_DIR, "volumes")
LEDGER_PATH = os.path.join(DATA_DIR, "handovers.jsonl")
CSV_HEADER = ["record_no", "furnace_id", "sampled_at", "temperature"]
MAX_BODY_BYTES = 1 * 1024 * 1024


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write_json(path: str, obj: dict) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    fsync_dir(os.path.dirname(path))


def volume_id(seq: int) -> str:
    return "vol-%06d" % seq


def volume_seq(vid: str) -> int:
    return int(vid.split("-", 1)[1])


class Store:
    """所有变更方法都在同一把锁内串行化。"""

    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        self.volumes_dir = os.path.join(data_dir, "volumes")
        self.ledger_path = os.path.join(data_dir, "handovers.jsonl")
        self.lock = threading.RLock()
        self.volumes: dict[str, dict] = {}      # vid -> 内存元数据
        self.handovers: dict[str, dict] = {}    # handover_id -> 台账状态
        self.active_id: str | None = None
        self.next_no = 1

    # ---------- 基础落盘 ----------

    def _ledger_append(self, event: dict) -> None:
        with open(self.ledger_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(event, ensure_ascii=False) + "\n")
            f.flush()
            os.fsync(f.fileno())
        fsync_dir(self.data_dir)

    def _volume_path(self, vid: str, name: str) -> str:
        return os.path.join(self.volumes_dir, vid, name)

    def _create_volume(self, vid: str, created_at: str | None = None) -> dict:
        vdir = os.path.join(self.volumes_dir, vid)
        os.makedirs(vdir, exist_ok=True)
        csv_path = os.path.join(vdir, "records.csv")
        if not os.path.exists(csv_path):
            with open(csv_path, "wb") as f:
                f.write((",".join(CSV_HEADER) + "\n").encode("utf-8"))
                f.flush()
                os.fsync(f.fileno())
        meta = {
            "volume_id": vid,
            "created_at": created_at or utc_now_iso(),
            "sealed": False,
            "sealed_at": None,
            "handover_id": None,
        }
        atomic_write_json(os.path.join(vdir, "volume.json"), meta)
        fsync_dir(self.volumes_dir)
        fsync_dir(self.data_dir)
        self.volumes[vid] = dict(meta, last_record_no=0, record_count=0)
        return self.volumes[vid]

    def _append_record(self, vid: str, record_no: int, furnace_id: str,
                       sampled_at: str, temperature: float) -> None:
        buf = io.StringIO()
        csv.writer(buf).writerow([record_no, furnace_id, sampled_at, temperature])
        line = buf.getvalue().encode("utf-8")
        csv_path = self._volume_path(vid, "records.csv")
        with open(csv_path, "ab") as f:
            f.write(line)
            f.flush()
            os.fsync(f.fileno())
        meta = self.volumes[vid]
        meta["last_record_no"] = record_no
        meta["record_count"] += 1

    def _seal(self, vid: str, handover_id: str, sealed_at: str) -> None:
        meta = self.volumes[vid]
        meta.update(sealed=True, sealed_at=sealed_at, handover_id=handover_id)
        atomic_write_json(self._volume_path(vid, "volume.json"),
                          {k: meta[k] for k in ("volume_id", "created_at", "sealed",
                                                "sealed_at", "handover_id")})

    def _write_receipt(self, vid: str, handover: dict) -> None:
        receipt = {
            "handover_id": handover["handover_id"],
            "old_volume_id": handover["old_volume_id"],
            "last_record_no": handover["last_record_no"],
            "sealed_at": handover["sealed_at"],
            "acked_at": handover.get("acked_at"),
        }
        atomic_write_json(self._volume_path(vid, "handover_receipt.json"), receipt)

    # ---------- 启动恢复 ----------

    def _read_ledger(self) -> list[dict]:
        os.makedirs(self.data_dir, exist_ok=True)
        if not os.path.exists(self.ledger_path):
            open(self.ledger_path, "ab").close()
            fsync_dir(self.data_dir)
            return []
        events: list[dict] = []
        good_bytes = 0
        with open(self.ledger_path, "rb") as f:
            raw = f.read()
        for line in raw.splitlines(keepends=True):
            try:
                events.append(json.loads(line.decode("utf-8")))
                good_bytes += len(line)
            except (ValueError, UnicodeDecodeError):
                break  # 撕裂的台账尾行，丢弃
        if good_bytes < len(raw):
            with open(self.ledger_path, "r+b") as f:
                f.truncate(good_bytes)
                f.flush()
                os.fsync(f.fileno())
        return events

    def _repair_csv(self, vid: str) -> tuple[int, int]:
        """修复撕裂尾行，返回 (记录条数, 最大记录号)。"""
        csv_path = self._volume_path(vid, "records.csv")
        if not os.path.exists(csv_path):
            return 0, 0
        with open(csv_path, "rb") as f:
            raw = f.read()
        lines = raw.splitlines(keepends=True)
        valid_len = 0
        count = 0
        max_no = 0
        for idx, line in enumerate(lines):
            # 换行符是行提交标记：末尾无换行说明写入在崩溃中被撕裂，
            # 即使内容恰好能解析也必须丢弃，避免半截数据被当成已确认记录。
            if not line.endswith(b"\n"):
                break
            if idx == 0:
                valid_len = len(line)  # 表头
                continue
            try:
                row = next(csv.reader(io.StringIO(line.decode("utf-8"))))
                if len(row) != 4:
                    raise ValueError
                no = int(row[0])
            except (ValueError, UnicodeDecodeError):
                break  # 内容损坏
            count += 1
            max_no = max(max_no, no)
            valid_len += len(line)
        if valid_len < len(raw):
            with open(csv_path, "r+b") as f:
                f.truncate(valid_len)
                f.flush()
                os.fsync(f.fileno())
        return count, max_no

    def recover(self) -> None:
        with self.lock:
            os.makedirs(self.volumes_dir, exist_ok=True)
            events = self._read_ledger()

            existing = sorted(
                d for d in os.listdir(self.volumes_dir)
                if d.startswith("vol-") and os.path.isdir(
                    os.path.join(self.volumes_dir, d))
            )
            max_seq = 0
            max_no = 0
            for vid in existing:
                seq = volume_seq(vid)
                max_seq = max(max_seq, seq)
                count, last_no = self._repair_csv(vid)
                max_no = max(max_no, last_no)
                meta_path = self._volume_path(vid, "volume.json")
                if os.path.exists(meta_path):
                    with open(meta_path, encoding="utf-8") as f:
                        meta = json.load(f)
                else:
                    meta = {"volume_id": vid, "created_at": None,
                            "sealed": False, "sealed_at": None,
                            "handover_id": None}
                self.volumes[vid] = dict(
                    meta, last_record_no=last_no, record_count=count)

            # 按台账对账：补齐缺失的新卷、修正封卷状态
            for ev in events:
                if ev.get("event") != "handover_requested":
                    continue
                hid = ev["handover_id"]
                old_vid = ev["old_volume_id"]
                new_vid = ev["new_volume_id"]
                max_seq = max(max_seq, volume_seq(new_vid))
                max_no = max(max_no, int(ev["last_record_no"]))
                self.handovers[hid] = {
                    "handover_id": hid,
                    "old_volume_id": old_vid,
                    "new_volume_id": new_vid,
                    "last_record_no": int(ev["last_record_no"]),
                    "sealed_at": ev.get("ts"),
                    "acked_at": None,
                    "acked": False,
                }
                if old_vid in self.volumes and not self.volumes[old_vid]["sealed"]:
                    self._seal(old_vid, hid, ev.get("ts") or utc_now_iso())
                if new_vid not in self.volumes:
                    self._create_volume(new_vid, created_at=ev.get("ts"))

            for ev in events:
                if ev.get("event") != "handover_acked":
                    continue
                hid = ev["handover_id"]
                handover = self.handovers.get(hid)
                if not handover or handover["acked"]:
                    continue
                handover["acked"] = True
                handover["acked_at"] = ev.get("ts")
                old_vid = handover["old_volume_id"]
                if old_vid in self.volumes:
                    self._write_receipt(old_vid, handover)

            # 确定活动卷：唯一未封卷的卷；没有就按台账序号新建
            unsealed = [v for v in self.volumes.values() if not v["sealed"]]
            if unsealed:
                self.active_id = max(unsealed, key=lambda v: volume_seq(v["volume_id"]))[
                    "volume_id"]
            else:
                next_seq = max_seq + 1 if (max_seq or self.volumes) else 1
                self.active_id = volume_id(next_seq)
                if self.active_id not in self.volumes:
                    self._create_volume(self.active_id)

            self.next_no = max_no + 1

    # ---------- 业务操作 ----------

    def add_record(self, furnace_id: str, temperature: float,
                   sampled_at: str | None) -> dict:
        with self.lock:
            vid = self.active_id
            record_no = self.next_no
            sampled_at = sampled_at or utc_now_iso()
            self._append_record(vid, record_no, furnace_id, sampled_at, temperature)
            self.next_no += 1
            return {
                "record_no": record_no,
                "volume_id": vid,
                "furnace_id": furnace_id,
                "sampled_at": sampled_at,
                "temperature": temperature,
            }

    def request_handover(self, handover_id: str) -> tuple[dict, bool]:
        """返回 (交接单视图, 是否本次新建)。重提沿用原分界。"""
        with self.lock:
            existing = self.handovers.get(handover_id)
            if existing:
                return dict(existing), False

            old_vid = self.active_id
            old_meta = self.volumes[old_vid]
            last_no = old_meta["last_record_no"]
            new_seq = max(
                (volume_seq(v) for v in self.volumes),
                default=0) + 1
            new_vid = volume_id(new_seq)
            ts = utc_now_iso()

            # 先落台账（崩溃也不会丢分界），再动卷目录
            self._ledger_append({
                "event": "handover_requested",
                "ts": ts,
                "handover_id": handover_id,
                "old_volume_id": old_vid,
                "new_volume_id": new_vid,
                "last_record_no": last_no,
            })
            self._seal(old_vid, handover_id, ts)
            self._create_volume(new_vid, created_at=ts)
            self.active_id = new_vid
            view = {
                "handover_id": handover_id,
                "old_volume_id": old_vid,
                "new_volume_id": new_vid,
                "last_record_no": last_no,
                "sealed_at": ts,
                "acked_at": None,
                "acked": False,
            }
            self.handovers[handover_id] = view
            return dict(view), True

    def ack_handover(self, handover_id: str) -> dict:
        with self.lock:
            handover = self.handovers.get(handover_id)
            if not handover:
                raise KeyError(handover_id)
            if not handover["acked"]:
                ts = utc_now_iso()
                self._ledger_append({
                    "event": "handover_acked",
                    "ts": ts,
                    "handover_id": handover_id,
                })
                handover["acked"] = True
                handover["acked_at"] = ts
                old_vid = handover["old_volume_id"]
                if old_vid in self.volumes:
                    self._write_receipt(old_vid, handover)
            return dict(handover)

    def list_volumes(self) -> list[dict]:
        with self.lock:
            out = []
            for vid in sorted(self.volumes):
                m = self.volumes[vid]
                out.append({
                    "volume_id": vid,
                    "sealed": m["sealed"],
                    "active": vid == self.active_id,
                    "handover_id": m.get("handover_id"),
                    "record_count": m["record_count"],
                    "last_record_no": m["last_record_no"],
                })
            return out

    def get_volume(self, vid: str) -> dict | None:
        with self.lock:
            m = self.volumes.get(vid)
            if not m:
                return None
            return {
                "volume_id": vid,
                "created_at": m.get("created_at"),
                "sealed": m["sealed"],
                "active": vid == self.active_id,
                "sealed_at": m.get("sealed_at"),
                "handover_id": m.get("handover_id"),
                "record_count": m["record_count"],
                "last_record_no": m["last_record_no"],
            }

    def read_csv(self, vid: str) -> bytes | None:
        with self.lock:
            path = self._volume_path(vid, "records.csv")
            if not os.path.exists(path):
                return None
            with open(path, "rb") as f:
                return f.read()

    def get_handover(self, handover_id: str) -> dict | None:
        with self.lock:
            h = self.handovers.get(handover_id)
            return dict(h) if h else None


# ---------------- HTTP 层 ----------------

class Handler(BaseHTTPRequestHandler):
    server_version = "FurnaceLog/1.0"

    @property
    def store(self) -> Store:
        return self.server.store  # type: ignore[attr-defined]

    def log_message(self, fmt: str, *args) -> None:
        sys.stderr.write("[%s] %s\n" % (utc_now_iso(), fmt % args))

    def _send_json(self, status: int, obj) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_bytes(self, status: int, body: bytes, ctype: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        if length > MAX_BODY_BYTES:
            raise ValueError("请求体过大")
        raw = self.rfile.read(length)
        obj = json.loads(raw.decode("utf-8"))
        if not isinstance(obj, dict):
            raise ValueError("JSON 必须是对象")
        return obj

    def do_GET(self) -> None:
        path = urlparse(self.path).path.rstrip("/") or "/"
        try:
            if path == "/health":
                self._send_json(200, {"status": "ok",
                                      "active_volume": self.store.active_id,
                                      "next_record_no": self.store.next_no})
            elif path == "/":
                self._send_json(200, {
                    "service": "furnace-log",
                    "endpoints": [
                        "POST /records",
                        "POST /handovers",
                        "POST /handovers/{handover_id}/ack",
                        "GET  /handovers/{handover_id}",
                        "GET  /volumes",
                        "GET  /volumes/{volume_id}",
                        "GET  /volumes/{volume_id}/records",
                        "GET  /health",
                    ],
                })
            elif path == "/volumes":
                self._send_json(200, {"volumes": self.store.list_volumes()})
            elif path.startswith("/volumes/") and path.endswith("/records"):
                vid = path[len("/volumes/"):-len("/records")]
                data = self.store.read_csv(vid)
                if data is None:
                    self._send_json(404, {"error": "卷不存在", "volume_id": vid})
                else:
                    self._send_bytes(200, data, "text/csv; charset=utf-8")
            elif path.startswith("/volumes/"):
                vid = path[len("/volumes/"):]
                meta = self.store.get_volume(vid)
                if meta is None:
                    self._send_json(404, {"error": "卷不存在", "volume_id": vid})
                else:
                    self._send_json(200, meta)
            elif path.startswith("/handovers/"):
                hid = path[len("/handovers/"):]
                h = self.store.get_handover(hid)
                if h is None:
                    self._send_json(404, {"error": "交接单不存在",
                                          "handover_id": hid})
                else:
                    self._send_json(200, h)
            else:
                self._send_json(404, {"error": "未知路径", "path": path})
        except Exception as exc:  # noqa: BLE001
            self._send_json(500, {"error": "内部错误", "detail": str(exc)})

    def do_POST(self) -> None:
        path = urlparse(self.path).path.rstrip("/") or "/"
        try:
            if path == "/records":
                payload = self._read_json()
                furnace_id = payload.get("furnace_id")
                temperature = payload.get("temperature")
                sampled_at = payload.get("sampled_at")
                if not isinstance(furnace_id, str) or not furnace_id.strip():
                    raise ValueError("furnace_id 必须是非空字符串")
                if isinstance(temperature, bool) or not isinstance(
                        temperature, (int, float)):
                    raise ValueError("temperature 必须是数字")
                if sampled_at is not None and not isinstance(sampled_at, str):
                    raise ValueError("sampled_at 必须是字符串")
                result = self.store.add_record(
                    furnace_id.strip(), float(temperature), sampled_at)
                self._send_json(201, result)
            elif path == "/handovers":
                payload = self._read_json()
                hid = payload.get("handover_id")
                if not isinstance(hid, str) or not hid.strip():
                    raise ValueError("handover_id 必须是非空字符串")
                view, created = self.store.request_handover(hid.strip())
                self._send_json(201 if created else 200, view)
            elif path.startswith("/handovers/") and path.endswith("/ack"):
                hid = path[len("/handovers/"):-len("/ack")]
                try:
                    view = self.store.ack_handover(hid)
                except KeyError:
                    self._send_json(404, {"error": "交接单不存在",
                                          "handover_id": hid})
                    return
                view["receipt_file"] = self.store._volume_path(
                    view["old_volume_id"], "handover_receipt.json")
                self._send_json(200, view)
            else:
                self._send_json(404, {"error": "未知路径", "path": path})
        except ValueError as exc:
            self._send_json(400, {"error": "请求无效", "detail": str(exc)})
        except Exception as exc:  # noqa: BLE001
            self._send_json(500, {"error": "内部错误", "detail": str(exc)})


def main() -> None:
    port = int(os.environ.get("PORT", "8000"))
    store = Store(DATA_DIR)
    store.recover()
    httpd = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    httpd.store = store  # type: ignore[attr-defined]

    def _graceful(_signum, _frame):
        # shutdown() 必须在另一线程调用，否则与 serve_forever 死锁
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _graceful)
    signal.signal(signal.SIGINT, _graceful)
    sys.stderr.write(
        "furnace-log listening on 0.0.0.0:%d data=%s active=%s next_no=%d\n"
        % (port, DATA_DIR, store.active_id, store.next_no))
    try:
        httpd.serve_forever()
    finally:
        httpd.server_close()


if __name__ == "__main__":
    main()
