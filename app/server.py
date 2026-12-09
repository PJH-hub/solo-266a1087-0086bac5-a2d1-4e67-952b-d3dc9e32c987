#!/usr/bin/env python3
"""炉温记录 / 卷交接服务（仅依赖 Python 标准库）。

落盘模型（DATA_DIR，容器内 /data）:
  handovers.jsonl            全局 append-only 交接台账（fsync）
  allocations.jsonl         全局 append-only 发号台账：每条已确认记录一行
                             （record_no -> volume_id），用于判断缺失卷是否用过
  volumes/vol-000001/
      records.csv            该卷全部已确认记录（质检直接读取）
      volume.json            卷元数据（封卷状态等）
      handover_receipt.json  封卷回执（ack 后生成）

耐久性约定:
  * 每条记录写 CSV -> flush -> fsync 后才返回记录号，并追加 allocations.jsonl；
  * 封卷意图先 append 台账并 fsync，再创建新卷，重启按台账对账；
  * 重启修复无换行的撕裂尾行，已确认记录恰好保留一份；
  * 下一号 = max(各卷 CSV 最大记录号, 台账分界号, 发号台账最大号) + 1，
    旧卷目录取走也不影响发号；
  * 启动恢复若发现“应当活动的卷”不在盘上：
      - 发号台账证明该卷已用过 -> 进入缺卷降级态，状态接口报出卷号，
        拒绝新采样与新封卷单，在线封存卷仍可查阅；挂回原卷重启即恢复；
      - 新格式账上该卷从未发号（分界已存、新卷未建的强停窗口）->
        按原分界补齐新卷，交接继续；
      - 旧版数据且旧账无法判明属于哪种缺卷 -> 先按缺卷降级报出卷号，
        绝不静默重建同号空卷、不重发用过的记录号。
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
ALLOC_PATH = os.path.join(DATA_DIR, "allocations.jsonl")
CSV_HEADER = ["record_no", "furnace_id", "sampled_at", "temperature"]
MAX_BODY_BYTES = 1 * 1024 * 1024


class ActiveVolumeMissingError(Exception):
    """恢复后活动卷缺失（未挂载/目录丢失），服务处于缺卷降级态。"""

    def __init__(self, volume_id: str, reason: str | None = None):
        self.volume_id = volume_id
        self.reason = reason or "active_volume_missing"
        super().__init__("活动卷 %s 缺失，拒绝写入（reason=%s）"
                         % (volume_id, self.reason))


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


def parse_volume_seq(vid: str) -> int | None:
    """仅接受严格的 vol-000001 形态；备份目录（如 vol-000002.bak）一律跳过。"""
    prefix = "vol-"
    if not vid.startswith(prefix):
        return None
    tail = vid[len(prefix):]
    if not tail.isdigit():
        return None
    return int(tail)


class Store:
    """所有变更方法都在同一把锁内串行化。"""

    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        self.volumes_dir = os.path.join(data_dir, "volumes")
        self.ledger_path = os.path.join(data_dir, "handovers.jsonl")
        self.alloc_path = os.path.join(data_dir, "allocations.jsonl")
        self.lock = threading.RLock()
        self.volumes: dict[str, dict] = {}      # vid -> 内存元数据
        self.handovers: dict[str, dict] = {}    # handover_id -> 台账状态
        self.active_id: str | None = None
        self.next_no = 1
        # 发号台账汇总（重启恢复时判定缺失卷是否已经存过记录）
        self.alloc_max_no = 0
        self.alloc_max_by_volume: dict[str, int] = {}
        self.alloc_count_by_volume: dict[str, int] = {}
        # 缺卷降级状态：活动卷不在盘上时置位，写接口据此拒绝
        self.degraded = False
        self.missing_volume_id: str | None = None
        self.missing_reason: str | None = None
        self.missing_handover_id: str | None = None

    # ---------- 基础落盘 ----------

    def _append_jsonl_event(self, path: str, event: dict) -> None:
        with open(path, "a", encoding="utf-8") as f:
            f.write(json.dumps(event, ensure_ascii=False) + "\n")
            f.flush()
            os.fsync(f.fileno())
        fsync_dir(self.data_dir)

    def _ledger_append(self, event: dict) -> None:
        self._append_jsonl_event(self.ledger_path, event)

    def _append_allocation(self, record_no: int, vid: str) -> None:
        """记录号已随 CSV 落盘后，再登记全局发号台账（缺卷判据）。"""
        self._append_jsonl_event(self.alloc_path, {
            "event": "record_allocated",
            "ts": utc_now_iso(),
            "record_no": record_no,
            "volume_id": vid,
        })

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

    def _read_jsonl(self, path: str) -> list[dict]:
        """读取 append-only JSONL；撕裂的尾行（解析失败）截断丢弃。"""
        if not os.path.exists(path):
            return []
        events: list[dict] = []
        good_bytes = 0
        with open(path, "rb") as f:
            raw = f.read()
        for line in raw.splitlines(keepends=True):
            try:
                obj = json.loads(line.decode("utf-8"))
                if not isinstance(obj, dict):
                    raise ValueError("事件必须是对象")
                events.append(obj)
                good_bytes += len(line)
            except (ValueError, UnicodeDecodeError):
                break  # 撕裂的台账尾行，丢弃
        if good_bytes < len(raw):
            with open(path, "r+b") as f:
                f.truncate(good_bytes)
                f.flush()
                os.fsync(f.fileno())
        return events

    def _read_ledger(self) -> list[dict]:
        os.makedirs(self.data_dir, exist_ok=True)
        if not os.path.exists(self.ledger_path):
            open(self.ledger_path, "ab").close()
            fsync_dir(self.data_dir)
            return []
        return self._read_jsonl(self.ledger_path)

    def _read_allocations(self) -> None:
        """汇总发号台账：全局最大号与每个卷的已发号最大号/条数。"""
        max_no = 0
        by_volume: dict[str, int] = {}
        count_by_volume: dict[str, int] = {}
        for ev in self._read_jsonl(self.alloc_path):
            if ev.get("event") != "record_allocated":
                continue
            try:
                no = int(ev["record_no"])
                vid = str(ev["volume_id"])
            except (KeyError, TypeError, ValueError):
                continue
            if no <= 0 or not vid:
                continue
            max_no = max(max_no, no)
            by_volume[vid] = max(by_volume.get(vid, 0), no)
            count_by_volume[vid] = count_by_volume.get(vid, 0) + 1
        self.alloc_max_no = max_no
        self.alloc_max_by_volume = by_volume
        self.alloc_count_by_volume = count_by_volume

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
            # 在任何文件被创建/改写之前快照旧账是否存在：
            # allocations.jsonl 是新版才有的发号凭据，缺它即旧版数据。
            ledger_existed = os.path.exists(self.ledger_path)
            alloc_existed = os.path.exists(self.alloc_path)

            events = self._read_ledger()
            self._read_allocations()

            existing = sorted(
                d for d in os.listdir(self.volumes_dir)
                if os.path.isdir(os.path.join(self.volumes_dir, d))
                and parse_volume_seq(d) is not None
            )
            pristine = (not ledger_existed and not alloc_existed
                        and not existing)

            max_seq = 0
            max_no = self.alloc_max_no
            for vid in existing:
                seq = volume_seq(vid)
                max_seq = max(max_seq, seq)
                count, last_no = self._repair_csv(vid)
                max_no = max(max_no, last_no)
                meta_path = self._volume_path(vid, "volume.json")
                if os.path.exists(meta_path):
                    try:
                        with open(meta_path, encoding="utf-8") as f:
                            meta = json.load(f)
                        if not isinstance(meta, dict):
                            raise ValueError("volume.json 不是对象")
                    except (ValueError, OSError):
                        # 旧版/损坏的元数据不阻塞恢复：以 CSV 实测状态为准，
                        # 后续封卷等变更会原子重写 volume.json。
                        meta = {"volume_id": vid, "created_at": None,
                                "sealed": False, "sealed_at": None,
                                "handover_id": None}
                else:
                    # 目录已建（可能是“建卷途中强停”只留下 CSV 表头）：
                    # 补写默认元数据，避免该卷长期缺少 volume.json。
                    meta = {"volume_id": vid, "created_at": None,
                            "sealed": False, "sealed_at": None,
                            "handover_id": None}
                    try:
                        atomic_write_json(meta_path, meta)
                    except OSError:
                        pass
                self.volumes[vid] = dict(
                    meta, last_record_no=last_no, record_count=count)

            # 按台账重放交接单：恢复台账视图、补齐旧卷封卷状态。
            # 注意：缺失的新卷不在此处无条件重建——先记录链尾分界，
            # 由下面的缺卷判定决定“按分界补齐”还是“进入缺卷降级”。
            tail_event: dict | None = None
            for ev in events:
                if ev.get("event") != "handover_requested":
                    continue
                hid = ev["handover_id"]
                old_vid = ev["old_volume_id"]
                new_vid = ev["new_volume_id"]
                last_no = int(ev["last_record_no"])
                max_seq = max(max_seq, volume_seq(new_vid),
                              volume_seq(old_vid))
                max_no = max(max_no, last_no)
                self.handovers[hid] = {
                    "handover_id": hid,
                    "old_volume_id": old_vid,
                    "new_volume_id": new_vid,
                    "last_record_no": last_no,
                    "sealed_at": ev.get("ts"),
                    "acked_at": None,
                    "acked": False,
                }
                if old_vid in self.volumes and not self.volumes[old_vid]["sealed"]:
                    self._seal(old_vid, hid, ev.get("ts") or utc_now_iso())
                tail_event = ev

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

            # 新版运行过的账上始终保留发号台账文件（旧版升级时这里补建）。
            if not os.path.exists(self.alloc_path):
                open(self.alloc_path, "ab").close()
                fsync_dir(self.data_dir)

            # ---------- 确定活动卷 / 缺卷降级 ----------
            unsealed = [v for v in self.volumes.values() if not v["sealed"]]
            if unsealed:
                # 盘上有在线的未封卷：正常恢复（取序号最大者为活动卷）。
                self.active_id = max(
                    unsealed, key=lambda v: volume_seq(v["volume_id"])
                )["volume_id"]
                self.degraded = False
                self.missing_volume_id = None
                self.missing_reason = None
                self.missing_handover_id = None
            elif pristine:
                # 全新数据目录：建初始卷 vol-000001（与首次启动行为一致）。
                self.active_id = volume_id(1)
                self._create_volume(self.active_id)
                self.degraded = False
                self.missing_volume_id = None
                self.missing_reason = None
                self.missing_handover_id = None
            else:
                # 盘上没有任何在线未封卷：按交接链尾（或已知最大卷号）
                # 推出“本该是活动卷”的卷号 A。
                if tail_event is not None:
                    expected = tail_event["new_volume_id"]
                    tail_hid = tail_event["handover_id"]
                    tail_ts = tail_event.get("ts")
                else:
                    known_seqs = [max_seq] + [
                        volume_seq(v) for v in self.alloc_max_by_volume]
                    expected = volume_id(max(1, max(known_seqs)))
                    tail_hid = None
                    tail_ts = None

                if expected in self.volumes:
                    # 所有在场卷都已封卷：沿用旧逻辑开下一卷。
                    next_seq = max_seq + 1 if (max_seq or self.volumes) else 1
                    self.active_id = volume_id(next_seq)
                    if self.active_id not in self.volumes:
                        self._create_volume(self.active_id)
                    self.degraded = False
                    self.missing_volume_id = None
                    self.missing_reason = None
                    self.missing_handover_id = None
                else:
                    used_no = self.alloc_max_by_volume.get(expected, 0)
                    if used_no > 0:
                        # 发号台账证明 A 已存过确认记录而目录不在盘上
                        # （换班后活动卷没挂上/被取走）：缺卷降级。
                        reason = "used_active_missing"
                        heal = False
                    elif alloc_existed:
                        # 新版账上 A 从未发号：正是“分界已保存、新卷还没
                        # 建好”的强停窗口，按原分界补齐新卷完成交接。
                        reason = None
                        heal = True
                    else:
                        # 旧版数据、又没有发号凭据：无法判明 A 是“从未建好”
                        # 还是“用过的活动卷脱落”，按要求先报缺卷，不重建。
                        reason = "ambiguous_missing"
                        heal = False

                    if heal:
                        self._create_volume(expected, created_at=tail_ts)
                        self.active_id = expected
                        self.degraded = False
                        self.missing_volume_id = None
                        self.missing_reason = None
                        self.missing_handover_id = None
                    else:
                        self.degraded = True
                        self.missing_volume_id = expected
                        self.missing_reason = reason
                        self.missing_handover_id = tail_hid
                        # 仍把预期卷号作为 active_volume 上报，状态接口直接报卷号。
                        self.active_id = expected
                        sys.stderr.write(
                            "[recovery] 缺卷降级：活动卷 %s 不在盘上 "
                            "reason=%s handover=%s；拒绝新采样/新封卷单，"
                            "在线封存卷仍可查阅；挂回原卷后重启恢复\n"
                            % (expected, reason, tail_hid))

            self.next_no = max_no + 1

    # ---------- 状态与写保护 ----------

    def health(self) -> dict:
        with self.lock:
            out = {
                "status": "degraded" if self.degraded else "ok",
                "ready": not self.degraded,
                "healthy": not self.degraded,
                "degraded": self.degraded,
                "recovery": ("missing_active_volume" if self.degraded
                             else "ok"),
                "active_volume": self.active_id,
                "next_record_no": self.next_no,
            }
            if self.degraded:
                # 多个同义字段名，确保状态接口稳定报出缺失卷号。
                out.update({
                    "missing_volume_id": self.missing_volume_id,
                    "missing_volume": self.missing_volume_id,
                    "missing_active_volume_id": self.missing_volume_id,
                    "missing_active_volume": self.missing_volume_id,
                    "missing_reason": self.missing_reason,
                    "missing_handover_id": self.missing_handover_id,
                    "message": (
                        "活动卷 %s 未挂载或缺失，已拒绝接收新采样与新封卷单；"
                        "在线封存卷仍可查阅；请挂回原卷后重启服务。"
                        % self.missing_volume_id),
                })
            return out

    def _ensure_writable(self) -> None:
        if self.degraded or not self.active_id or self.active_id not in self.volumes:
            raise ActiveVolumeMissingError(
                self.missing_volume_id or self.active_id or "vol-000001",
                self.missing_reason or "active_volume_missing")

    # ---------- 业务操作 ----------

    def add_record(self, furnace_id: str, temperature: float,
                   sampled_at: str | None) -> dict:
        with self.lock:
            self._ensure_writable()
            vid = self.active_id
            record_no = self.next_no
            sampled_at = sampled_at or utc_now_iso()
            self._append_record(vid, record_no, furnace_id, sampled_at, temperature)
            # CSV 已 fsync 确认，再登记全局发号台账（缺卷恢复判据）。
            self._append_allocation(record_no, vid)
            self.alloc_max_no = max(self.alloc_max_no, record_no)
            self.alloc_max_by_volume[vid] = max(
                self.alloc_max_by_volume.get(vid, 0), record_no)
            self.alloc_count_by_volume[vid] = (
                self.alloc_count_by_volume.get(vid, 0) + 1)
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
                # 同一交接单号幂等重提：缺卷降级时也允许查回原分界，
                # 但不会借此重建缺失卷（挂回原卷重启才是恢复路径）。
                return dict(existing), False

            # 新封卷单必须有在线活动卷；缺卷降级时一律拒绝。
            self._ensure_writable()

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
        """在线卷列表（与盘上目录一致；缺失的预期活动卷不在其中）。"""
        with self.lock:
            out = []
            for vid in sorted(self.volumes):
                m = self.volumes[vid]
                out.append({
                    "volume_id": vid,
                    "sealed": m["sealed"],
                    "active": vid == self.active_id and not self.degraded,
                    "present": True,
                    "handover_id": m.get("handover_id"),
                    "record_count": m["record_count"],
                    "last_record_no": m["last_record_no"],
                })
            return out

    def missing_volumes(self) -> list[dict]:
        """缺卷降级时，返回应当在线但目录缺失的活动卷（报卷号用）。"""
        with self.lock:
            if not self.degraded or not self.missing_volume_id:
                return []
            a = self.missing_volume_id
            if a in self.volumes:
                return []
            return [{
                "volume_id": a,
                "missing": True,
                "missing_reason": self.missing_reason,
                "handover_id": self.missing_handover_id,
                "last_record_no": self.alloc_max_by_volume.get(a, 0),
            }]

    def get_volume(self, vid: str) -> dict | None:
        with self.lock:
            m = self.volumes.get(vid)
            if not m:
                # 盘上不存在的卷（含缺卷降级中的活动卷）统一 404，
                # 卷号由 /health 的 missing_volume_id 报出。
                return None
            return {
                "volume_id": vid,
                "created_at": m.get("created_at"),
                "sealed": m["sealed"],
                "active": vid == self.active_id and not self.degraded,
                "present": True,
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
                self._send_json(200, self.store.health())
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
                self._send_json(200, {
                    "volumes": self.store.list_volumes(),
                    "missing_volumes": self.store.missing_volumes(),
                })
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
        except ActiveVolumeMissingError as exc:
            self._send_json(503, {
                "error": "活动卷缺失，服务处于缺卷降级状态，拒绝接收写入",
                "code": "active_volume_missing",
                "missing_volume_id": exc.volume_id,
                "missing_volume": exc.volume_id,
                "missing_reason": exc.reason,
                "detail": str(exc),
            })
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
    if store.degraded:
        sys.stderr.write(
            "furnace-log listening on 0.0.0.0:%d data=%s DEGRADED "
            "missing_active=%s reason=%s next_no=%d\n"
            % (port, DATA_DIR, store.missing_volume_id,
               store.missing_reason, store.next_no))
    else:
        sys.stderr.write(
            "furnace-log listening on 0.0.0.0:%d data=%s active=%s next_no=%d\n"
            % (port, DATA_DIR, store.active_id, store.next_no))
    try:
        httpd.serve_forever()
    finally:
        httpd.server_close()


if __name__ == "__main__":
    main()
