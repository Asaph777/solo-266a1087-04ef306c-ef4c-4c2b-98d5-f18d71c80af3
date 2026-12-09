#!/usr/bin/env python3
"""炉温记录 / 卷交接服务（仅依赖 Python 标准库）。

落盘模型（DATA_DIR，容器内 /data）:
  handovers.jsonl            全局 append-only 交接台账（fsync）
  corrections.jsonl          全局 append-only 偏置订正台账（fsync）
  volumes/vol-000001/
      records.csv            该卷全部已确认记录（质检直接读取）
      volume.json            卷元数据（封卷状态等）
      handover_receipt.json  封卷回执（ack 后生成）

耐久性约定:
  * 每条记录写 CSV -> flush -> fsync 后才返回记录号；
  * 封卷意图先 append 台账并 fsync，再创建新卷，重启按台账对账；
  * 重启修复无换行的撕裂尾行，已确认记录恰好保留一份；
  * 下一号 = max(各卷 CSV 最大记录号, 台账分界号) + 1，旧卷目录取走也不影响发号。
  * 偏置订正先写 corrections.jsonl（含目标行的绝对新温度）再原子重写各卷 CSV；
    重启时对已 prepared 未 committed 的订正重新落到绝对新值，因此只会生效一次。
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
from decimal import Decimal, InvalidOperation
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

DATA_DIR = os.environ.get("DATA_DIR", os.path.join(os.getcwd(), "data"))
VOLUMES_DIR = os.path.join(DATA_DIR, "volumes")
LEDGER_PATH = os.path.join(DATA_DIR, "handovers.jsonl")
CORRECTIONS_PATH = os.path.join(DATA_DIR, "corrections.jsonl")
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


def atomic_write_bytes(path: str, data: bytes) -> None:
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    fsync_dir(os.path.dirname(path))


def temp_deviations(value) -> Decimal | None:
    """偏置用 Decimal 精确记账，保证绝对值相加不引入浮点误差。"""
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        d = Decimal(str(value).strip())
    except InvalidOperation:
        return None
    return d if d.is_finite() else None


def format_temp(d: Decimal) -> str:
    """温度字段文本：去掉无意义的尾零，但数值不变。"""
    s = format(d.normalize(), "f")
    return "0.0" if s in ("0", "-0") else s


def volume_id(seq: int) -> str:
    return "vol-%06d" % seq


def volume_seq(vid: str) -> int:
    return int(vid.split("-", 1)[1])


class CorrectionConflict(Exception):
    """同一订正单号换了参数。"""


class CorrectionRejected(Exception):
    """整单拒绝；status 为建议的 HTTP 状态码。"""

    def __init__(self, message: str, status: int = 409):
        super().__init__(message)
        self.status = status


class Store:
    """所有变更方法都在同一把锁内串行化。"""

    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        self.volumes_dir = os.path.join(data_dir, "volumes")
        self.ledger_path = os.path.join(data_dir, "handovers.jsonl")
        self.corrections_path = os.path.join(data_dir, "corrections.jsonl")
        self.lock = threading.RLock()
        self.volumes: dict[str, dict] = {}      # vid -> 内存元数据
        self.handovers: dict[str, dict] = {}    # handover_id -> 台账状态
        self.corrections: dict[str, dict] = {}  # 订正单号 -> 状态（含实测原值）
        self.pending: list[str] = []            # 已落台账、尚未落卷的订正单号
        self.active_id: str | None = None
        self.next_no = 1
        self.max_volume_seq = 0

    def _next_volume_seq(self) -> int:
        """卷序号取台账/在场卷的水位与盘上现存目录的最大值再 +1；旧卷取走也不复用。"""
        disk = 0
        if os.path.isdir(self.volumes_dir):
            for d in os.listdir(self.volumes_dir):
                if d.startswith("vol-") and d[len("vol-"):].isdigit():
                    disk = max(disk, volume_seq(d))
        self.max_volume_seq = max(self.max_volume_seq, disk)
        return self.max_volume_seq + 1

    # ---------- 基础落盘 ----------

    def _ledger_append(self, event: dict) -> None:
        with open(self.ledger_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(event, ensure_ascii=False) + "\n")
            f.flush()
            os.fsync(f.fileno())
        fsync_dir(self.data_dir)

    def _corrections_append(self, event: dict) -> None:
        with open(self.corrections_path, "a", encoding="utf-8") as f:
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
        if vid not in self.volumes:
            # 新建卷推进序号水位；恢复阶段补建已登记在台账的卷不抬高水位。
            self.max_volume_seq = max(self.max_volume_seq, volume_seq(vid))
        self.volumes[vid] = dict(meta, first_record_no=0, last_record_no=0,
                                 record_count=0)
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
        if meta.setdefault("first_record_no", 0) == 0:
            meta["first_record_no"] = record_no

    def _seal(self, vid: str, handover_id: str, sealed_at: str) -> None:
        if vid not in self.volumes:
            # 旧卷目录已移走：只登记封卷状态，避免卷状态出现“未封、可写”的幻影。
            self.volumes[vid] = {
                "volume_id": vid, "created_at": None, "sealed": True,
                "sealed_at": sealed_at, "handover_id": handover_id,
                "first_record_no": 0, "last_record_no": 0, "record_count": 0,
                "missing": True,
            }
            return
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

    # ---------- 偏置订正 ----------

    def _load_corrections(self) -> None:
        os.makedirs(self.data_dir, exist_ok=True)
        if not os.path.exists(self.corrections_path):
            open(self.corrections_path, "ab").close()
            fsync_dir(self.data_dir)
            return
        with open(self.corrections_path, "rb") as f:
            raw = f.read()
        good_bytes = 0
        for line in raw.splitlines(keepends=True):
            if not line.endswith(b"\n"):
                break  # 撕裂尾行丢弃
            try:
                ev = json.loads(line.decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                break
            if ev.get("event") == "correction_requested":
                self.corrections[ev["correction_id"]] = dict(ev, committed=False)
            elif ev.get("event") == "correction_committed":
                c = self.corrections.get(ev["correction_id"])
                if c is not None:
                    c["committed"] = True
            good_bytes += len(line)
        if good_bytes < len(raw):
            with open(self.corrections_path, "r+b") as f:
                f.truncate(good_bytes)
                f.flush()
                os.fsync(f.fileno())

    def _correction_view(self, corr: dict) -> dict:
        volumes = []
        for vid in corr["volumes"]:
            tgt = corr["targets"].get(vid) or []
            dev = Decimal(corr["bias"])
            volumes.append({
                "volume_id": vid,
                "modified_count": len(tgt),
                "records": [{"record_no": int(n), "original_temperature": t,
                             "new_temperature": format_temp(
                                 Decimal(str(t)) + dev)}
                            for n, t in tgt],
            })
        return {
            "correction_id": corr["correction_id"],
            "furnace_id": corr["furnace_id"],
            "from_record_no": corr["from_record_no"],
            "to_record_no": corr["to_record_no"],
            "bias": float(Decimal(corr["bias"])),
            "modified_count": corr["modified_count"],
            "volume_ids": list(corr["volumes"]),
            "volumes": volumes,
            "status": "applied" if corr["committed"] else "applying",
            "created_at": corr.get("ts"),
        }

    def _apply_correction(self, corr: dict, missing_ok: bool = False) -> None:
        """把订正落到它涉及的每个卷：逐卷整文件原子替换。可重复执行（幂等）。

        新温度一律由台账里的绝对基准值 + 偏置算出，而不是在当前值上再叠加，
        所以同一订正重放只会得到同一个结果；中途强停留下的撕裂尾行在重写时
        按“换行即提交”规则丢弃，不会让别的卷出现残缺行。
        """
        dev = Decimal(corr["bias"])
        aim: dict[str, dict[int, str]] = {}
        for vid, targets in corr["targets"].items():
            for no, orig in targets:
                aim.setdefault(vid, {})[int(no)] = format_temp(
                    Decimal(str(orig)) + dev)

        for vid in aim:
            path = self._volume_path(vid, "records.csv")
            if not os.path.exists(path):
                if missing_ok:
                    continue  # 卷已取走：该卷上的写入此前已完成
                raise FileNotFoundError(path)
            with open(path, "rb") as f:
                lines = f.read().splitlines(keepends=True)
            patched = bytearray(b"".join(lines[:1]))
            for line in lines[1:]:
                try:
                    row = next(csv.reader(io.StringIO(line.decode("utf-8"))))
                    if len(row) != 4:
                        raise ValueError
                    no = int(row[0])
                except (ValueError, UnicodeDecodeError, StopIteration):
                    break  # 撕裂行，不回写（与恢复逻辑一致）
                if no in aim[vid]:
                    row[3] = aim[vid][no]
                buf = io.StringIO()
                csv.writer(buf).writerow(row)
                patched += buf.getvalue().encode("utf-8")
            atomic_write_bytes(path, bytes(patched))
            self._refresh_volume_state(vid)

    def _finish_correction(self, cid: str) -> None:
        corr = self.corrections[cid]
        self._corrections_append({
            "event": "correction_committed",
            "ts": utc_now_iso(),
            "correction_id": cid,
        })
        corr["committed"] = True
        if cid in self.pending:
            self.pending.remove(cid)

    def _refresh_volume_state(self, vid: str) -> None:
        count, first_no, last_no = self._repair_csv(vid)
        meta = self.volumes.get(vid)
        if meta is not None:
            meta["record_count"] = count
            meta["first_record_no"] = first_no
            meta["last_record_no"] = max(meta["last_record_no"], last_no)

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

    def _csv_rows(self, vid: str) -> tuple[list[list[str]], int]:
        """读取卷 CSV 的有效数据行（已丢弃撕裂/损坏尾行），返回 (行, 有效字节数)。"""
        csv_path = self._volume_path(vid, "records.csv")
        if not os.path.exists(csv_path):
            return [], 0
        with open(csv_path, "rb") as f:
            raw = f.read()
        valid_len = 0
        rows: list[list[str]] = []
        for idx, line in enumerate(raw.splitlines(keepends=True)):
            if not line.endswith(b"\n"):
                break
            if idx == 0:
                valid_len += len(line)  # 表头
                continue
            try:
                row = next(csv.reader(io.StringIO(line.decode("utf-8"))))
                if len(row) != 4:
                    raise ValueError
                int(row[0])
            except (ValueError, UnicodeDecodeError):
                break
            rows.append(row)
            valid_len += len(line)
        return rows, valid_len

    def _repair_csv(self, vid: str) -> tuple[int, int, int]:
        """修复撕裂尾行，返回 (记录条数, 最小记录号, 最大记录号)。"""
        csv_path = self._volume_path(vid, "records.csv")
        if not os.path.exists(csv_path):
            return 0, 0, 0
        rows, valid_len = self._csv_rows(vid)
        if valid_len:
            size = os.path.getsize(csv_path)
            if valid_len < size:
                with open(csv_path, "r+b") as f:
                    f.truncate(valid_len)
                    f.flush()
                    os.fsync(f.fileno())
        nums = [int(r[0]) for r in rows]
        return len(rows), (min(nums) if nums else 0), (max(nums) if nums else 0)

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
                count, first_no, last_no = self._repair_csv(vid)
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
                    meta, first_record_no=first_no, last_record_no=last_no,
                    record_count=count)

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
                if old_vid not in self.volumes or not self.volumes[old_vid]["sealed"]:
                    # 旧卷可能已取走：封卷状态登记在台账与内存，不依赖目录在场。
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
                if os.path.isdir(os.path.join(self.volumes_dir, old_vid)):
                    self._write_receipt(old_vid, handover)

            # 确定活动卷：唯一未封卷的卷；没有就按台账序号新建
            unsealed = [v for v in self.volumes.values()
                        if not v["sealed"] and not v.get("missing")]
            if unsealed:
                self.active_id = max(unsealed, key=lambda v: volume_seq(v["volume_id"]))[
                    "volume_id"]
            else:
                self.max_volume_seq = max(self.max_volume_seq, max_seq)
                self.active_id = volume_id(self._next_volume_seq())
                if self.active_id not in self.volumes:
                    self._create_volume(self.active_id)

            self.next_no = max_no + 1

            # 订正恢复：台账里已记录但尚未标记 committed 的，按绝对新值重放；
            # 重放幂等，故涉及各卷要么全未生效、要么恰好生效一次。
            self._load_corrections()
            for cid in sorted(self.corrections):
                if not self.corrections[cid]["committed"]:
                    self._replay_correction(cid)

    def _replay_correction(self, cid: str) -> None:
        corr = self.corrections[cid]
        self._apply_correction(corr, missing_ok=True)
        self._finish_correction(cid)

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
            new_vid = volume_id(self._next_volume_seq())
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
        """回执成功即把旧卷 records.csv 定稿；同一锁内先落盘订正再写回执，
        所以盘上文件要么带着全部已成单订正定稿，要么其后订正被拒（409）。"""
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
                if os.path.isdir(os.path.join(self.volumes_dir, old_vid)):
                    self._write_receipt(old_vid, handover)
            return dict(handover)
    def list_volumes(self) -> list[dict]:
        with self.lock:
            out = []
            for vid in sorted(self.volumes):
                m = self.volumes[vid]
                if m.get("missing"):
                    continue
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
            if not m or m.get("missing"):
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
        """返回盘上 CSV。订正/恢复持锁整文件原子替换，读到的要么是旧版要么是新版，
        不会是半截；顺手按“换行即提交”丢弃可能残留的撕裂尾行。"""
        with self.lock:
            path = self._volume_path(vid, "records.csv")
            if not os.path.exists(path):
                return None
            self._repair_csv(vid)
            with open(path, "rb") as f:
                return f.read()

    def get_handover(self, handover_id: str) -> dict | None:
        with self.lock:
            h = self.handovers.get(handover_id)
            return dict(h) if h else None

    # ---------- 偏置订正（业务） ----------

    def submit_correction(self, correction_id: str, furnace_id: str,
                          from_no: int, to_no: int, bias: Decimal) -> tuple[dict, bool]:
        """返回 (查单视图, 是否本次新建)。同单号同参数重发返回原结果。"""
        with self.lock:
            existing = self.corrections.get(correction_id)
            if existing:
                same = (existing["furnace_id"] == furnace_id
                        and existing["from_record_no"] == from_no
                        and existing["to_record_no"] == to_no
                        and Decimal(existing["bias"]) == bias)
                if not same:
                    raise CorrectionConflict(
                        "订正单号已存在且参数不同: %s" % correction_id)
                return self._correction_view(existing), False

            if from_no < 1:
                raise CorrectionRejected("记录号从 1 开始", 400)
            if from_no > to_no:
                raise CorrectionRejected("闭区间起止记录号颠倒", 400)

            # 定位区间内的记录，并判断是否整单可做 —— 全部只看内存状态，
            # 任何一项不满足都在触碰盘面之前返回。
            volumes = sorted(v for v in self.volumes if not self.volumes[v].get("missing"))
            seen_max = max((self.volumes[v]["last_record_no"] for v in volumes),
                           default=0)
            tmp = max(seen_max, self._ledger_max_no())
            if to_no > tmp:
                raise CorrectionRejected(
                    "订正区间越过当前最大已确认号 %d" % tmp)

            targets: dict[str, list] = {}
            covered_lo = covered_hi = None
            for vid in volumes:
                meta = self.volumes[vid]
                last = meta["last_record_no"]
                if not last:
                    continue
                first = meta.get("first_record_no", 1)
                covered_lo = first if covered_lo is None else min(covered_lo, first)
                covered_hi = last if covered_hi is None else max(covered_hi, last)
                if first <= to_no and last >= from_no:
                    rows, _ = self._csv_rows(vid)
                    for row in rows:
                        no = int(row[0])
                        if from_no <= no <= to_no and row[1] == furnace_id:
                            targets.setdefault(vid, []).append([no, row[3]])
            if covered_lo is None:
                raise CorrectionRejected("订正区间触及已移走卷，整单拒绝")
            # 区间内出现没有被任何在场卷覆盖的片段（多半是已取走的卷），
            # 无法保证同步订正 → 整单拒绝。
            gap = from_no < covered_lo or to_no > covered_hi

            for hid, h in sorted(self.handovers.items()):
                band_hi = int(h["last_record_no"])
                if from_no > band_hi:
                    continue
                if h["acked"]:
                    # 已 ack 的卷 records.csv 已定稿，永不再改写。
                    raise CorrectionRejected(
                        "订正区间触及已 ack 交接单 %s 的既定稿号段" % hid)
                band_lo = int(h.get("from_record_no") or 1)
                old_meta = self.volumes.get(h["old_volume_id"])
                old_missing = old_meta is None or old_meta.get("missing")
                if old_missing and band_lo <= to_no:
                    # 未回执但旧卷已移走：区间跨越其分界号段，
                    # 区间内记录无法同步订正 → 整单拒绝。
                    raise CorrectionRejected(
                        "订正区间触及未回执交接单 %s，其旧卷缺失" % hid)
            if gap:
                raise CorrectionRejected("订正区间触及已移走卷，整单拒绝")

            # 区间内必须有该炉的已确认温度可订正
            if not targets:
                raise CorrectionRejected("订正区间内没有该炉的已确认温度")

            changed = sum(len(t) for t in targets.values())
            corr = {
                "event": "correction_requested",
                "ts": utc_now_iso(),
                "correction_id": correction_id,
                "furnace_id": furnace_id,
                "from_record_no": from_no,
                "to_record_no": to_no,
                "bias": str(bias),
                "modified_count": changed,
                "volumes": sorted(targets),
                "targets": {vid: [[n, t] for n, t in rows]
                            for vid, rows in targets.items()},
                "committed": False,
            }
            # 先落台账（含目标行绝对原值），再动 CSV；中途强停可重放。
            record = {k: corr[k] for k in (
                "event", "ts", "correction_id", "furnace_id", "from_record_no",
                "to_record_no", "bias", "modified_count", "volumes", "targets")}
            self._corrections_append(record)
            self.corrections[correction_id] = corr
            self.pending.append(correction_id)
            # 落卷过程中即使抛错也无法回滚已写卷；保持 pending 与台账，
            # 由启动重放把所涉各卷收敛到同一结果。重发同参数走原结果分支。
            self._apply_correction(corr)
            self._finish_correction(correction_id)
            return self._correction_view(corr), True

    def _ptr_handover_acks(self) -> list[tuple[str, int]]:
        out = []
        for hid, h in sorted(self.handovers.items()):
            if h["acked"] and h["old_volume_id"] in self.volumes:
                out.append((hid, int(h["last_record_no"])))
        return out

    def _ledger_max_no(self) -> int:
        return max((int(h["last_record_no"]) for h in self.handovers.values()),
                   default=0)

    def list_corrections(self) -> list[dict]:
        with self.lock:
            return [self._correction_view(self.corrections[c])
                    for c in sorted(self.corrections)]

    def get_correction(self, correction_id: str) -> dict | None:
        with self.lock:
            c = self.corrections.get(correction_id)
            return self._correction_view(c) if c else None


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
                        "POST /corrections",
                        "GET  /corrections/{correction_id}",
                        "GET  /corrections",
                        "GET  /health",
                    ],
                })
            elif path == "/corrections":
                self._send_json(200, {"corrections": self.store.list_corrections()})
            elif path.startswith("/corrections/"):
                cid = path[len("/corrections/"):]
                view = self.store.get_correction(cid)
                if view is None:
                    self._send_json(404, {"error": "订正单不存在",
                                          "correction_id": cid})
                else:
                    self._send_json(200, view)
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
            elif path == "/corrections":
                payload = self._read_json()
                cid = payload.get("correction_id")
                if not isinstance(cid, str) or not cid.strip():
                    raise ValueError("correction_id 必须是非空字符串")
                fid = payload.get("furnace_id")
                if not isinstance(fid, str) or not fid.strip():
                    raise ValueError("furnace_id 必须是非空字符串")
                lo = payload.get("from_record_no")
                hi = payload.get("to_record_no")
                if isinstance(lo, bool) or not isinstance(lo, int):
                    raise ValueError("from_record_no 必须是整数")
                if isinstance(hi, bool) or not isinstance(hi, int):
                    raise ValueError("to_record_no 必须是整数")
                bias = temp_deviations(payload.get("bias"))
                if bias is None:
                    raise ValueError("bias 必须是有限数字")
                try:
                    view, created = self.store.submit_correction(
                        cid.strip(), fid.strip(), lo, hi, bias)
                except CorrectionConflict as exc:
                    self._send_json(409, {"error": str(exc)})
                    return
                except CorrectionRejected as exc:
                    self._send_json(exc.status, {"error": str(exc)})
                    return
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
