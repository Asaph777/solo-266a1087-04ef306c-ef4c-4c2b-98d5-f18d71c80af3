#!/usr/bin/env python3
"""端到端测试：强停恢复、挂两卷重启、封卷回执、取走旧卷续写、撕裂行修复、并发发号。

用法: python3 -I tests/test_e2e.py
仅依赖标准库；会自行启停服务子进程（SIGKILL 模拟强停）。
"""

import csv
import io
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SERVER = os.path.join(ROOT, "app", "server.py")


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Client:
    def __init__(self, base: str):
        self.base = base

    def req(self, method: str, path: str, body=None, raw: bool = False):
        data = None
        headers = {}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            self.base + path, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                payload = resp.read()
                status = resp.status
        except urllib.error.HTTPError as e:
            payload = e.read()
            status = e.code
        if raw:
            return status, payload
        return status, json.loads(payload.decode("utf-8"))


class Server:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.port = free_port()
        self.base = f"http://127.0.0.1:{self.port}"
        self.log = open(os.path.join(data_dir, "server.log"), "ab")
        self.proc = None

    def start(self):
        env = dict(os.environ, DATA_DIR=self.data_dir, PORT=str(self.port))
        self.proc = subprocess.Popen(
            [sys.executable, "-I", SERVER],
            env=env, stdout=self.log, stderr=subprocess.STDOUT)
        client = Client(self.base)
        for _ in range(100):
            try:
                status, _ = client.req("GET", "/health")
                if status == 200:
                    return client
            except (urllib.error.URLError, ConnectionError, OSError):
                pass
            time.sleep(0.1)
        raise RuntimeError("服务未在超时内启动")

    def kill_hard(self):
        """SIGKILL 模拟强停，不给任何优雅退出机会。"""
        self.proc.send_signal(signal.SIGKILL)
        self.proc.wait(timeout=10)

    def stop(self):
        self.proc.terminate()
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.kill_hard()
        self.log.close()

    def csv_path(self, vid: str) -> str:
        return os.path.join(self.data_dir, "volumes", vid, "records.csv")

    def receipt_path(self, vid: str) -> str:
        return os.path.join(self.data_dir, "volumes", vid,
                            "handover_receipt.json")

    def disk_csv_rows(self, vid: str) -> list[list[str]]:
        """模拟质检：直接从卷上的 CSV 文件读取。"""
        with open(self.csv_path(vid), newline="", encoding="utf-8") as f:
            return list(csv.reader(f))


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="furnace-test-")
    data = os.path.join(tmp, "data")
    srv = Server(data)
    failures = []

    def check(name: str, cond: bool, detail=""):
        tag = "PASS" if cond else "FAIL"
        print(f"[{tag}] {name}" + (f" :: {detail}" if detail and not cond else ""))
        if not cond:
            failures.append(name)

    try:
        # ---------- T1 基础写入与全局递增 ----------
        c = srv.start()
        nos = []
        for i in range(3):
            st, r = c.req("POST", "/records",
                          {"furnace_id": "F-01", "temperature": 850.5 + i,
                           "sampled_at": f"2026-12-09T08:0{i}:00+00:00"})
            check(f"T1 记录{i+1}返回201", st == 201)
            nos.append(r["record_no"])
            check(f"T1 记录{i+1}落在vol-000001", r["volume_id"] == "vol-000001")
        check("T1 记录号 1..3 递增", nos == [1, 2, 3], str(nos))

        st, h = c.req("GET", "/health")
        check("T1 下一号为4", h["next_record_no"] == 4 and h["active_volume"] == "vol-000001")

        rows = srv.disk_csv_rows("vol-000001")
        check("T1 盘上CSV含表头+3行", len(rows) == 4, str(rows))

        # ---------- T2 封卷：回执末笔号，新卷从下一号开始 ----------
        st, ho = c.req("POST", "/handovers", {"handover_id": "HD-1001"})
        check("T2 封卷201", st == 201)
        check("T2 旧卷vol-000001", ho["old_volume_id"] == "vol-000001")
        check("T2 新卷vol-000002", ho["new_volume_id"] == "vol-000002")
        check("T2 回执末笔记录号=3", ho["last_record_no"] == 3)
        check("T2 尚未ack", ho["acked"] is False)

        st, r = c.req("POST", "/records",
                      {"furnace_id": "F-02", "temperature": 900.0})
        check("T2 新卷首笔记录号=4", st == 201 and r["record_no"] == 4
              and r["volume_id"] == "vol-000002", str(r))

        # 重提同一交接单：沿用原分界，不产生第三卷
        st, ho2 = c.req("POST", "/handovers", {"handover_id": "HD-1001"})
        check("T2 重提返回200(幂等)", st == 200)
        check("T2 重提沿用原分界",
              ho2["last_record_no"] == 3 and ho2["old_volume_id"] == "vol-000001"
              and ho2["new_volume_id"] == "vol-000002", str(ho2))
        st, vols = c.req("GET", "/volumes")
        check("T2 仍只有两卷", len(vols["volumes"]) == 2, str(vols))

        # ---------- T3 未回执强停，挂两卷重启 ----------
        srv.kill_hard()
        c = srv.start()
        st, vols = c.req("GET", "/volumes")
        vmap = {v["volume_id"]: v for v in vols["volumes"]}
        check("T3 重启后仍两卷", set(vmap) == {"vol-000001", "vol-000002"})
        check("T3 旧卷已封", vmap["vol-000001"]["sealed"] is True)
        check("T3 新卷为活动卷", vmap["vol-000002"]["active"] is True
              and vmap["vol-000002"]["sealed"] is False)

        rows_old = srv.disk_csv_rows("vol-000001")
        rows_new = srv.disk_csv_rows("vol-000002")
        check("T3 旧卷已确认记录3份(+表头)", len(rows_old) == 4, str(rows_old))
        check("T3 新卷已确认记录1份(+表头)", len(rows_new) == 2, str(rows_new))
        check("T3 两卷记录号不重不漏",
              [r[0] for r in rows_old[1:]] == ["1", "2", "3"]
              and [r[0] for r in rows_new[1:]] == ["4"])

        st, h = c.req("GET", "/health")
        check("T3 下一号为5", h["next_record_no"] == 5)
        st, ho3 = c.req("GET", "/handovers/HD-1001")
        check("T3 交接单重启后仍未ack", st == 200 and ho3["acked"] is False)
        st, ho4 = c.req("POST", "/handovers", {"handover_id": "HD-1001"})
        check("T3 重提交接单沿用原分界",
              st == 200 and ho4["last_record_no"] == 3
              and ho4["new_volume_id"] == "vol-000002")

        # ---------- T4 撕裂尾行（写到一半被强停） ----------
        with open(srv.csv_path("vol-000002"), "ab") as f:
            f.write(b"5,F-02,2026-12-09T09:00:00+00:00,91")  # 无换行，模拟撕裂
            f.flush()
            os.fsync(f.fileno())
        srv.kill_hard()
        c = srv.start()
        rows_new = srv.disk_csv_rows("vol-000002")
        check("T4 撕裂尾行被截断", len(rows_new) == 2 and rows_new[-1][0] == "4",
              str(rows_new))
        st, r = c.req("POST", "/records",
                      {"furnace_id": "F-02", "temperature": 910.0})
        check("T4 截断后新记录占号5", st == 201 and r["record_no"] == 5, str(r))

        # ---------- T5 成功回执 ----------
        st, ack = c.req("POST", "/handovers/HD-1001/ack")
        check("T5 ack返回200", st == 200 and ack["acked"] is True)
        check("T5 回执末笔号=3", ack["last_record_no"] == 3)
        check("T5 卷上回执文件已落盘", os.path.exists(srv.receipt_path("vol-000001")))
        with open(srv.receipt_path("vol-000001"), encoding="utf-8") as f:
            receipt = json.load(f)
        check("T5 回执文件末笔号=3", receipt["last_record_no"] == 3
              and receipt["handover_id"] == "HD-1001", str(receipt))
        st, ack2 = c.req("POST", "/handovers/HD-1001/ack")
        check("T5 重复ack幂等", st == 200 and ack2["acked"] is True)

        # 质检通过 HTTP 取整卷 CSV（与盘上文件一致）
        st, body = c.req("GET", "/volumes/vol-000001/records", raw=True)
        check("T5 CSV接口内容与盘上一致",
              st == 200 and body.decode("utf-8").splitlines()
              == open(srv.csv_path("vol-000001"), encoding="utf-8").read().splitlines())

        # ---------- T6 取走旧卷后重启，新卷续写发号 ----------
        shutil.rmtree(os.path.join(data, "volumes", "vol-000001"))
        srv.kill_hard()
        c = srv.start()
        st, vols = c.req("GET", "/volumes")
        check("T6 旧卷取走后只剩新卷",
              [v["volume_id"] for v in vols["volumes"]] == ["vol-000002"])
        st, h = c.req("GET", "/health")
        check("T6 台账分界仍保证下一号=6", h["next_record_no"] == 6, str(h))
        st, r = c.req("POST", "/records",
                      {"furnace_id": "F-03", "temperature": 870.0})
        check("T6 续写记录号=6", st == 201 and r["record_no"] == 6
              and r["volume_id"] == "vol-000002", str(r))

        # ---------- T7 并发发号不重不漏 ----------
        def post_one(i):
            return c.req("POST", "/records",
                         {"furnace_id": f"F-{i}", "temperature": 800 + i})
        with ThreadPoolExecutor(max_workers=10) as ex:
            results = list(ex.map(post_one, range(20)))
        got = sorted(r[1]["record_no"] for r in results)
        check("T7 并发20笔全部201", all(r[0] == 201 for r in results))
        check("T7 记录号连续唯一 7..26", got == list(range(7, 27)), str(got))

        # ---------- T8 参数与404 ----------
        st, err = c.req("POST", "/records", {"temperature": 1})
        check("T8 缺furnace_id报400", st == 400)
        st, err = c.req("POST", "/records",
                        {"furnace_id": "F", "temperature": "hot"})
        check("T8 温度非数字报400", st == 400)
        st, _ = c.req("GET", "/volumes/vol-999999/records", raw=True)
        check("T8 未知卷404", st == 404)
        st, _ = c.req("POST", "/handovers/NOPE/ack")
        check("T8 未知交接单ack 404", st == 404)
        st, _ = c.req("POST", "/handovers", {})
        check("T8 缺handover_id 400", st == 400)

        # ---------- T9 跨卷偏置订正 ----------
        # 当前盘面：vol-000001 已 ack 且已被取走；vol-000002 活动，记录 4..26。
        # 先补几条带已知温度的记录，再造一个跨卷场景。
        for i, temp in enumerate([100.0, 101.0, 102.0], start=1):
            st, r = c.req("POST", "/records",
                          {"furnace_id": "F-01", "temperature": temp})
            check(f"T9 预置记录{len(nos)+i} 201", st == 201)
        last_pre = r["record_no"]

        st, ho = c.req("POST", "/handovers", {"handover_id": "HD-1002"})
        check("T9 封卷201", st == 201)
        check("T9 新卷vol-000003", ho["new_volume_id"] == "vol-000003")
        for temp in [200.0, 201.0]:
            st, r = c.req("POST", "/records",
                          {"furnace_id": "F-01", "temperature": temp})
        check("T9 新卷续写", st == 201 and r["volume_id"] == "vol-000003")

        # 跨 vol-000002 / vol-000003 的订正：+7.5
        lo = last_pre - 2
        hi = last_pre + 2
        st, cor = c.req("POST", "/corrections", {
            "correction_id": "CO-1001", "furnace_id": "F-01",
            "from_record_no": lo, "to_record_no": hi, "bias": 7.5})
        check("T9 订正返回201", st == 201, str(cor))
        check("T9 修改条数=5", cor["modified_count"] == 5, str(cor))
        check("T9 涉及两卷", cor["volume_ids"] == ["vol-000002", "vol-000003"],
              str(cor))
        check("T9 各卷修改条数", [v["modified_count"] for v in cor["volumes"]]
              == [3, 2], str(cor["volumes"]))
        rows2 = srv.disk_csv_rows("vol-000002")[1:]
        rows3 = srv.disk_csv_rows("vol-000003")
        check("T9 vol-000002 目标行已加偏置",
              [r[3] for r in rows2 if int(r[0]) >= lo] == ["107.5", "108.5", "109.5"],
              str(rows2[-3:]))
        check("T9 vol-000003 目标行已加偏置",
              [r[3] for r in rows3[1:]] == ["207.5", "208.5"], str(rows3))
        st, got = c.req("GET", "/corrections/CO-1001")
        check("T9 查单返回原结果", st == 200 and got["modified_count"] == 5
              and got["status"] == "applied" and got["volume_ids"] == cor["volume_ids"],
              str(got))

        # 同号同参数重发：原结果，不重复累加
        st, again = c.req("POST", "/corrections", {
            "correction_id": "CO-1001", "furnace_id": "F-01",
            "from_record_no": lo, "to_record_no": hi, "bias": 7.5})
        check("T9 同号同参返回200", st == 200)
        check("T9 重发返回原结果", again["modified_count"] == 5)
        rows2b = srv.disk_csv_rows("vol-000002")
        check("T9 重发不重复累加",
              [r[3] for r in rows2b[1:] if int(r[0]) == last_pre] == ["109.5"],
              str(rows2b[-1]))

        # 同号换参数：报错，盘面不变
        st, err = c.req("POST", "/corrections", {
            "correction_id": "CO-1001", "furnace_id": "F-01",
            "from_record_no": lo, "to_record_no": hi, "bias": 9.0})
        check("T9 同号换参报409", st == 409, str(err))
        check("T9 换参后盘面不变",
              [r[3] for r in srv.disk_csv_rows("vol-000002")[1:]
               if int(r[0]) == last_pre] == ["109.5"])

        # 越过当前最大已确认号：整单拒绝，各卷不变
        before2 = open(srv.csv_path("vol-000002"), "rb").read()
        before3 = open(srv.csv_path("vol-000003"), "rb").read()
        st, err = c.req("POST", "/corrections", {
            "correction_id": "CO-1002", "furnace_id": "F-01",
            "from_record_no": lo, "to_record_no": last_pre + 3, "bias": 1.0})
        check("T9 越过最大号拒绝", st in (400, 409), str(err))
        check("T9 拒绝后 vol-000002 不变",
              open(srv.csv_path("vol-000002"), "rb").read() == before2)
        check("T9 拒绝后 vol-000003 不变",
              open(srv.csv_path("vol-000003"), "rb").read() == before3)

        # 触及已 ack 号段（vol-000001 虽已移走）：整单拒绝
        st, err = c.req("POST", "/corrections", {
            "correction_id": "CO-1003", "furnace_id": "F-01",
            "from_record_no": 2, "to_record_no": 2, "bias": 1.0})
        check("T9 触及已ack号段拒绝", st in (400, 409, 404), str(err))

        # 停前先记录状态，用于强停恢复对照
        before2 = open(srv.csv_path("vol-000002"), "rb").read()
        before3 = open(srv.csv_path("vol-000003"), "rb").read()
        srv.kill_hard()

        # ---------- T10 重启后订正结果保持、新采样照常 ----------
        c = srv.start()
        check("T10 重启后 vol-000002 订正保持",
              open(srv.csv_path("vol-000002"), "rb").read() == before2)
        check("T10 重启后 vol-000003 订正保持",
              open(srv.csv_path("vol-000003"), "rb").read() == before3)
        st, got = c.req("GET", "/corrections/CO-1001")
        check("T10 重启后查单仍 applied", st == 200
              and got["modified_count"] == 5 and got["status"] == "applied")
        st, r = c.req("POST", "/records",
                      {"furnace_id": "F-09", "temperature": 777.0})
        check("T10 重启后仍可确认新记录", st == 201)
        check("T10 新记录号未回退", r["record_no"] == last_pre + 3, str(r))

        # ---------- T11 ack 定稿后不可再订正 ----------
        st, ho = c.req("POST", "/handovers", {"handover_id": "HD-1003"})
        check("T11 封卷201", st == 201)
        st, ack = c.req("POST", "/handovers/HD-1003/ack")
        check("T11 vol-000003 ack成功", st == 200 and ack["acked"] is True)
        before3 = open(srv.csv_path("vol-000003"), "rb").read()
        st, err = c.req("POST", "/corrections", {
            "correction_id": "CO-1004", "furnace_id": "F-01",
            "from_record_no": last_pre + 1, "to_record_no": last_pre + 1,
            "bias": 2.0})
        check("T11 ack后订正该卷被拒", st in (400, 409), str(err))
        check("T11 ack后 CSV 定稿未改",
              open(srv.csv_path("vol-000003"), "rb").read() == before3)

        # ---------- T12 订正落盘途中强停 → 重启只生效一次 ----------
        # 当前活动卷是 vol-000004（HD-1003 封出），写入三条同炉记录。
        trip = []
        for temp in [10.0, 20.0, 30.0]:
            st, r = c.req("POST", "/records",
                          {"furnace_id": "F-N", "temperature": temp})
            trip.append(r["record_no"])
        check("T12 预置三条", len(trip) == 3)

        # 直接在盘面模拟“台账已记、只改了一卷就强停”的半程状态：
        # 先正常做一次订正，再把 corrections.jsonl 的 commit 行删掉，
        # 并把其中一卷回滚成旧值，等价于“恢复途中强停”。
        st, cor = c.req("POST", "/corrections", {
            "correction_id": "CO-1005", "furnace_id": "F-N",
            "from_record_no": trip[0], "to_record_no": trip[2], "bias": 5.0})
        check("T12 订正成功", st == 201 and cor["modified_count"] == 3, str(cor))
        vid_trip = c.req("GET", "/health")[1]["active_volume"]
        srv.kill_hard()
        led = os.path.join(data, "corrections.jsonl")
        with open(led, encoding="utf-8") as f:
            lines = f.readlines()
        keep = [ln for ln in lines
                if not (json.loads(ln).get("event") == "correction_committed"
                        and json.loads(ln).get("correction_id") == "CO-1005")]
        with open(led, "w", encoding="utf-8") as f:
            f.writelines(keep)
        # 回滚第一行到原值，模拟只落了部分卷
        with open(srv.csv_path(vid_trip), "rb") as f:
            raw = f.read()
        raw = raw.replace(b"15", b"10", 1)  # 10+5 -> 10
        with open(srv.csv_path(vid_trip), "wb") as f:
            f.write(raw)
            f.flush()
            os.fsync(f.fileno())
        # 再追加一个撕裂的尾行，验证重启同时修复
        with open(srv.csv_path(vid_trip), "ab") as f:
            f.write(b"99,F-N,x,3")
            f.flush()
            os.fsync(f.fileno())

        c = srv.start()
        rows = srv.disk_csv_rows(vid_trip)[1:]
        vals = [r[3] for r in rows if r[1] == "F-N"]
        check("T12 重启后重放订正且只生效一次",
              vals == ["15", "25", "35"], str(vals))
        check("T12 重启后撕裂行已丢弃", all(r[0] != "99" for r in rows), str(rows))
        st, got = c.req("GET", "/corrections/CO-1005")
        check("T12 重启后查单 applied", st == 200 and got["status"] == "applied"
              and got["modified_count"] == 3)
        st, r = c.req("POST", "/records",
                      {"furnace_id": "F-N", "temperature": 40.0})
        check("T12 重启后新确认采样仍在", st == 201)

        # ---------- T13 订正与 ack 并发 ----------
        # vol-000004 已有记录；订正目标只落在新的活动卷 vol-000005，
        # 与 vol-000004 的 ack 并发，两个结果都必须成立。
        st, ho = c.req("POST", "/handovers", {"handover_id": "HD-1004"})
        check("T13 封卷201", st == 201 and ho["new_volume_id"] == "vol-000005")
        st, r = c.req("POST", "/records",
                      {"furnace_id": "F-P", "temperature": 60.0})
        nr = r["record_no"]

        results = {}

        def do_corr():
            return c.req("POST", "/corrections", {
                "correction_id": "CO-1006", "furnace_id": "F-P",
                "from_record_no": nr, "to_record_no": nr, "bias": 2.0})

        def do_ack():
            return c.req("POST", "/handovers/HD-1004/ack")

        with ThreadPoolExecutor(max_workers=2) as ex:
            f1 = ex.submit(do_corr)
            f2 = ex.submit(do_ack)
            results["corr"] = f1.result()
            results["ack"] = f2.result()
        st_a, ack = results["ack"]
        st_c, cor = results["corr"]
        check("T13 ack 成功", st_a == 200 and ack["acked"] is True, str(results))
        check("T13 订正结果确定(201或409)", st_c in (201, 409), str(results))
        rows5 = srv.disk_csv_rows("vol-000005")[1:]
        on_disk = [r[3] for r in rows5 if int(r[0]) == nr][0]
        if st_c == 201:
            check("T13 订正在 ack 定稿前生效而 ack 仍成功",
                  on_disk == "62" and cor["volume_ids"] == ["vol-000005"],
                  f"{on_disk}/{cor}")
        rows4 = srv.disk_csv_rows("vol-000004")[1:]
        check("T13 ack 后 vol-000004 盘面未残缺", len(rows4) >= 1)
        st, body = c.req("GET", "/volumes/vol-000004/records", raw=True)
        lines = body.decode("utf-8").splitlines()
        check("T13 ack 返回答与盘上 CSV 一致",
              lines == open(srv.csv_path("vol-000004"), encoding="utf-8"
                            ).read().splitlines())
        check("T13 每行四列无残缺", all(len(ln.split(",")) == 4 for ln in lines))

        srv.stop()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    print("\n%d 项失败" % len(failures) if failures else "\n全部测试通过 ✔")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
