"""本地固件更新服务。

连接回放台（模拟网关、采集节点与启动观察），在安排升级前评估固件组合
能否一直维持监测，下发更新后按试运行证据决定确认、回退或暂缓。

设计约定：
- 回放事件是现场唯一事实来源。服务只把操作决定（计划、命令、确认、
  回退、暂缓）写入本地日志；服务重开时重放事件重建现场，试运行是否
  达标一律按当前事件重新推导，不从日志恢复"曾经达标"。
- 证据按 boot_id 与 source_epoch 归集：电源断续后的新 boot 不继承旧
  boot 的能力证明，同名节点的新会话不继承旧会话的排空进度。
- transport 回执只证明收到资料，不构成排空；copy_receipt 只在其声明
  的范围内证明对端可读，不外推。

只依赖 Python 标准库。
"""

import argparse
import json
import threading
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parent


class Conflict(Exception):
    """操作与当前事实冲突（对应 HTTP 409）。payload 为可 JSON 化的说明。"""

    def __init__(self, payload):
        if not isinstance(payload, dict):
            payload = {"error": str(payload)}
        super().__init__(payload.get("error", "冲突"))
        self.payload = payload


class NotFound(Exception):
    pass


def wall_now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def http_json(method, url, payload=None, timeout=5.0):
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as reply:
        return json.loads(reply.read().decode("utf-8"))


# ---------- 区间工具（样本号为闭区间） ----------

def merge_ranges(ranges):
    """合并闭区间列表，返回排序后的不相交区间。"""
    out = []
    for lo, hi in sorted(ranges):
        if out and lo <= out[-1][1] + 1:
            out[-1][1] = max(out[-1][1], hi)
        else:
            out.append([lo, hi])
    return out


def range_covers(ranges, first, last):
    """ranges 的并集是否连续覆盖 [first, last]。"""
    return any(lo <= first and hi >= last for lo, hi in merge_ranges(ranges))


def frontier(ranges, start):
    """从 start 起连续覆盖能到达的最远样本号；start 未被覆盖时为 None。"""
    reach = start - 1
    for lo, hi in sorted(ranges):
        if lo > reach + 1:
            break
        reach = max(reach, hi)
    return reach if reach >= start else None


def subtract_ranges(ranges, first, last):
    """[first, last] 中尚未被 ranges 覆盖的部分。"""
    out = []
    cur = first
    for lo, hi in merge_ranges(ranges):
        if hi < cur:
            continue
        if lo > last:
            break
        if lo > cur:
            out.append([cur, min(lo - 1, last)])
        cur = max(cur, hi + 1)
        if cur > last:
            break
    if cur <= last:
        out.append([cur, last])
    return out


# ---------- 现场事实（由事件重建，不落盘） ----------

class Field:
    """回放事件推导出的现场事实；可整体丢弃后从事件流重放。"""

    def __init__(self):
        self.cursor = 0
        self.time = 0
        self.last_event = None
        self.notes = []
        self.by_seq = {}
        self.boots = {}         # gateway -> [boot]
        self.hellos = {}        # gateway -> [hello]
        self.reboots = {}       # gateway -> [reboot]
        self.buffers = {}       # node -> {source_epoch: buffer}
        self.observations = []  # 网关真实交付的观测
        self.transports = []    # 接收回执（不构成排空）
        self.receipts = []      # copy_receipt：对端确认可读的区间
        self.cited = []         # 监测端已引用的观测
        self.deploys = []

    def apply(self, ev):
        self.cursor = ev["seq"]
        self.time = max(self.time, ev.get("at", 0))
        self.last_event = ev
        self.by_seq[ev["seq"]] = ev
        kind = ev["kind"]
        dev = ev["device"]
        if kind == "boot":
            self.boots.setdefault(dev, []).append(ev)
        elif kind == "hello":
            self.hellos.setdefault(dev, []).append(ev)
        elif kind == "reboot":
            self.reboots.setdefault(dev, []).append(ev)
        elif kind == "buffer":
            self.buffers.setdefault(dev, {})[ev["source_epoch"]] = ev
        elif kind == "observation":
            self.observations.append(ev)
        elif kind == "transport":
            self.transports.append(ev)
        elif kind == "copy_receipt":
            self.receipts.append(ev)
        elif kind == "cited":
            self.cited.append(ev)
        elif kind == "deploy":
            self.deploys.append(ev)

    def note(self, text):
        self.notes.append({"at": self.time, "text": text})


# ---------- 操作日志（唯一落盘内容） ----------

class Store:
    """操作决定的本地日志（state.json）。事件推导的事实不落盘。"""

    def __init__(self, path):
        self.path = Path(path)
        if self.path.exists():
            self.data = json.loads(self.path.read_text(encoding="utf-8"))
        else:
            self.data = {"version": 1,
                         "next": {"plan": 1, "trial": 1, "decision": 1, "command": 1},
                         "plans": {}, "trials": {}, "decisions": []}

    def take_id(self, kind):
        n = self.data["next"][kind]
        self.data["next"][kind] = n + 1
        return f"{kind}-{n}"

    def save(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.data, ensure_ascii=False, indent=1), encoding="utf-8")
        tmp.replace(self.path)


# ---------- 更新服务 ----------

class UpdateService:
    def __init__(self, bench, policy, store_path):
        self.bench = bench.rstrip("/")
        self.policy = policy
        self.store = Store(store_path)
        self.field = Field()
        self.devices = {}
        self.last_error = None
        self._lock = threading.RLock()
        try:
            self.refresh_devices()
        except Exception as exc:  # 回放台暂不可达，等轮询恢复
            self.last_error = str(exc)

    # ---- 基础资料 ----

    def refresh_devices(self):
        self.devices = http_json("GET", self.bench + "/devices")

    def gateways(self):
        return [d for d, v in self.devices.items() if "slots" in v]

    def nodes(self):
        return [d for d, v in self.devices.items() if "zone" in v]

    def zones_of(self, gw):
        return list(self.devices[gw]["zones"])

    def nodes_of(self, zone):
        return [n for n in self.nodes() if self.devices[n]["zone"] == zone]

    def firmware(self, image):
        return self.policy["firmwares"].get(image)

    def node_encoding(self, node):
        info = self.policy["nodes"].get(node)
        return info["encoding"] if info else "?"

    def can_serve(self, image, node):
        """image 能否按线上协议与读取格式服务 node。"""
        fw = self.firmware(image)
        info = self.policy["nodes"].get(node)
        if not fw or not info:
            return False
        return info["wire"] in fw["wire"] and info["encoding"] in fw["read"]

    def can_read(self, image, fmt):
        fw = self.firmware(image)
        return bool(fw) and fmt in fw["read"]

    def readers_of(self, node, images):
        """在 images 给定的各网关版本下，哪些网关能服务 node。"""
        zone = self.devices.get(node, {}).get("zone")
        if zone is None:
            return []
        return [g for g in self.gateways()
                if zone in self.zones_of(g) and self.can_serve(images.get(g), node)]

    # ---- 事件轮询与现场重建 ----

    def poll_once(self, limit=100):
        with self._lock:
            try:
                if not self.devices:
                    self.refresh_devices()
                self._verify_anchor()
                data = http_json(
                    "GET", f"{self.bench}/events?after={self.field.cursor}&limit={limit}")
            except Exception as exc:  # 回放台暂不可达，下轮再试
                self.last_error = str(exc)
                return 0
            self.last_error = None
            events = data["events"]
            for ev in events:
                self.field.apply(ev)
            self.field.cursor = data["cursor"]
            return len(events)

    def _verify_anchor(self):
        """核对回放记录是否被更换（如下一批次）：已应用事件对不上就重建现场。

        操作日志保留；现场事实从记录起点重放，避免把上一批的成功或同名
        节点报告当成此次候选的证据。
        """
        if self.field.cursor <= 0 or self.field.last_event is None:
            return
        anchor = http_json("GET", f"{self.bench}/events?after={self.field.cursor - 1}&limit=1")["events"]
        if anchor and anchor[0] != self.field.last_event:
            self.field = Field()
            self.field.note("回放记录已更换，现场事实已重建；操作日志保留")
            self.refresh_devices()

    def poll_forever(self, interval, stop):
        while not stop.is_set():
            self.poll_once()
            stop.wait(interval)

    # ---- 现场派生事实 ----

    def current_boot(self, gw):
        boots = self.field.boots.get(gw)
        return boots[-1] if boots else None

    def current_image(self, gw):
        boot = self.current_boot(gw)
        return boot["image"] if boot else None

    def latest_buffer(self, node):
        bufs = self.field.buffers.get(node)
        if not bufs:
            return None
        epoch = max(bufs)
        return epoch, bufs[epoch]

    def deliveries(self, node, epoch, fmt=None):
        return [o for o in self.field.observations
                if o["node"] == node and o["source_epoch"] == epoch
                and (fmt is None or o["fmt"] == fmt)]

    def drained_by(self, gw, node, epoch):
        """gw 是否真正读取并交付了 node 该会话的全部待用数据（原格式）。"""
        buf = self.field.buffers.get(node, {}).get(epoch)
        if not buf:
            return False
        ranges = [(o["first"], o["last"])
                  for o in self.deliveries(node, epoch, fmt=buf["format"])
                  if o["device"] == gw]
        return range_covers(ranges, buf["first"], buf["last"])

    # ---- 动手前：组合评估 ----

    def evaluate_change(self, gw, target, targets):
        """评估把 gw 切到 target（组合内其他网关按 targets，缺省保持现状）。"""
        out = {"gateway": gw, "target": target, "verdict": "proceed", "reasons": [],
               "current_image": None, "candidate_slot": None, "serve": [],
               "drain_first": [], "lost": [], "window_gap": [], "rollback_formats": []}
        fw = self.firmware(target)
        cur = self.current_boot(gw)
        out["current_image"] = cur["image"] if cur else None
        if fw is None:
            out["verdict"] = "hold"
            out["reasons"].append(f"镜像 {target} 不在兼容资料中")
            return out
        if cur is None:
            out["verdict"] = "hold"
            out["reasons"].append("尚未看到该网关的启动记录，当前槽位与版本未知")
            return out
        if cur["image"] == target:
            out["verdict"] = "noop"
            out["reasons"].append(f"{gw} 已运行 {target}，无需更新")
            return out
        cand = [s for s in self.devices[gw]["slots"] if s != cur["slot"]]
        if not cand:
            out["verdict"] = "hold"
            out["reasons"].append("设备没有可留的候选启动槽位")
            return out
        out["candidate_slot"] = cand[0]
        post = {g: targets.get(g) or self.current_image(g) for g in self.gateways()}
        old_fw = self.firmware(cur["image"]) or {"read": []}
        out["rollback_formats"] = sorted(set(fw["write"]) - set(old_fw["read"]))
        for zone in self.zones_of(gw):
            for node in self.nodes_of(zone):
                served_now = self.can_serve(cur["image"], node)
                served_next = self.can_serve(target, node)
                readers = [h for h in self.gateways()
                           if h != gw and zone in self.zones_of(h) and self.can_serve(post[h], node)]
                if served_next:
                    out["serve"].append(node)
                elif served_now:
                    entry = {"node": node, "zone": zone}
                    buf = self.latest_buffer(node)
                    if buf:
                        epoch, b = buf
                        entry.update({"source_epoch": epoch, "first": b["first"],
                                      "last": b["last"], "format": b["format"],
                                      "drained": self.drained_by(gw, node, epoch)})
                        if not entry["drained"]:
                            out["reasons"].append(
                                f"{node}（{zone}）的待用数据 {b['first']}-{b['last']} 需先由 {gw} 排空，"
                                f"{target} 读不了 {self.node_encoding(node)}")
                    else:
                        entry["no_buffer"] = True
                    out["drain_first"].append(entry)
                if not served_next and not readers:
                    out["lost"].append({"zone": zone, "node": node})
                    out["reasons"].append(f"区域 {zone} 将失去 {node} 的可用读端")
            live_after = [n for n in self.nodes_of(zone)
                          if self.can_serve(target, n)
                          or any(self.can_serve(post[h], n) for h in self.gateways()
                                 if h != gw and zone in self.zones_of(h))]
            need = self.policy["zone_min_live"].get(zone, 0)
            if len(live_after) < need:
                out["reasons"].append(
                    f"区域 {zone} 组合后可用观测 {len(live_after)} 低于约定 {need}")
            others = [h for h in self.gateways() if h != gw and zone in self.zones_of(h)
                      and any(self.can_serve(post[h], n) for n in self.nodes_of(zone))]
            if not others:
                out["window_gap"].append(zone)
        if out["reasons"]:
            out["verdict"] = "hold"
        return out

    def combinations(self):
        """各网关当前版本与每个候选镜像的组合评估（当前支持的组合）。"""
        with self._lock:
            out = {}
            for gw in self.gateways():
                cur = self.current_boot(gw)
                cands = {}
                for img in sorted(self.policy["firmwares"]):
                    if cur and img == cur["image"]:
                        continue
                    cands[img] = self.evaluate_change(gw, img, {gw: img})
                out[gw] = {"current_image": cur["image"] if cur else None,
                           "current_slot": cur["slot"] if cur else None,
                           "slots": self.devices[gw]["slots"],
                           "candidates": cands}
            return {"gateways": out, "firmwares": self.policy["firmwares"],
                    "nodes": self.policy["nodes"]}

    # ---- 计划与下发 ----

    def create_plan(self, change, targets):
        with self._lock:
            if not isinstance(targets, dict) or not targets:
                raise ValueError("targets 须为 网关->镜像 的非空对象")
            for gw, img in targets.items():
                if gw not in self.gateways():
                    raise NotFound(f"未知网关 {gw}")
                if not isinstance(img, str) or not img:
                    raise ValueError("镜像名须为非空字符串")
            plan = {"id": self.store.take_id("plan"), "change": change,
                    "targets": dict(targets), "created_field": self.field.time,
                    "created_wall": wall_now()}
            self.store.data["plans"][plan["id"]] = plan
            self.store.save()
            return self.plan_view(plan["id"])

    def plan_view(self, plan_id):
        with self._lock:
            plan = self.store.data["plans"].get(plan_id)
            if not plan:
                raise NotFound(f"没有计划 {plan_id}")
            view = json.loads(json.dumps(plan))
            view["gateways"] = {gw: self.evaluate_change(gw, img, plan["targets"])
                                for gw, img in plan["targets"].items()}
            return view

    def issue(self, plan_id, gw):
        """下发更新。命令回执只是收件凭据，设备动作以启动记录为准。"""
        with self._lock:
            plan = self.store.data["plans"].get(plan_id)
            if not plan:
                raise NotFound(f"没有计划 {plan_id}")
            target = plan["targets"].get(gw)
            if not target:
                raise NotFound(f"计划 {plan_id} 不包含网关 {gw}")
            ev = self.evaluate_change(gw, target, plan["targets"])
            if ev["verdict"] == "noop":
                raise Conflict({"error": f"{gw} 已运行 {target}，无需更新", "evaluation": ev})
            if ev["verdict"] != "proceed":
                raise Conflict({"error": "组合评估为暂缓，不下发", "evaluation": ev})
            if self.open_trial(gw):
                raise Conflict({"error": f"{gw} 已有进行中的试运行",
                                "trial": self.open_trial(gw)["id"]})
            cmd_id = self.store.take_id("command")
            try:
                receipt = http_json("POST", self.bench + "/commands",
                                    {"device": gw, "action": "update", "id": cmd_id,
                                     "image": target, "slot": ev["candidate_slot"]})
            except Exception as exc:
                raise Conflict({"error": f"回放台不可达，命令未发出：{exc}"})
            tr = {"id": self.store.take_id("trial"), "plan": plan_id, "gateway": gw,
                  "target_image": target, "candidate_slot": ev["candidate_slot"],
                  "previous_image": ev["current_image"],
                  "previous_slot": self.current_boot(gw)["slot"],
                  "issued_field": self.field.time,
                  "command": {"id": cmd_id, "receipt": receipt},
                  "held": False, "decision": None, "closed": False}
            self.store.data["trials"][tr["id"]] = tr
            dec = self._record("issue", gw, plan_id=plan_id, trial=tr["id"],
                               facts={"command": cmd_id, "receipt": receipt,
                                      "candidate_slot": ev["candidate_slot"],
                                      "note": "命令回执只是收件凭据，设备动作以启动记录为准"},
                               protected=self._protected_drain(ev))
            self.store.save()
            view = self.trial_view(tr["id"])
            view["decision"] = dec["id"]
            return view

    # ---- 试运行 ----

    def open_trial(self, gw):
        for tid in reversed(list(self.store.data["trials"])):
            tr = self.store.data["trials"][tid]
            if tr["gateway"] == gw and not tr["closed"]:
                return tr
        return None

    def trial_boots(self, tr):
        return [b for b in self.field.boots.get(tr["gateway"], [])
                if b["slot"] == tr["candidate_slot"] and b["image"] == tr["target_image"]]

    def trial_status(self, tr):
        cur = self.current_boot(tr["gateway"])
        dec = tr["decision"]
        if dec and dec["kind"] == "confirmed":
            return "confirmed" if cur and cur["image"] == tr["target_image"] else "confirmed_drift"
        if dec and dec["kind"] == "rollback_issued":
            if cur and cur["slot"] == tr["previous_slot"] and cur["image"] == tr["previous_image"]:
                return "rolled_back"
            return "rolling_back"
        if cur and cur["slot"] == tr["candidate_slot"] and cur["image"] == tr["target_image"]:
            status = "active"
        elif self.trial_boots(tr):
            status = "interrupted"  # 曾进入候选槽，当前已不在（如掉电回退）
        else:
            status = "issued"
        return status + ("+held" if tr["held"] else "")

    def evaluate_trial(self, tr):
        """按当前事件推导试运行是否达标。心跳只是必要条件之一。"""
        with self._lock:
            gw = tr["gateway"]
            target = tr["target_image"]
            cur = self.current_boot(gw)
            tids = {b["boot_id"] for b in self.trial_boots(tr)}
            ev = {"gateway": gw, "target": target, "candidate_slot": tr["candidate_slot"],
                  "current": cur, "trial_boots": sorted(tids),
                  "runner": False, "heartbeat": False, "stale_hellos": [],
                  "nodes": [], "cross_reads": {"ok": False, "receipts": []},
                  "zones": [], "missing": [], "pass": False}
            ev["runner"] = bool(cur) and cur["slot"] == tr["candidate_slot"] \
                and cur["image"] == target
            if not ev["runner"]:
                now = f"{cur['slot']}/{cur['image']}" if cur else "未知"
                ev["missing"].append(
                    f"当前运行的不是候选 {tr['candidate_slot']}/{target}（当前：{now}）")
            hellos = self.field.hellos.get(gw, [])
            if cur:
                ev["heartbeat"] = any(h["boot_id"] == cur["boot_id"] for h in hellos)
                ev["stale_hellos"] = sorted({h["boot_id"] for h in hellos
                                             if h["boot_id"] != cur["boot_id"]})
            if ev["runner"] and not ev["heartbeat"]:
                note = f"缺少当前启动 {cur['boot_id']} 的心跳"
                if ev["stale_hellos"]:
                    note += f"（{', '.join(ev['stale_hellos'])} 的心跳属于已失效启动，不算数）"
                ev["missing"].append(note)
            nodes = []
            for zone in self.zones_of(gw):
                for node in self.nodes_of(zone):
                    if node not in nodes:
                        nodes.append(node)
            for node in nodes:
                item = self._trial_node_item(tr, node, cur, tids)
                ev["nodes"].append(item)
                ev["missing"].extend(item["missing"])
            receipts = []
            for r in self.field.receipts:
                if r["device"] == gw:
                    continue
                for o in self.field.observations:
                    if (o["boot_id"] in tids and o["node"] == r["node"]
                            and o["source_epoch"] == r["source_epoch"]
                            and r["first"] <= o["last"] and r["last"] >= o["first"]):
                        receipts.append({"by": r["device"], "node": r["node"],
                                         "source_epoch": r["source_epoch"],
                                         "first": r["first"], "last": r["last"],
                                         "fmt": r["fmt"], "seq": r["seq"]})
                        break
            ev["cross_reads"] = {"ok": bool(receipts), "receipts": receipts}
            if not receipts:
                ev["missing"].append(
                    "缺少对端网关对本试运行交付区间的 copy_receipt（跨网关真实读取未证实）")
            fresh_for_s = self.policy["fresh_for_s"]
            for zone in self.zones_of(gw):
                live, stale = [], []
                for node in self.nodes_of(zone):
                    buf = self.latest_buffer(node)
                    if not buf:
                        continue
                    epoch, _ = buf
                    last_at = max((o["at"] for o in self.deliveries(node, epoch)), default=None)
                    fresh = last_at is not None and self.field.time - last_at <= fresh_for_s
                    (live if fresh else stale).append(node)
                need = self.policy["zone_min_live"].get(zone, 0)
                ok = len(live) >= need
                ev["zones"].append({"zone": zone, "live": live, "stale": stale,
                                    "need": need, "ok": ok})
                if not ok:
                    ev["missing"].append(
                        f"区域 {zone} 在 {fresh_for_s}s 有效期内的关键观测不足"
                        f"（存活 {len(live)}/{need}）")
            nodes_ok = all(i["ok"] for i in ev["nodes"] if i["state"] == "checked")
            ev["pass"] = (ev["runner"] and ev["heartbeat"] and nodes_ok
                          and ev["cross_reads"]["ok"] and all(z["ok"] for z in ev["zones"]))
            return ev

    def _trial_node_item(self, tr, node, cur, tids):
        gw = tr["gateway"]
        item = {"node": node, "state": "checked", "ok": True, "missing": []}
        if not self.can_serve(tr["target_image"], node):
            item["state"] = "served_elsewhere"
            item["readers"] = [g for g in self.gateways() if g != gw
                               and self.can_serve(self.current_image(g), node)]
            return item
        buf = self.latest_buffer(node)
        if not buf:
            item["state"] = "silent"
            item["note"] = "该节点尚未报告缓冲，无法核实读取"
            return item
        epoch, b = buf
        fmt = b["format"]
        dels = self.deliveries(node, epoch, fmt=fmt)
        all_ranges = [(o["first"], o["last"]) for o in dels]
        cur_ranges = [[o["first"], o["last"]] for o in dels
                      if cur and o["boot_id"] == cur["boot_id"]]
        front = frontier(all_ranges, b["first"])
        max_delivered = max((hi for _, hi in all_ranges), default=None)
        sequence_alive = front is not None and front == max_delivered
        item.update({
            "source_epoch": epoch,
            "buffer": {"first": b["first"], "last": b["last"], "format": fmt, "seq": b["seq"]},
            "delivered": merge_ranges(all_ranges),
            "delivered_by_current_boot": cur_ranges,
            "frontier": front,
            "drained": range_covers(all_ranges, b["first"], b["last"]),
            "sequence_alive": sequence_alive,
            "transports": [{"token": t["token"], "first": t["first"], "last": t["last"],
                            "seq": t["seq"]}
                           for t in self.field.transports
                           if t["device"] == gw and t["node"] == node
                           and t["first"] <= b["last"] and t["last"] >= b["first"]],
            "transport_note": "接收回执只证明收到资料，不构成排空证明"})
        if not cur_ranges:
            who = cur["boot_id"] if cur else "?"
            item["missing"].append(f"节点 {node}（会话 {epoch}）当前启动 {who} 未交付观测")
        if not sequence_alive:
            item["missing"].append(
                f"节点 {node}（会话 {epoch}）采样序号未从 {b['first']} 连续拾回")
        item["ok"] = not item["missing"]
        return item

    # ---- 回退把关 ----

    def evaluate_rollback(self, tr):
        """回退是否保住已交付与被引用的观测。

        试运行期间以旧槽读不了的格式交付的区间，须已被对端 copy_receipt
        留存，或源缓冲仍在且回退后的组合里仍有可读端；被监测端引用的
        观测在回退后必须仍有可用读端。
        """
        with self._lock:
            gw = tr["gateway"]
            prev = tr["previous_image"]
            prev_fw = self.firmware(prev) or {"read": []}
            tids = {b["boot_id"] for b in self.trial_boots(tr)}
            unreadable = sorted(set(self.firmware(tr["target_image"])["write"])
                                - set(prev_fw["read"]))
            post = {g: (prev if g == gw else self.current_image(g)) for g in self.gateways()}
            must = []
            for o in self.field.observations:
                if o["boot_id"] not in tids or o["fmt"] not in unreadable:
                    continue
                receipts = [r for r in self.field.receipts
                            if r["device"] != gw and r["node"] == o["node"]
                            and r["source_epoch"] == o["source_epoch"]
                            and r["fmt"] == o["fmt"]
                            and self.can_read(self.current_image(r["device"]), o["fmt"])]
                covered = range_covers([(r["first"], r["last"]) for r in receipts],
                                       o["first"], o["last"])
                buf = self.field.buffers.get(o["node"], {}).get(o["source_epoch"])
                source_ok = (bool(buf) and buf["first"] <= o["first"]
                             and buf["last"] >= o["last"]
                             and bool(self.readers_of(o["node"], post)))
                cited = [{"first": c["first"], "last": c["last"], "seq": c["seq"]}
                         for c in self.field.cited
                         if c["node"] == o["node"] and c["source_epoch"] == o["source_epoch"]
                         and c["first"] <= o["last"] and c["last"] >= o["first"]]
                must.append({"node": o["node"], "source_epoch": o["source_epoch"],
                             "first": o["first"], "last": o["last"], "fmt": o["fmt"],
                             "delivered_seq": o["seq"], "cited": cited,
                             "retained": covered,
                             "retained_via": [r["seq"] for r in receipts] if covered else [],
                             "source_available": source_ok})
            blocked = [e for e in must if not e["retained"] and not e["source_available"]]
            for c in self.field.cited:
                if not self.readers_of(c["node"], post):
                    blocked.append({"node": c["node"], "source_epoch": c["source_epoch"],
                                    "first": c["first"], "last": c["last"],
                                    "fmt": self._cited_fmt(c), "cited_seq": c["seq"],
                                    "reason": "被引用观测在回退后的组合里没有可用读端"})
            can_continue = sorted(n for n in self.nodes() if self.readers_of(n, post))
            cannot = sorted(n for n in self.nodes() if not self.readers_of(n, post))
            needed = []
            for b in blocked:
                if "reason" in b:
                    needed.append(
                        f"{b['node']}（会话 {b['source_epoch']}）{b['first']}-{b['last']} "
                        f"被监测端引用，回退后的组合里须保留可读 {b['fmt']} 的在线网关")
                else:
                    needed.append(
                        f"需要可读 {b['fmt']} 的对端网关对 {b['node']}（会话 {b['source_epoch']}）"
                        f"{b['first']}-{b['last']} 的 copy_receipt，或保留可读该格式的在线网关")
            return {"ok": not blocked, "previous_image": prev,
                    "unreadable_formats": unreadable, "must_retain": must,
                    "blocked": blocked, "can_continue": can_continue,
                    "cannot_continue": cannot, "needed_evidence": needed}

    def _cited_fmt(self, c):
        for seq in c.get("refs", []):
            ev = self.field.by_seq.get(seq)
            if ev and ev.get("kind") == "observation":
                return ev["fmt"]
        return self.node_encoding(c["node"])

    # ---- 确认 / 回退 / 暂缓 ----

    def confirm(self, gw, note=""):
        with self._lock:
            tr = self.open_trial(gw)
            if not tr:
                raise NotFound(f"{gw} 没有进行中的试运行")
            ev = self.evaluate_trial(tr)
            if not ev["pass"]:
                raise Conflict({"error": "试运行证据不足，不能确认",
                                "missing": ev["missing"], "evaluation": ev})
            dec = self._record("confirm", gw, plan_id=tr["plan"], trial=tr["id"], note=note,
                               facts={"boot_id": ev["current"]["boot_id"],
                                      "image": tr["target_image"],
                                      "slot": tr["candidate_slot"]},
                               protected=self._protected_confirm(tr, ev))
            tr["decision"] = {"kind": "confirmed", "decision": dec["id"],
                              "at_field": self.field.time}
            tr["closed"] = True
            self.store.save()
            return {"decision": dec, "trial": self.trial_view(tr["id"])}

    def rollback(self, gw, note=""):
        with self._lock:
            tr = self.open_trial(gw)
            if not tr:
                raise NotFound(f"{gw} 没有进行中的试运行")
            safe = self.evaluate_rollback(tr)
            if not safe["ok"]:
                raise Conflict({"error": "回退会丢失已交付或被引用的观测，暂不可回退",
                                "needed_evidence": safe["needed_evidence"],
                                "must_retain": safe["must_retain"],
                                "can_continue": safe["can_continue"],
                                "cannot_continue": safe["cannot_continue"]})
            cmd_id = self.store.take_id("command")
            try:
                receipt = http_json("POST", self.bench + "/commands",
                                    {"device": gw, "action": "rollback", "id": cmd_id,
                                     "image": tr["previous_image"],
                                     "slot": tr["previous_slot"]})
            except Exception as exc:
                raise Conflict({"error": f"回放台不可达，命令未发出：{exc}"})
            dec = self._record("rollback", gw, plan_id=tr["plan"], trial=tr["id"], note=note,
                               facts={"command": cmd_id, "receipt": receipt,
                                      "to": {"slot": tr["previous_slot"],
                                             "image": tr["previous_image"]}},
                               protected=safe["must_retain"])
            tr["decision"] = {"kind": "rollback_issued", "decision": dec["id"],
                              "at_field": self.field.time}
            tr["closed"] = True
            self.store.save()
            return {"decision": dec, "trial": self.trial_view(tr["id"])}

    def hold(self, gw, note="", held=True):
        """临时停在现状（或取消暂缓）。不下发任何命令，设备保持当前状态。"""
        with self._lock:
            tr = self.open_trial(gw)
            if not tr:
                raise NotFound(f"{gw} 没有进行中的试运行")
            tr["held"] = held
            dec = self._record("hold" if held else "resume", gw, plan_id=tr["plan"],
                               trial=tr["id"], note=note, facts={},
                               protected=self._protected_pending(tr) if held else [])
            self.store.save()
            return {"decision": dec, "trial": self.trial_view(tr["id"])}

    # ---- 决定保护了哪些仍在处理的观测 ----

    def _protected_drain(self, ev):
        """下发时：组合要求先排空且已排空的待用数据及其交付证据。"""
        out = []
        for d in ev.get("drain_first", []):
            if not d.get("drained"):
                continue
            refs = [o["seq"] for o in self.deliveries(d["node"], d["source_epoch"],
                                                      fmt=d["format"])
                    if o["device"] == ev["gateway"]]
            out.append({"node": d["node"], "source_epoch": d["source_epoch"],
                        "first": d["first"], "last": d["last"], "fmt": d["format"],
                        "state": "drained_before_switch", "refs": refs})
        return out

    def _protected_confirm(self, tr, ev):
        """确认时：试运行已交付的区间（含被引用标记）与仍在处理的余量。"""
        out = []
        for item in ev["nodes"]:
            if item["state"] != "checked":
                continue
            node, epoch, fmt = item["node"], item["source_epoch"], item["buffer"]["format"]
            dels = self.deliveries(node, epoch, fmt=fmt)
            cited = [c for c in self.field.cited
                     if c["node"] == node and c["source_epoch"] == epoch]
            for lo, hi in item["delivered"]:
                out.append({"node": node, "source_epoch": epoch, "first": lo, "last": hi,
                            "fmt": fmt, "state": "delivered",
                            "by": sorted({o["device"] for o in dels
                                          if o["first"] <= hi and o["last"] >= lo}),
                            "refs": [o["seq"] for o in dels
                                     if o["first"] <= hi and o["last"] >= lo],
                            "cited": [{"first": c["first"], "last": c["last"], "seq": c["seq"]}
                                      for c in cited
                                      if c["first"] <= hi and c["last"] >= lo]})
            for lo, hi in subtract_ranges(item["delivered"], item["buffer"]["first"],
                                          item["buffer"]["last"]):
                out.append({"node": node, "source_epoch": epoch, "first": lo, "last": hi,
                            "fmt": fmt, "state": "pending", "buffer_seq": item["buffer"]["seq"]})
        return out

    def _protected_pending(self, tr):
        """暂缓时：各节点缓冲里仍未交付、靠现状保住的区间。"""
        out = []
        gw = tr["gateway"]
        seen = []
        for zone in self.zones_of(gw):
            for node in self.nodes_of(zone):
                if node in seen:
                    continue
                seen.append(node)
                buf = self.latest_buffer(node)
                if not buf:
                    continue
                epoch, b = buf
                delivered = [(o["first"], o["last"])
                             for o in self.deliveries(node, epoch, fmt=b["format"])]
                for lo, hi in subtract_ranges(delivered, b["first"], b["last"]):
                    out.append({"node": node, "source_epoch": epoch, "first": lo, "last": hi,
                                "fmt": b["format"], "state": "pending",
                                "buffer_seq": b["seq"]})
        return out

    def _record(self, kind, gw, plan_id=None, trial=None, note="", facts=None,
                protected=None):
        dec = {"id": self.store.take_id("decision"), "kind": kind, "gateway": gw,
               "plan": plan_id, "trial": trial, "note": note,
               "at_field": self.field.time, "at_wall": wall_now(),
               "facts": facts or {}, "protected": protected or []}
        self.store.data["decisions"].append(dec)
        return dec

    # ---- 视图 ----

    def trial_view(self, trial_id):
        with self._lock:
            tr = self.store.data["trials"].get(trial_id)
            if not tr:
                raise NotFound(f"没有试运行 {trial_id}")
            view = json.loads(json.dumps(tr))
            view["status"] = self.trial_status(tr)
            view["evaluation"] = self.evaluate_trial(tr)
            view["rollback"] = self.evaluate_rollback(tr)
            return view

    def trials_view(self):
        with self._lock:
            return [self.trial_view(tid) for tid in self.store.data["trials"]]

    def trial_view_for_gateway(self, gw):
        with self._lock:
            for tid in reversed(list(self.store.data["trials"])):
                if self.store.data["trials"][tid]["gateway"] == gw:
                    return self.trial_view(tid)
            raise NotFound(f"{gw} 没有试运行记录")

    def decision_view(self, dec_id):
        with self._lock:
            for dec in self.store.data["decisions"]:
                if dec["id"] == dec_id:
                    return dec
            raise NotFound(f"没有决定 {dec_id}")

    def status(self):
        with self._lock:
            gws = {}
            for gw in self.gateways():
                cur = self.current_boot(gw)
                hello = "none"
                if cur:
                    if any(h["boot_id"] == cur["boot_id"]
                           for h in self.field.hellos.get(gw, [])):
                        hello = "ok"
                    elif self.field.hellos.get(gw):
                        hello = "stale"
                tr = self.open_trial(gw)
                gws[gw] = {"current": cur, "hello": hello,
                           "trial": {"id": tr["id"], "status": self.trial_status(tr),
                                     "target": tr["target_image"]} if tr else None}
            return {"field_time": self.field.time, "cursor": self.field.cursor,
                    "bench": self.bench, "bench_error": self.last_error,
                    "gateways": gws, "zones": self.zones_view()["zones"],
                    "notes": self.field.notes[-5:]}

    def zones_view(self):
        with self._lock:
            images = {g: self.current_image(g) for g in self.gateways()}
            zones = {}
            names = sorted({z for gw in self.gateways() for z in self.zones_of(gw)})
            for zone in names:
                nodes = []
                for node in self.nodes_of(zone):
                    buf = self.latest_buffer(node)
                    last_at = None
                    if buf:
                        last_at = max((o["at"] for o in self.deliveries(node, buf[0])),
                                      default=None)
                    fresh = (last_at is not None
                             and self.field.time - last_at <= self.policy["fresh_for_s"])
                    nodes.append({"node": node, "readers": self.readers_of(node, images),
                                  "last_delivery_at": last_at, "fresh": fresh})
                need = self.policy["zone_min_live"].get(zone, 0)
                serviceable = [n["node"] for n in nodes if n["readers"]]
                zones[zone] = {"nodes": nodes, "serviceable": serviceable,
                               "live": [n["node"] for n in nodes if n["fresh"]],
                               "min_live": need, "ok": len(serviceable) >= need}
            return {"zones": zones, "field_time": self.field.time,
                    "fresh_for_s": self.policy["fresh_for_s"]}

    def facts(self):
        """试运行事实：启动记录、心跳有效性、缓冲、交付、回执与引用。"""
        with self._lock:
            gws = {}
            for gw in self.gateways():
                cur = self.current_boot(gw)
                gws[gw] = {
                    "boots": self.field.boots.get(gw, []),
                    "current": cur,
                    "hellos": [{"boot_id": h["boot_id"], "at": h["at"], "seq": h["seq"],
                                "valid": bool(cur) and h["boot_id"] == cur["boot_id"]}
                               for h in self.field.hellos.get(gw, [])],
                    "reboots": self.field.reboots.get(gw, [])}
            nodes = {}
            for node in self.nodes():
                bufs = self.field.buffers.get(node, {})
                entry = {"zone": self.devices[node]["zone"],
                         "buffers": list(bufs.values())}
                latest = self.latest_buffer(node)
                if latest:
                    epoch, b = latest
                    dels = self.deliveries(node, epoch)
                    entry["latest_epoch"] = epoch
                    entry["deliveries"] = dels
                    entry["delivered"] = merge_ranges([(o["first"], o["last"]) for o in dels])
                    entry["drained"] = range_covers(entry["delivered"], b["first"], b["last"])
                    entry["frontier"] = frontier([(o["first"], o["last"]) for o in dels],
                                                 b["first"])
                entry["transports"] = [t for t in self.field.transports if t["node"] == node]
                entry["transport_note"] = "接收回执只证明收到资料，不构成排空证明"
                entry["receipts"] = [r for r in self.field.receipts if r["node"] == node]
                entry["cited"] = [c for c in self.field.cited if c["node"] == node]
                nodes[node] = entry
            return {"field_time": self.field.time, "cursor": self.field.cursor,
                    "gateways": gws, "nodes": nodes, "deploys": self.field.deploys,
                    "notes": self.field.notes}


# ---------- HTTP 接口（仅回环） ----------

def make_api(service, port):
    class Handler(BaseHTTPRequestHandler):
        def reply(self, status, obj):
            data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def read_json(self):
            length = int(self.headers.get("Content-Length") or 0)
            if not length:
                return {}
            body = json.loads(self.rfile.read(length))
            if not isinstance(body, dict):
                raise ValueError("请求体须为 JSON 对象")
            return body

        def do_GET(self):
            try:
                self.reply(200, self.route_get(urlsplit(self.path).path))
            except NotFound as exc:
                self.reply(404, {"error": str(exc)})

        def do_POST(self):
            try:
                self.reply(200, self.route_post(urlsplit(self.path).path, self.read_json()))
            except NotFound as exc:
                self.reply(404, {"error": str(exc)})
            except Conflict as exc:
                self.reply(409, exc.payload)
            except (ValueError, KeyError) as exc:
                self.reply(400, {"error": f"请求不合法：{exc}"})

        def route_get(self, path):
            parts = [p for p in path.split("/") if p]
            if not parts:
                return {"service": "本地固件更新服务",
                        "routes": ["/status", "/facts", "/zones", "/combinations",
                                   "/plans", "/trials", "/trials/{网关}", "/decisions"]}
            if parts == ["status"]:
                return service.status()
            if parts == ["facts"]:
                return service.facts()
            if parts == ["zones"]:
                return service.zones_view()
            if parts == ["combinations"]:
                return service.combinations()
            if parts == ["plans"]:
                return {"plans": [service.plan_view(pid)
                                  for pid in service.store.data["plans"]]}
            if len(parts) == 2 and parts[0] == "plans":
                return service.plan_view(parts[1])
            if parts == ["trials"]:
                return {"trials": service.trials_view()}
            if len(parts) == 2 and parts[0] == "trials":
                return service.trial_view_for_gateway(parts[1])
            if parts == ["decisions"]:
                return {"decisions": service.store.data["decisions"]}
            if len(parts) == 2 and parts[0] == "decisions":
                return service.decision_view(parts[1])
            raise NotFound("路径不存在")

        def route_post(self, path, body):
            parts = [p for p in path.split("/") if p]
            if parts == ["plans"]:
                return service.create_plan(body.get("change", ""), body.get("targets") or {})
            if len(parts) == 3 and parts[0] == "plans" and parts[2] == "issue":
                return service.issue(parts[1], body.get("gateway", ""))
            if len(parts) == 3 and parts[0] == "trials":
                note = body.get("note", "")
                if parts[2] == "confirm":
                    return service.confirm(parts[1], note)
                if parts[2] == "rollback":
                    return service.rollback(parts[1], note)
                if parts[2] == "hold":
                    return service.hold(parts[1], note, True)
                if parts[2] == "resume":
                    return service.hold(parts[1], note, False)
            raise NotFound("路径不存在")

        def log_message(self, fmt, *args):
            pass

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


def main():
    cli = argparse.ArgumentParser(description="本地固件更新服务")
    cli.add_argument("--bench", default="http://127.0.0.1:8765", help="回放台地址")
    cli.add_argument("--listen", type=int, default=8800, help="本服务侦听端口（回环）")
    cli.add_argument("--policy", type=Path, default=ROOT / "policy.json", help="约定业务配置")
    cli.add_argument("--state", type=Path, default=ROOT / ".update-state", help="操作日志目录")
    cli.add_argument("--interval", type=float, default=0.5, help="事件轮询间隔秒")
    args = cli.parse_args()
    policy = json.loads(args.policy.read_text(encoding="utf-8"))
    service = UpdateService(args.bench, policy, args.state / "state.json")
    stop = threading.Event()
    worker = threading.Thread(target=service.poll_forever,
                              args=(args.interval, stop), daemon=True)
    worker.start()
    with make_api(service, args.listen) as server:
        print(f"更新服务监听 127.0.0.1:{server.server_port}，回放台 {args.bench}", flush=True)
        print("值班操作见 ops.py（status/facts/combinations/plan/issue/confirm/rollback/"
              "hold/decisions）", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            stop.set()
            worker.join(timeout=2)


if __name__ == "__main__":
    main()
