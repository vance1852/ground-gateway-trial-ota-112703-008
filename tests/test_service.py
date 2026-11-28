"""更新服务的本机核验：组合评估、证据范围、回退把关、重启语义。"""

import json
import tempfile
import threading
import unittest
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from bench import load_scene, make_server
from service import (Conflict, UpdateService, frontier, make_api, merge_ranges,
                     range_covers, subtract_ranges)

ROOT = Path(__file__).resolve().parents[1]
POLICY = json.loads((ROOT / "policy.json").read_text(encoding="utf-8"))


def boot_world(rows):
    tmp = tempfile.TemporaryDirectory()
    bench = make_server(rows, 0)
    threading.Thread(target=bench.serve_forever, daemon=True).start()
    svc = UpdateService(f"http://127.0.0.1:{bench.server_port}", POLICY,
                        Path(tmp.name) / "state.json")
    return svc, bench, tmp


def drain(svc):
    while svc.poll_once():
        pass


class RangeTest(unittest.TestCase):
    def test_helpers(self):
        self.assertEqual(merge_ranges([(5, 7), (1, 3), (4, 4), (9, 9)]), [[1, 7], [9, 9]])
        self.assertTrue(range_covers([(1, 3), (4, 9)], 1, 9))
        self.assertFalse(range_covers([(1, 3), (5, 9)], 1, 9))
        self.assertEqual(frontier([(75, 83), (84, 88)], 75), 88)
        self.assertIsNone(frontier([(84, 88)], 75))
        self.assertEqual(subtract_ranges([(75, 83)], 75, 88), [[84, 88]])
        self.assertEqual(subtract_ranges([(75, 88)], 75, 88), [])


class PreflightTest(unittest.TestCase):
    def setUp(self):
        self.svc, self.bench, self.tmp = boot_world(load_scene())
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(self.bench.shutdown)
        self.svc.poll_once(limit=6)  # 计划时刻：启动记录、缓冲、F-13 发布

    def test_combination_verdicts(self):
        plan = self.svc.create_plan("F-13", {"G1": "rel2", "G2": "rel3"})
        g1, g2 = plan["gateways"]["G1"], plan["gateways"]["G2"]
        # G1：rel2 与旧缓存、新采样都有共同格式，可先行
        self.assertEqual(g1["verdict"], "proceed")
        self.assertEqual(g1["current_image"], "rel1")
        self.assertEqual(g1["candidate_slot"], "B")
        self.assertEqual(g1["serve"], ["S1", "S3"])
        self.assertEqual(g1["rollback_formats"], ["r2"])
        self.assertEqual(g1["window_gap"], ["north"])
        # G2：rel3 丢掉 south 唯一的读端，暂缓
        self.assertEqual(g2["verdict"], "hold")
        self.assertEqual(g2["lost"], [{"zone": "south", "node": "S2"}])
        self.assertTrue(any("S2" in r for r in g2["reasons"]))

    def test_combinations_view(self):
        combo = self.svc.combinations()["gateways"]
        self.assertEqual(combo["G1"]["current_image"], "rel1")
        self.assertEqual(combo["G1"]["candidates"]["rel2"]["verdict"], "proceed")
        self.assertEqual(combo["G1"]["candidates"]["rel3"]["verdict"], "hold")
        self.assertEqual(combo["G2"]["candidates"]["rel3"]["verdict"], "hold")
        # rel1 读不了 S3 的 r2，须先排空而未排空
        rel1 = combo["G2"]["candidates"]["rel1"]
        self.assertEqual(rel1["verdict"], "hold")
        self.assertEqual(rel1["drain_first"][0]["node"], "S3")
        self.assertFalse(rel1["drain_first"][0]["drained"])

    def test_issue_blocked_when_hold(self):
        plan = self.svc.create_plan("F-13", {"G1": "rel2", "G2": "rel3"})
        with self.assertRaises(Conflict) as ctx:
            self.svc.issue(plan["id"], "G2")
        self.assertIn("暂缓", ctx.exception.payload["error"])


class TrialEvidenceTest(unittest.TestCase):
    def setUp(self):
        self.svc, self.bench, self.tmp = boot_world(load_scene())
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(self.bench.shutdown)

    def test_transport_is_not_drain(self):
        self.svc.poll_once(limit=7)  # 到 transport 回执为止
        facts = self.svc.facts()["nodes"]["S1"]
        self.assertEqual(facts["transports"][0]["token"], "copy-1")
        self.assertEqual(facts["deliveries"], [])
        self.assertFalse(facts["drained"])
        drain(self.svc)
        facts = self.svc.facts()["nodes"]["S1"]
        self.assertTrue(facts["drained"])
        self.assertEqual(facts["delivered"], [[75, 88]])

    def test_evidence_scoped_to_current_boot(self):
        self.svc.poll_once(limit=6)
        plan = self.svc.create_plan("F-13", {"G1": "rel2"})
        view = self.svc.issue(plan["id"], "G1")
        self.assertEqual(view["status"], "issued")  # 命令已发，候选尚未启动
        drain(self.svc)
        view = self.svc.trial_view(view["id"])
        ev = view["evaluation"]
        self.assertEqual(view["status"], "active")
        # 当前在运行的是候选槽位上的 gB2
        self.assertTrue(ev["runner"])
        self.assertEqual(ev["current"]["boot_id"], "gB2")
        # 只有已失效启动 gB1 的（过期）心跳，不算数
        self.assertFalse(ev["heartbeat"])
        self.assertEqual(ev["stale_hellos"], ["gB1"])
        nodes = {i["node"]: i for i in ev["nodes"]}
        # gB2 拾回了 S1 的采样序号并全量交付
        self.assertTrue(nodes["S1"]["ok"])
        self.assertTrue(nodes["S1"]["drained"])
        self.assertEqual(nodes["S1"]["delivered_by_current_boot"], [[84, 88], [75, 88]])
        # 但 gB2 还没读过 S3，旧 boot 的交付不能给此次候选作证
        self.assertFalse(nodes["S3"]["ok"])
        self.assertEqual(nodes["S3"]["delivered_by_current_boot"], [])
        # 跨网关真实读取已由 G2 的回执证实
        self.assertTrue(ev["cross_reads"]["ok"])
        self.assertFalse(ev["pass"])
        self.assertEqual(len(ev["missing"]), 2)
        with self.assertRaises(Conflict) as ctx:
            self.svc.confirm("G1")
        self.assertEqual(len(ctx.exception.payload["missing"]), 2)

    def test_confirm_when_evidence_complete(self):
        rows = load_scene() + [
            {"seq": 20, "device": "G1", "kind": "hello", "at": 50, "boot_id": "gB2",
             "refs": [15]},
            {"seq": 21, "device": "G1", "kind": "observation", "at": 52, "boot_id": "gB2",
             "node": "S3", "source_epoch": 11, "first": 35, "last": 38, "fmt": "r2",
             "refs": [4, 15]},
        ]
        svc, bench, tmp = boot_world(rows)
        self.addCleanup(tmp.cleanup)
        self.addCleanup(bench.shutdown)
        svc.poll_once(limit=6)
        plan = svc.create_plan("F-13", {"G1": "rel2"})
        svc.issue(plan["id"], "G1")
        svc.poll_once(limit=13)  # 到 seq 19：序号拾回了，但当前 boot 缺心跳、未读 S3
        with self.assertRaises(Conflict):
            svc.confirm("G1")
        drain(svc)  # seq 20-21：心跳与 S3 读到齐
        done = svc.confirm("G1", note="证据齐全")
        self.assertEqual(done["decision"]["kind"], "confirm")
        self.assertEqual(done["trial"]["status"], "confirmed")
        self.assertIsNone(svc.open_trial("G1"))
        s3 = [p for p in done["decision"]["protected"]
              if p["node"] == "S3" and p["state"] == "delivered"]
        self.assertEqual((s3[0]["first"], s3[0]["last"]), (30, 38))
        self.assertEqual(s3[0]["cited"][0]["seq"], 12)  # 被监测端引用的 37-38 在册

    def test_node_epoch_isolation(self):
        rows = [
            {"seq": 1, "device": "G1", "kind": "boot", "at": 0, "slot": "A",
             "image": "rel1", "boot_id": "gA1"},
            {"seq": 2, "device": "G2", "kind": "boot", "at": 0, "slot": "A",
             "image": "rel2", "boot_id": "gA2"},
            {"seq": 3, "device": "S1", "kind": "buffer", "at": 2, "source_epoch": 8,
             "first": 75, "last": 88, "format": "r1"},
            {"seq": 4, "device": "G1", "kind": "observation", "at": 3, "boot_id": "gA1",
             "node": "S1", "source_epoch": 8, "first": 75, "last": 88, "fmt": "r1",
             "refs": [3]},
            {"seq": 5, "device": "S1", "kind": "buffer", "at": 5, "source_epoch": 9,
             "first": 90, "last": 95, "format": "r1"},
        ]
        svc, bench, tmp = boot_world(rows)
        self.addCleanup(tmp.cleanup)
        self.addCleanup(bench.shutdown)
        drain(svc)
        facts = svc.facts()["nodes"]["S1"]
        self.assertEqual(facts["latest_epoch"], 9)
        # 同名节点的新会话不继承旧会话的排空
        self.assertFalse(facts["drained"])
        self.assertIsNone(facts["frontier"])


class RollbackTest(unittest.TestCase):
    def setUp(self):
        self.svc, self.bench, self.tmp = boot_world(load_scene())
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(self.bench.shutdown)
        self.svc.poll_once(limit=6)
        plan = self.svc.create_plan("F-13", {"G1": "rel2"})
        self.svc.issue(plan["id"], "G1")
        drain(self.svc)

    def test_rollback_safe_when_peer_retains(self):
        safe = self.svc.evaluate_rollback(self.svc.open_trial("G1"))
        self.assertTrue(safe["ok"])
        self.assertEqual(safe["unreadable_formats"], ["r2"])
        entry = safe["must_retain"][0]
        self.assertEqual((entry["node"], entry["first"], entry["last"], entry["fmt"]),
                         ("S3", 35, 38, "r2"))
        # G2 的两张回执合起来覆盖 35-38，被引用的 37-38 也在其中
        self.assertEqual(entry["retained_via"], [13, 17])
        self.assertEqual(entry["cited"][0]["seq"], 12)
        self.assertIn("S1", safe["can_continue"])
        self.assertIn("S3", safe["can_continue"])
        done = self.svc.rollback("G1", note="回退验证")
        self.assertEqual(done["decision"]["kind"], "rollback")
        self.assertEqual(done["trial"]["status"], "rolling_back")
        self.assertEqual(done["decision"]["protected"][0]["retained_via"], [13, 17])

    def test_rollback_blocked_without_retention(self):
        rows = [
            {"seq": 1, "device": "G1", "kind": "boot", "at": 0, "slot": "A",
             "image": "rel1", "boot_id": "gA1"},
            {"seq": 2, "device": "G2", "kind": "boot", "at": 0, "slot": "A",
             "image": "rel1", "boot_id": "gA2"},
            {"seq": 3, "device": "S3", "kind": "buffer", "at": 2, "source_epoch": 11,
             "first": 30, "last": 38, "format": "r2"},
            {"seq": 4, "device": "G1", "kind": "boot", "at": 5, "slot": "B",
             "image": "rel2", "boot_id": "gB1"},
            {"seq": 5, "device": "G1", "kind": "hello", "at": 6, "boot_id": "gB1",
             "refs": [4]},
            {"seq": 6, "device": "G1", "kind": "observation", "at": 8, "boot_id": "gB1",
             "node": "S3", "source_epoch": 11, "first": 35, "last": 38, "fmt": "r2",
             "refs": [3, 4]},
            {"seq": 7, "device": "desk", "kind": "cited", "at": 9, "node": "S3",
             "source_epoch": 11, "first": 35, "last": 38, "gateway": "G1", "refs": [6]},
        ]
        svc, bench, tmp = boot_world(rows)
        self.addCleanup(tmp.cleanup)
        self.addCleanup(bench.shutdown)
        svc.poll_once(limit=3)  # 计划时刻：G1 还在 rel1
        plan = svc.create_plan("F-21", {"G1": "rel2"})
        svc.issue(plan["id"], "G1")
        drain(svc)
        safe = svc.evaluate_rollback(svc.open_trial("G1"))
        # 没有对端回执，也没有其他可读 r2 的网关：回退会抹掉被引用的观测
        self.assertFalse(safe["ok"])
        self.assertEqual(safe["cannot_continue"], ["S3"])
        self.assertIn("S1", safe["can_continue"])
        with self.assertRaises(Conflict) as ctx:
            svc.rollback("G1")
        payload = ctx.exception.payload
        self.assertTrue(payload["needed_evidence"])
        self.assertEqual(payload["must_retain"][0]["retained_via"], [])
        self.assertEqual(payload["cannot_continue"], ["S3"])


class RestartTest(unittest.TestCase):
    def test_service_restart_rederives_verdict(self):
        svc, bench, tmp = boot_world(load_scene())
        self.addCleanup(tmp.cleanup)
        self.addCleanup(bench.shutdown)
        svc.poll_once(limit=6)
        plan = svc.create_plan("F-13", {"G1": "rel2"})
        svc.issue(plan["id"], "G1")
        drain(svc)
        # 服务重开：操作日志保留，达标结论按当前事件重推
        again = UpdateService(f"http://127.0.0.1:{bench.server_port}", POLICY,
                              Path(tmp.name) / "state.json")
        drain(again)
        tr = again.open_trial("G1")
        self.assertIsNotNone(tr)
        ev = again.evaluate_trial(tr)
        self.assertFalse(ev["pass"])
        self.assertFalse(ev["heartbeat"])
        self.assertEqual(len(again.store.data["decisions"]), 1)  # 只有 issue

    def test_bench_record_swap_rebuilds_field(self):
        rows1 = [
            {"seq": 1, "device": "G1", "kind": "boot", "at": 0, "slot": "A",
             "image": "rel1", "boot_id": "gA1"},
            {"seq": 2, "device": "G1", "kind": "hello", "at": 1, "boot_id": "gA1",
             "refs": [1]},
        ]
        svc, bench, tmp = boot_world(rows1)
        self.addCleanup(tmp.cleanup)
        self.addCleanup(bench.shutdown)
        drain(svc)
        svc.create_plan("F-13", {"G1": "rel2"})
        port = bench.server_port
        bench.shutdown()
        bench.server_close()
        rows2 = [
            {"seq": 1, "device": "G1", "kind": "boot", "at": 0, "slot": "A",
             "image": "rel2", "boot_id": "gX1"},
            {"seq": 2, "device": "G2", "kind": "boot", "at": 0, "slot": "A",
             "image": "rel2", "boot_id": "gX2"},
            {"seq": 3, "device": "G1", "kind": "hello", "at": 1, "boot_id": "gX1",
             "refs": [1]},
        ]
        bench2 = make_server(rows2, port)
        threading.Thread(target=bench2.serve_forever, daemon=True).start()
        self.addCleanup(bench2.shutdown)
        drain(svc)
        # 记录已更换：现场重建，不沿用此前的版本与心跳；操作日志保留
        self.assertEqual(svc.current_boot("G1")["boot_id"], "gX1")
        self.assertTrue(any("重建" in n["text"] for n in svc.field.notes))
        self.assertEqual(len(svc.store.data["plans"]), 1)


class HttpApiTest(unittest.TestCase):
    def test_operator_flow(self):
        svc, bench, tmp = boot_world(load_scene())
        self.addCleanup(tmp.cleanup)
        self.addCleanup(bench.shutdown)
        svc.poll_once(limit=6)
        api = make_api(svc, 0)
        threading.Thread(target=api.serve_forever, daemon=True).start()
        self.addCleanup(api.shutdown)
        base = f"http://127.0.0.1:{api.server_port}"

        def get(path):
            with urlopen(base + path, timeout=4) as reply:
                return json.load(reply)

        def post(path, obj):
            req = Request(base + path, data=json.dumps(obj).encode(),
                          headers={"Content-Type": "application/json"})
            try:
                with urlopen(req, timeout=4) as reply:
                    return reply.status, json.load(reply)
            except HTTPError as exc:
                return exc.code, json.loads(exc.read())

        self.assertEqual(get("/status")["gateways"]["G1"]["current"]["image"], "rel1")
        self.assertEqual(
            get("/combinations")["gateways"]["G2"]["candidates"]["rel3"]["verdict"],
            "hold")
        status, plan = post("/plans", {"change": "F-13", "targets": {"G1": "rel2"}})
        self.assertEqual(status, 200)
        self.assertEqual(plan["gateways"]["G1"]["verdict"], "proceed")
        status, trial = post(f"/plans/{plan['id']}/issue", {"gateway": "G1"})
        self.assertEqual(status, 200)
        self.assertEqual(trial["status"], "issued")
        drain(svc)  # 试运行展开：候选启动、电源断续、序号拾回
        self.assertEqual(get("/status")["gateways"]["G1"]["current"]["image"], "rel2")
        status, denied = post("/trials/G1/confirm", {})
        self.assertEqual(status, 409)
        self.assertEqual(len(denied["missing"]), 2)
        decisions = get("/decisions")["decisions"]
        self.assertEqual([d["kind"] for d in decisions], ["issue"])
        self.assertTrue(get("/facts")["nodes"]["S1"]["drained"])
        self.assertEqual(get("/trials/G1")["evaluation"]["stale_hellos"], ["gB1"])


if __name__ == "__main__":
    unittest.main()
