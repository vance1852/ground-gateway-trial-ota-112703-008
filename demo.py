"""联排演示：用默认回放走一遍 F-13 组合。

顺序：动手前评估组合 → 暂缓会丢观测的一侧 → 下发另一侧 → 看试运行
事实（transport 不算排空、电源断续、过期心跳）→ 证据不足时确认被拒
→ 回退把关核对留存 → 回退并追查决定保护了哪些观测。

运行：python3 demo.py
"""

import json
import tempfile
import threading
from pathlib import Path

from bench import load_scene, make_server
from service import Conflict, UpdateService

ROOT = Path(__file__).resolve().parent


def show(title, obj):
    print(f"\n=== {title} ===")
    print(json.dumps(obj, ensure_ascii=False, indent=1))


def brief(eval_):
    return {"verdict": eval_["verdict"], "reasons": eval_["reasons"],
            "candidate_slot": eval_["candidate_slot"],
            "rollback_formats": eval_["rollback_formats"],
            "window_gap": eval_["window_gap"]}


def main():
    rows = load_scene()
    bench = make_server(rows, 0)
    threading.Thread(target=bench.serve_forever, daemon=True).start()
    tmp = tempfile.TemporaryDirectory()
    policy = json.loads((ROOT / "policy.json").read_text(encoding="utf-8"))
    svc = UpdateService(f"http://127.0.0.1:{bench.server_port}", policy,
                        Path(tmp.name) / "state.json")

    svc.poll_once(limit=6)  # 两台网关启动、节点缓冲、desk 发布 F-13
    combo = svc.combinations()["gateways"]
    show("动手前：当前支持的组合", {g: {"current": c["current_image"],
                                       "candidates": {i: brief(e) for i, e in c["candidates"].items()}}
                                    for g, c in combo.items()})

    plan = svc.create_plan("F-13", {"G1": "rel2", "G2": "rel3"})
    show("计划 F-13 的逐网关评估", {g: brief(e) for g, e in plan["gateways"].items()})

    try:
        svc.issue(plan["id"], "G2")
    except Conflict as exc:
        show("下发 G2 被暂缓（south 会失去 S2 的读端）", exc.payload["evaluation"]["reasons"])

    svc.poll_once(limit=1)  # seq 7：G1 的 transport 回执
    s1 = svc.facts()["nodes"]["S1"]
    show("transport 回执不等于排空", {"transports": s1["transports"],
                                      "drained": s1["drained"],
                                      "note": s1["transport_note"]})

    view = svc.issue(plan["id"], "G1")
    trial_id = view["id"]
    show("下发 G1（命令回执只是收件凭据）", {"trial": trial_id, "status": view["status"],
                                            "command": view["command"]})

    svc.poll_once(limit=5)  # seq 8-12：候选槽启动、心跳、部分交付、被引用
    show("试运行中期：S1 只交付了一部分", {
        "delivered": svc.facts()["nodes"]["S1"]["delivered"],
        "drained": svc.facts()["nodes"]["S1"]["drained"]})

    svc.poll_once(limit=3)  # seq 13-15：对端回执、电源断续、新 boot
    view = svc.trial_view(trial_id)
    ev = view["evaluation"]
    show("电源断续后：过期心跳不算数", {
        "status": view["status"], "current_boot": ev["current"]["boot_id"],
        "heartbeat": ev["heartbeat"], "stale_hellos": ev["stale_hellos"],
        "missing": ev["missing"]})

    svc.poll_once()  # seq 16-19：过期心跳到达、序号拾回、S1 全量交付
    svc.poll_once()
    view = svc.trial_view(trial_id)
    ev = view["evaluation"]
    show("回放末尾的评估", {"pass": ev["pass"], "runner": ev["runner"],
                            "heartbeat": ev["heartbeat"],
                            "nodes": {i["node"]: {"ok": i["ok"],
                                                  "delivered": i.get("delivered"),
                                                  "drained": i.get("drained")}
                                      for i in ev["nodes"]},
                            "missing": ev["missing"]})

    try:
        svc.confirm("G1")
    except Conflict as exc:
        show("确认被拒：待取得的实际证据", exc.payload["missing"])

    show("回退把关：新格式区间是否已被留存", view["rollback"])

    done = svc.rollback("G1", note="演示：证据不足，先回退到 rel1")
    show("回退决定实际保护的观测", done["decision"]["protected"])
    show("追查这次决定", svc.decision_view(done["decision"]["id"]))

    print("\n回放记录到此为止：实际部署里设备回退启动后，试运行状态会转为 "
          "rolled_back；G2 一侧在组合调整前保持暂缓。")
    bench.shutdown()


if __name__ == "__main__":
    main()
