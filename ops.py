"""值班员命令行：下发更新、查看试运行事实与组合、确认/回退/暂缓、追查决定。

只依赖标准库，通过本机 HTTP 连接更新服务（默认 127.0.0.1:8800）。
"""

import argparse
import json
import sys
import urllib.error
import urllib.request


def call(addr, method, path, payload=None):
    data = None
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(addr + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as reply:
            return json.loads(reply.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8")
        try:
            obj = json.loads(body)
        except ValueError:
            obj = {"error": body}
        print(json.dumps(obj, ensure_ascii=False, indent=1), file=sys.stderr)
        sys.exit(1)
    except urllib.error.URLError as exc:
        print(f"连不上更新服务：{exc}", file=sys.stderr)
        sys.exit(2)


def show(obj):
    print(json.dumps(obj, ensure_ascii=False, indent=1))


def main():
    parser = argparse.ArgumentParser(description="值班员操作客户端")
    parser.add_argument("--addr", default="http://127.0.0.1:8800", help="更新服务地址")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status", help="总览：当前版本、心跳、试运行状态、区域覆盖")
    sub.add_parser("facts", help="试运行事实：启动记录、缓冲、交付、回执、引用")
    sub.add_parser("zones", help="区域覆盖与有效期")
    sub.add_parser("combinations", help="当前支持的组合")
    sub.add_parser("plans", help="计划列表（含实时评估）")
    p_plan = sub.add_parser("plan", help="新建计划：plan 变更号 网关=镜像 ...")
    p_plan.add_argument("change")
    p_plan.add_argument("targets", nargs="+", help="如 G1=rel2 G2=rel3")
    p_issue = sub.add_parser("issue", help="下发更新：issue 计划 网关")
    p_issue.add_argument("plan")
    p_issue.add_argument("gateway")
    sub.add_parser("trials", help="试运行列表（含达标评估与回退把关）")
    p_trial = sub.add_parser("trial", help="指定网关最近的试运行")
    p_trial.add_argument("gateway")
    for name, text in (("confirm", "证据齐全后确认留用"),
                       ("rollback", "回退到上一槽位（先过留存把关）"),
                       ("hold", "临时停在现状"),
                       ("resume", "取消暂缓")):
        p_act = sub.add_parser(name, help=text)
        p_act.add_argument("gateway")
        p_act.add_argument("--note", default="", help="值班备注")
    sub.add_parser("decisions", help="决定列表")
    p_dec = sub.add_parser("decision", help="决定详情：实际保护了哪些仍在处理的观测")
    p_dec.add_argument("id")
    args = parser.parse_args()

    cmd = args.cmd
    if cmd in ("status", "facts", "zones", "combinations", "plans", "trials", "decisions"):
        show(call(args.addr, "GET", f"/{cmd}"))
    elif cmd == "plan":
        targets = dict(t.split("=", 1) for t in args.targets)
        show(call(args.addr, "POST", "/plans",
                  {"change": args.change, "targets": targets}))
    elif cmd == "issue":
        show(call(args.addr, "POST", f"/plans/{args.plan}/issue",
                  {"gateway": args.gateway}))
    elif cmd == "trial":
        show(call(args.addr, "GET", f"/trials/{args.gateway}"))
    elif cmd in ("confirm", "rollback", "hold", "resume"):
        show(call(args.addr, "POST", f"/trials/{args.gateway}/{cmd}",
                  {"note": args.note}))
    elif cmd == "decision":
        show(call(args.addr, "GET", f"/decisions/{args.id}"))


if __name__ == "__main__":
    main()
