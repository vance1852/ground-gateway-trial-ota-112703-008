# 环境采集网关的试启动与可回退更新

回放目录使用本地合成设备和事件。约定见 [设备资料](protocol.md)，其中说明实体、事件以及如何解释相应的现场观测。

需要 Python 3.11 标准库。运行 `python3 bench.py` 查看设备与观测数量，运行 `python3 -m unittest discover -s tests -v` 核验资料关联和本地 HTTP 往返。用 `python3 bench.py --listen 8765` 启动回放台，终止进程即可关停。可用 `--scene` 指定同格式的另一份回放。

## 本地更新服务

`service.py` 连接回放台（模拟网关、采集节点与启动观察），按 `policy.json` 的兼容资料（各固件的线上协议、缓冲区读写格式）与 `devices.json` 的可用槽位工作：

- **动手前**：`GET /combinations` 与计划评估给出每个组合能否一直维持监测——哪些节点可由共同格式同时服务旧缓存与新采样、哪些待用数据必须先排空（排空以真实交付的观测为准，transport 回执不算）、哪个组合会让独立监测区失去必要观测而暂缓。
- **试运行**：下发后按当前 boot 核对——谁在运行、当前 boot 的心跳（过期心跳不算）、是否拾回原有采样序号、跨网关与采集节点的真实读取、关键观测是否在约定有效期内。证据按 `boot_id` 与 `source_epoch` 归集，电源断续后的新 boot 不继承旧 boot 的证明。确认被拒时会列出待取得的实际证据。
- **回退把关**：试运行期间以旧槽读不了的格式交付的区间，须已被对端 `copy_receipt` 留存或仍有可读端；被监测端引用的观测不可抹掉。两者不可兼得时，答复里给出可继续采的节点、须留存的已交付观测与待取得的证据；也可 `hold` 临时停在现状。
- **重开语义**：事件是唯一的现场事实来源，服务只把操作决定落盘（`.update-state/state.json`）。重开后重放事件重建现场，达标结论按当前事件重推；回放记录更换（如下一批次）会被识别并重建现场，操作日志保留。
- **追查**：每次决定（下发、确认、回退、暂缓）都记录它实际保护了哪些仍在处理的观测及事件序号，`GET /decisions/{id}` 可查。

运行：`python3 bench.py --listen 8765` 另起 `python3 service.py`（默认连 127.0.0.1:8765，监听 8800）。值班操作用 `ops.py`：

```
python3 ops.py status|facts|zones|combinations     # 查看状态、试运行事实、区域覆盖、支持的组合
python3 ops.py plan F-13 G1=rel2 G2=rel3           # 新建并评估组合
python3 ops.py issue plan-1 G1                     # 下发（评估为暂缓的组合会被拒绝）
python3 ops.py trial G1                            # 某网关的试运行评估与回退把关
python3 ops.py confirm G1 [--note 备注]            # 证据齐全才允许确认
python3 ops.py rollback G1 | hold G1 | resume G1   # 回退（先过留存把关）/ 暂缓 / 继续
python3 ops.py decisions | decision decision-2     # 追查决定保护的观测
```

`python3 demo.py` 用默认回放完整走一遍：评估组合、暂缓 G2、下发 G1、transport 不算排空、电源断续与过期心跳、确认被拒、回退留存核对与决定追查。下一批网关与节点复用同一项目：回放台换 `--scene`，服务沿用同一 `--state` 即可累积历史。
