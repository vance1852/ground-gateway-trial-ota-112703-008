# 设备资料

`devices.json` 记录端点和设备能力。`policy.json` 记录已约定的业务配置。`observations.ndjson` 是按回放顺序逐行保存的原始记录。每行有 `seq`、`device`、`kind`。从 1 开始的 `seq` 只标识回放顺序，独立于设备时间。`refs` 是原始记录间已知的引用，用来定位同批材料。

回放台只在回环地址侦听。`GET /devices` 读取设备表。`GET /events?after=0&limit=16` 取 `seq` 大于游标的接续记录，返回事件和新游标。`POST /commands` 接收含设备、动作与命令标识的 JSON 对象，字段为 `device`、`action`、`id`，其他字段随动作约定。它返回的是回放通道的收件凭据，设备物理动作由回放中的设备观测给出。接收任意命令不会改变记录。

boot 记录槽号、固件及实际 boot_id，hello 只表示该 boot 在运行。devices.json 指物理可选槽位。每个采集节点对一个会话用 source_epoch 区分重启。buffer 告知该段可见的格式与范围，transport 仅确认收到资料，observation 须给出读取该节点后真正交付的原始观测区间、格式和关联 boot。为恢复旧槽，已发布数据需要能按原节点语义再次交付。copy_receipt 由对端确认已接入何种格式、可读取的样本号及实际观测核对，不能擅改它覆盖的范围。采集覆盖按真实节点与可用读端计算。镜像为约定中虚构的发行号与读取能力，台架无需固件二进制。
