# 长连接代理的路由排空与上游连接借用

endpoint 是路由名，generation 是实际实例代次。conn 标识物理连接。stream_id 是在一条连接内递增的发送编号，origin 是调用隔离范围。 drain 的接受边界由仿真上游明确提供，协议字符串仅标识兼容性。

## 输入消息

每个 JSONL 文件是一段独立输入记录。每行包括整数秒点 at、消息名称 kind 与对象 record。at 代表中间件收到消息的时刻，同一秒内按行序提交。业务时间和对应回执引用写在 record 中。

- **quota**　endpoint 的 normal 和 surge 是普通及排空时额外允许的物理连接数。
- **route**　endpoint/rev/generation/protocol/max_streams；draining 为切换后排空的旧实例代次。
- **request**　id、origin、endpoint/protocol，说明是 stream 或 short。
- **dial**　发布建连引用 id，包含 origin/endpoint/generation/protocol。
- **connected**　dial 回执确认 conn 或 failure。
- **sent**　id 被派往 conn，带 stream_id。
- **data**　为 id/conn 给出已供给客户端的 text。
- **drain**　conn 的 last_accepted 表示不大于此编号的流已经被上游接收，大于此编号未接收。
- **finish**　id/conn 的流完成。
- **cancel**　调用者取消 id。
- **closed**　conn 实际关闭。
- **restart**　代理重启。
- **inspect**　查询连接或请求。

## 示例

- retiring-pool-with-live-stream.jsonl
- late-dial-cancelled-and-isolated.jsonl

## 读取演练资料

运行环境为 Python 3.11，只使用标准库。在根目录运行以下命令可核对文件格式及读取接口。

    python3 scenario_reader.py examples
    python3 -m unittest discover -v

资料读取器会按文件统计各类参与方消息的数量。演练记录只描述各参与方交给系统的输入。

## 已实现的代理与两个入口

核心状态机在 `traffic_proxy/core.py`，只使用 Python 标准库。所有状态写穿到
`StateStore`；默认 CLI 状态文件是 `.traffic-proxy/state.json`，也可用
`--state PATH` 或环境变量 `TRAFFIC_PROXY_STATE` 指定。

- **调用入口**：`call_entry.py`
  - `call ID --origin ... --endpoint ... [--mode stream|short] [--auto-dial] [--simulate]`
  - `read ID [--peek]`
  - `cancel ID`
  - `inspect ID`
- **运维入口**：`ops_entry.py`
  - `quota` / `route` / `switch` / `retire` / `borrow`
  - `dial` / `connected` / `sent` / `data` / `drain`
  - `finish` / `closed` / `restart`
  - `inspect --endpoint|--conn|--id`
  - `recover [--endpoint|--id]` / `resolve ID --decision ...`
  - `replay SCENARIO.jsonl [--all]`

`python3 proxy.py examples/xxx.jsonl` 与 `python3 main.py examples/xxx.jsonl`
是直接回放 JSONL 的快捷方式。

### 回放演练

```bash
python3 ops_entry.py replay examples/retiring-pool-with-live-stream.jsonl
python3 ops_entry.py replay examples/late-dial-cancelled-and-isolated.jsonl
python3 proxy.py examples/retiring-pool-with-live-stream.jsonl --all
```

回放结果中的 `inspect_reports` 对应场景里的 `inspect` 消息。端点报告会列出：

- normal/surge 配额、已占用普通槽和替换槽、已发起但未完成的 dial；
- 每条物理连接的 generation/protocol/origin、状态、槽位和活动流；
- “连接还在被谁用”的 `users` 与已结束/改道的 `stream_history`；
- 排队请求及具体阻塞原因，例如 origin 隔离、代次不同或 surge 耗尽；
- 晚到 dial、不确定回执、可安全重发流和已传字节偏移。

### 有状态 CLI 操作示例

```bash
export TRAFFIC_PROXY_STATE=/tmp/trainer-proxy.json

python3 ops_entry.py quota --endpoint trainer --normal 1 --surge 1
python3 ops_entry.py route --endpoint trainer --rev 1 \
  --generation g1 --protocol h2 --max-streams 3
python3 call_entry.py call long --origin west --endpoint trainer --mode stream

python3 ops_entry.py dial d1 --origin west --endpoint trainer \
  --generation g1 --protocol h2
python3 ops_entry.py connected --dial d1 --conn old
python3 ops_entry.py sent --id long --conn old --stream-id 1
python3 ops_entry.py data --id long --conn old --text prefix
python3 call_entry.py read long

# 发起换路由：发布 g2，并明确让 g1 排空
python3 ops_entry.py route --endpoint trainer --rev 2 \
  --generation g2 --protocol h2 --max-streams 3 --draining g1
python3 ops_entry.py recover --endpoint trainer
python3 ops_entry.py drain --conn old --last-accepted 1

# 重启后仍能用 dial ID、conn、request ID 追查晚到连接和流回执
python3 ops_entry.py restart
python3 ops_entry.py inspect --endpoint trainer
python3 ops_entry.py finish --id long --conn old
python3 ops_entry.py closed old
```

## 关键状态语义

1. **合法借用边界**：物理连接必须同时匹配 endpoint、当前 generation、protocol
   和 origin 隔离域；连接必须仍 open、未停止接收新流且未超过 `max_streams`。
2. **配额**：每个 endpoint 的占用数包含 open 物理连接和仍在 opening 的 dial。
   旧连接未收到 `closed` 前绝不释放槽位。normal 满时，排空期间发往新当前代次
   的替换建连可使用 surge；surge 也满则请求保持 `queued`，不会关闭仍合法的旧流。
3. **晚到建连**：取消请求不会关闭已经发出的 dial。迟到的 `connected` 仍形成
   实际占配额的连接；若之后出现同 endpoint/generation/protocol/origin 的调用，
   报告可证明它已被合法借到，否则必须等 `closed` 才腾回配额。
4. **排空边界**：`stream_id <= last_accepted` 的流固定留在旧连接上读到结束；
   `stream_id > last_accepted` 被上游明确否认后才进入安全重发队列，并改走新路由。
5. **不确定回执与字节保护**：尚未拿到接受边界的已发送流进入 recovery 报告的
   `uncertain_streams`，不能自动换连接重发。可用
   `ops_entry.py resolve ID --decision accepted|not_accepted|resume` 裁定。
   已有响应字节会记录 `delivered_bytes` 和新 attempt 的 `resume_from_byte`，
   防止把已传给客户端的前缀再从头发送。
6. **重启恢复**：状态和全部关联写穿到 JSON。重启只重新加载关联，不把仿真上游
   连接标记为关闭；因此重启后的 `connected`、`data`、`drain`、`finish` 仍可关联。
7. **仿真端点**：`traffic_proxy/simulation.py` 提供 `SimulatedUpstream`、
   `FakeConnection` 和 `SimulationHarness`。假连接使用奇数 stream id（1、3、5…），
   不发起任何真实网络访问。

## Python API

```python
from traffic_proxy import TrafficProxy

proxy = TrafficProxy("/tmp/proxy-state.json")
proxy.handle({"at": 0, "kind": "quota",
              "record": {"endpoint": "trainer", "normal": 1, "surge": 1}})
proxy.publish_route({...})
proxy.submit_request({...})
proxy.borrow("r1")
proxy.apply_drain_boundary({"conn": "old", "last_accepted": 1})
proxy.read("r1")
proxy.finish("r1", conn_id="old")
proxy.recover(endpoint="trainer")
proxy.restart()
```

测试：

```bash
python3 -m unittest discover -v
```
