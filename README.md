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
