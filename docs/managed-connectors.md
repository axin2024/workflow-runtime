# 连接器配置与异常续办

在控制台签发 `admin` 工作空间身份。管理员在「连接器目录」登记独立的流程键、入口来源、目标服务、凭据引用及允许外发的字段。目标和操作列表固定在这个连接器上。调整目标时，登记新的连接器键并发布新流程版本，然后按需停用原连接器。

登记时显示一次入站令牌。目录中的「运行时凭据变量」给出出站凭据的环境变量名。把至少 24 个字符的出站凭据放到工作台和投递进程的该变量中。变量名绑定工作空间、流程、连接器、凭据引用及目标地址。目标使用 HTTPS，本地集成测试允许 HTTP 回环地址。管理员可以分别验证握手和查单。停用会拦截新事件和新投递，旧回执可继续查看。

## 启动和配置

~~~powershell
workflow worker-api --listen 127.0.0.1:8080
workflow scheduler
workflow connector-dispatch
workflow console --listen 127.0.0.1:8081
~~~

在「流程设计器」的流程 JSON 中配置 `events`。`business_field` 从业务事件取关联键，`fields` 从显式字段生成流程输入或信号。省略 `signal` 将该事件绑定到流程起点。指定 `signal` 则按业务键寻找实例，以该实例的定义版本应用原映射。来源掌握实例编号时可以提供 `run_id`，系统仍检查流程和业务键。预览显示事件匹配版本、起点或信号。

~~~json
{
  "events": [
    {"connector":"warehouse","type":"opened","business_field":"case","fields":{"quantity":"amount"}},
    {"connector":"warehouse","type":"received","business_field":"case","signal":"received","fields":{"delivery_id":"delivery"}}
  ]
}
~~~

动作节点的 `connector` 绑定目录条目及允许的业务参数。`timeout_seconds` 为单次请求超时，范围 1 至 15 秒。`max_attempts` 为发送次数上限，范围 1 至 5。查单不占用发送次数。补偿使用相同的参数白名单及独立的操作号，并附上原操作回执。

~~~json
{
  "key":"inventory",
  "kind":"action",
  "operation":"adjust",
  "compensation":"undo",
  "next":"receive",
  "on_failure":"denied",
  "connector":{"key":"warehouse","timeout_seconds":3,"max_attempts":2,"arguments":{"qty":"quantity"}}
}
~~~

## 事件及出站协议

- 工作端接收 `POST /connector-events`，认证头为 `Authorization: Bearer <入站令牌>`。JSON 包含 `event_id`、`source`、`type`、`payload` 和可选 `run_id`。`GET /connector-events/{event_id}` 使用同一连接器令牌读回。相同内容返回原实例或信号。内容冲突返回 409，保留原记录及冲突计数。
- 目标端提供 `GET /healthz`，返回 `{"ready":true}`。`GET /operations/{operation_key}` 返回相同操作号，以及 `applied`（附带 `receipt`）、`not_applied` 或 `rejected`。查单应能区分确实未执行与暂时无从核实。握手使用保留的 `workflow-health-check` 查单键。
- `POST /operations` 接收 `operation_key`、`operation`、`arguments` 和补偿时的 `original_receipt`，并携带相同的 `Idempotency-Key`。目标端应把同一操作号的回执与业务副作用一起持久化。超时、HTTP 错误和无效回包从原号查单。只有明确未执行才可用原号重试。
- 运营员按来源事件号浏览接收及信号消费，或从出站待核对列表打开原实例。提供方暂时不可用时，实例保持待核对，可按原操作号重新查单。拥有处置权限的人也可依据独立证据登记结果或结束执行。

测试接收端和复现流程位于 `cmd/workflow/managed_connectors_integration_test.go`。对可丢弃的 MySQL 库设置 `WORKFLOW_TEST_MYSQL_DSN` 后运行 `go test -v ./cmd/workflow -run '^TestMySQLManagedConnectors$'`。如需读取浏览器证据，同时设置 `WORKFLOW_V4_BROWSER_MODULE`、`WORKFLOW_V4_BROWSER_BIN` 和 `WORKFLOW_V4_EVIDENCE`。
