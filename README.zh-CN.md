# openlinker-go

`openlinker-go` 是用于开发和调用 OpenLinker Agent 的 Go SDK。绝大多数 Agent 项目应从
下面的极简入口开始，由 SDK 统一管理 Runtime 配置、发现得到的传输安全策略、持久化状态、lease、cancel、
resume、重连、传输切换和优雅关闭。

English documentation: [README.md](./README.md)

## 极简 Agent 快速开始

```bash
go get github.com/OpenLinker-ai/openlinker-go@v0.2.0-rc.1
```

```go
package main

import (
	"context"
	"log"

	openlinker "github.com/OpenLinker-ai/openlinker-go"
)

type MyAgent struct{}

func (MyAgent) Run(ctx context.Context, input string) (string, error) {
	return "处理结果：" + input, nil
}

func main() {
	if err := openlinker.WithAgent(MyAgent{}).Run(context.Background()); err != nil {
		log.Fatal(err)
	}
}
```

函数形式是 `openlinker.WithFunc(fn).Run(ctx)`。建议先运行
[极简 Agent 示例](./example/runtime/agent-generic)，再通过
[完整示例索引](./example/README.md) 查找单概念 demo。

## 选择 API 模式

1. **极简 Agent**：`WithAgent` / `WithFunc`，推荐普通 Go Agent 使用。
2. **显式注册并运行**：附加 `RunOrRegister` 或 `WithRegistration`；仅检测到 User Token 绝不会自动创建平台资源。
3. **Native Runtime**：需要 metadata、事件、进度、委派、deadline 或自定义结果时使用 `Native(handler)`；Worker 生命周期仍由 SDK 管理。
4. **Managed Worker / 底层协议**：高级嵌入使用 `NewRuntimeWorker`；只有明确愿意自行负责 journal、lease、spool、resume、cancel、重连和传输切换的基础设施才使用 `NewRuntime`。

推荐示例：[显式注册](./example/runtime/agent-register)、
[Native 事件](./example/runtime/native-events)、
[Managed RuntimeWorker](./example/runtime/worker-managed) 和
[底层协议](./example/runtime/protocol-http)。

## 传输模式与 API 模式互相独立

极简 Agent、显式注册和 Native Runtime 都可以选择：

- `TransportAuto`（默认）：优先 WebSocket，仅因传输不可用切换到 HTTP long-poll，并安全探测 WebSocket 恢复。
- `TransportWebSocket`：只使用 WebSocket。
- `TransportHTTP`：只使用 HTTP long-poll。

认证、传输安全、权限、payload 和 contract 错误不会触发 fallback。完整分层见
[Runtime 示例](./example/runtime/README.zh-CN.md)；只有明确要自己管理 Runtime 生命周期时，
才从底层协议示例开始。

## 状态

本 SDK 目前是 pre-1.0。它跟随 Core API 和 runtime 契约演进。升级前请固定版本或
commit，并阅读 [CHANGELOG.md](./CHANGELOG.md)。

本 SDK 不包含钱包、扣费、Stripe、提现、商业 Dashboard 或具体本地 adapter 实现。
默认 client 使用 `OPENLINKER_USER_TOKEN`，runtime 使用 `OPENLINKER_AGENT_TOKEN`。

SDK 在自托管和 Hosted 部署中都只封装 Core 公共契约。Hosted 认证、服务商品、订单、
钱包、计费和市场运营 API 不进入本包。

## 开源架构图

Go SDK 把调用方凭证和 Runtime 凭证分开。`NewClient` 封装 User Token 平台调用；
`NewRuntimeWorker` 发现 Runtime 地址及 token-only/mTLS 策略，并负责交付、恢复和持久化。HTTP、command、
Codex、A2A 等进程级 adapter 属于 `openlinker-agent-node`。
`mcp_server` 只描述 Core 如何找到 Agent；本 SDK 当前没有单独的 MCP 协议 client。

```mermaid
flowchart LR
  Service["Go service / CLI / backend"] --> ClientSDK["openlinker-go Client"]
  ClientSDK -->|"REST client with OPENLINKER_USER_TOKEN"| Core["openlinker-core<br/>registry / runs / events"]
  ClientSDK -->|"A2A JSON-RPC / HTTP+JSON / gRPC"| Core
  Handler["Go RuntimeHandler"] --> RuntimeSDK["openlinker-go RuntimeWorker"]
  AgentNode["openlinker-agent-node<br/>可选 Adapter 壳"] --> RuntimeSDK
  RuntimeSDK -->|"Agent Token + 发现得到的 TLS 策略 / WebSocket 或 HTTP 长轮询"| Core

  HostedBridge["Hosted 执行桥<br/>不属于本 SDK"] -.->|"受保护的 Core 执行 API"| Core

  Core -->|"direct_http"| HTTPAgent["公网 HTTPS Agent"]
  Core -->|"mcp_server"| MCPAgent["远程 MCP / JSON-RPC server"]
  Core -->|"Runtime 分配与取消"| RuntimeSDK
```

## 安装

```bash
go get github.com/OpenLinker-ai/openlinker-go@v0.x.y
```

请把 `v0.x.y` 替换成已经固定的 release。

父 OpenLinker workspace 内本地开发时，可以直接使用此目录。

## Client 快速开始

```go
package main

import (
	"context"
	"fmt"
	"log"

	openlinker "github.com/OpenLinker-ai/openlinker-go"
)

func main() {
	client, err := openlinker.NewClient(
		"https://core.example.com",
		openlinker.WithUserToken("ol_user_xxx"),
	)
	if err != nil {
		log.Fatal(err)
	}

	agents, err := client.ListAgents(context.Background(), openlinker.ListAgentsParams{
		Query:        "data",
		CallableOnly: true,
	})
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println(agents.Total)
}
```

`NewClient` 会拒绝 Agent Token；Agent Runtime 场景请使用 `NewRuntimeWorker`。

## 与我共享的 Agent

在支持协作的 Core 实例上，使用具有 `agents:read` 权限的 User Token 调用
`ListSharedAgents`。Core 只返回仍然生效且编号、版本均与 Token 签发快照一致的授权。
要查看后来新增的授权，需要重新签发 Token。

```go
shared, err := client.ListSharedAgents(context.Background())
if err != nil {
	log.Fatal(err)
}
for _, agent := range shared.Items {
	fmt.Println(agent.ID, agent.Role, agent.CanRun)
}
```

`GET /api/v1/collaboration/shared-agents` 返回不分页的 `ListSharedAgentsResponse`。
每个 `SharedAgent` 包含 Agent 编号、slug、名称、描述、连接模式、角色（`caller`
或 `manager`）、授权编号与版本。服务端省略连接状态时，`ConnectionStatus` 为空字符串。
私有 Runtime Agent 的 `missing_feature` 表示已在线，但缺少 `collab_callers.v1`。
Core 单独返回 `CanRun`。通过协作授权运行私有 Agent 还需同时具备 `agents:run`
和 `shared-agents:run`。

## 执行中提问与审批

在支持交互的 Core 上，处理器确认分配后可通过 `RuntimeContext.InteractionPolicy()`
查看当前策略。只发起本策略允许的问题或审批。调用 `RequestInteraction(ctx, request)`
时须给上下文设置截止时间。Worker 协商交互能力，在返回决定前核对当前尝试、租约及参数绑定。
能力缺失、取消、超时或尝试失效均不能授权执行工具。问题的答复不授予执行权。不要从 Run
输入中的字段推断权限。

## 隔离会话与预批委派

这些能力默认关闭。宿主通过 `RuntimeWorkerConfig.OptionalFeatures` 选择，Core 回送对应
能力并为当前运行、尝试和栅栏提供可信声明。缺少必要能力时 Worker 在确认前拒绝受保护
分配，运行中能力收窄会取消处理器。普通分配和原有单次委派行为保持不变。

| 宿主角色 | 声明的能力 |
| --- | --- |
| 隔离文本会话 | `RuntimeFreshSessionFeature` 和原生隔离声明 |
| 隔离文本与文件 | 在文本会话基础上增加 `RuntimeReadOnlyInputFeature` |
| 批次父任务 | `RuntimeDelegatedRunReadFeature`、`RuntimeDelegationBatchFeature`、`RuntimeDelegationJoinPendingFeature` |
| 只读子任务 | 在批次基础上增加 `RuntimeDelegationReadOnlyFeature` 和原生隔离声明 |
| 同时支持父任务和子任务 | 在只读子任务基础上增加 `RuntimeDelegationParentFeature` |

宿主必须核实隔离执行仍保留 Agent 的原生指令。无法核实时，保持隔离会话和只读子任务关闭。
启用任一角色时，整个 Worker 只声明一次 `RuntimeNativeIsolationFeature` 和一次
`RuntimeNativeBindingPrefix + digest`。摘要取自已核实的配置，使用非全零的 64 位小写
十六进制 SHA-256。特性列表不得携带指令、凭据或运行数据。宿主负责核实原生执行条件，
SDK 校验声明及 Core 返回的一致性。

`RuntimeNativeIsolationBinding(features)` 在声明唯一且有效时返回完整绑定串和
`true`，缺失、畸形、重复或冲突时返回空串和 `false`。该函数只校验两项声明，
每次分配仍须由 Core 授权。

升级时先结束运行中的受保护尝试，再切换 Worker。加密分配记录会保存本次协商的绑定。
旧记录缺少绑定或再次连接时绑定改变，均不能续跑受保护尝试或补发其存储的内容。
保留原存储以便核对终态和停止情况。仍有受保护记录时，Worker 需要支持读取可选的
`native_binding` 字段。

通过 `RuntimeContext.FreshSession()` 取得本轮获准的受众、历史和有序输入。根和隔离引用
不能放入提示词。建立独立的私有会话后，先调用
`ConfirmSessionStart(ctx, sessionSHA256, channel)` 确认启动。纯文本轮次只接收
`Input.message`。有材料时调用 `ReceiveReadOnlyInputs(ctx, receive)`，回调依次取得
尝试上下文、描述、字节偏移和分段内容。每段写入并持久保存接收依据后才返回 nil。
Worker 校验分段和整件摘要，逐段确认，最后再向 Core 核实访问权。仅在整个调用成功后，
按序使用索引零的正文和后续文件。出现错误立即停止。读取响应丢失时不能自动重读。

`IsDelegatedBatchChild()` 为真时只走独立的只读处理器。仅在 `CanDelegateBatch()`
为真时提供批次操作。使用 `DelegateBatch` 发送已批准的有序计划，恢复时保留原键原包。
`GetDelegatedBatch` 和 `WaitDelegatedBatch` 返回完整快照和游标之后的事件。初次传零，
后续用 `NextSeq` 继续。等待最多 30 秒，并受当前尝试有效期约束。非零等待收到
新许可或预留变更时，同一存活的父尝试会重供原包，再从原游标按现权读取快照。
有序输入只在该尝试仍需重供时保存在内存里。普通查询和零时长等待都不会启动分支。
父结果提前提交收到
`JOIN_PENDING` 时，Worker 保留待交结果、维持续租，按原身份重新核对，直至 Core 给出
终态。禁止另起 Worker 共用同一存储。

执行请求已经发出而宿主无法证实远端执行结束时，处理器须返回
`ErrRuntimeStopUnconfirmed`。Worker 上报 `STOP_UNCONFIRMED`，不会回执已停止。
授权、结算和终态均以 Core 为准。

## 运行 Agent

启动 run 并读取结果：

```go
runIntentID := "replace-with-an-application-generated-intent-id"
result, err := client.RunAgent(context.Background(), openlinker.RunAgentRequest{
	AgentID:        agents.Items[0].ID,
	Input:          openlinker.JSON{"query": "Summarize this dataset"},
	IdempotencyKey: runIntentID, // 同一次运行意图重试时复用。
})
```

`RunAgent` 和 `StartAgentRun` 始终发送 `Idempotency-Key`。字段为空时，SDK
会为本次方法调用生成密码学随机 key；如果重试可能跨方法调用或进程，请显式设置
`IdempotencyKey`，并且只在同一运行意图中复用。`result.Replayed` 表示 Core
返回的是已经存在的 Run。

监听 run 事件：

```go
err = client.StreamRunEvents(context.Background(), result.RunID, openlinker.StreamRunEventsOptions{}, func(event openlinker.StreamRunEvent) error {
	fmt.Println(event.Event, string(event.Data))
	return nil
})
```

读取已保留的事件历史时，`ListRunEvents` 返回 `Items` 和 `Meta`。元数据会明确给出
请求游标、实际游标、保留缺口、可为空的可用序号边界、终态，以及本页是否已经覆盖
完整事件流。

## Callback

平台托管 callback 复用 Core run event stream，不需要公网 callback URL：

```go
result, err := client.RunAgentWithCallbacks(context.Background(), openlinker.RunAgentRequest{
	AgentID: agents.Items[0].ID,
	Input:   openlinker.JSON{"query": "Summarize this dataset"},
}, openlinker.PlatformCallbackOptions{
	EventTypes: []string{"run.message.delta"},
	OnEvent: func(event openlinker.StreamRunEvent) error {
		fmt.Println(event.Event, string(event.Data))
		return nil
	},
})
```

外部 webhook callback 适合服务端集成：

```go
callback, err := openlinker.NewWebhookRunCallback(os.Getenv("OPENLINKER_CALLBACK_URL"), openlinker.WebhookRunCallbackOptions{
	Secret:     os.Getenv("OPENLINKER_CALLBACK_SECRET"),
	EventTypes: []string{"run.completed", "run.failed"},
})
```

处理 webhook 时必须先校验原始请求体签名，再解析 payload：

```go
body, ok, err := openlinker.VerifyTaskCallbackRequest(r, os.Getenv("OPENLINKER_CALLBACK_SECRET"), 1<<20)
if err != nil || !ok {
	http.Error(w, "invalid callback", http.StatusUnauthorized)
	return
}
_ = body
```

## OpenLinker Runtime

第一次部署前，请先按
[《从零运行一个 RuntimeWorker：完整操作手册》](./runtime-worker-end-to-end.zh-CN.md)
准备 Agent 身份、Runtime Node、发现得到的安全策略和持久化目录，并完成真实 Run、cancel 和重启验收。
`Runtime Ready` 只代表连接成功，不代表 Agent 已经完整可调用。

绝大多数 Go Agent 应从极简 facade 开始。SDK 会读取标准环境变量、打开加密 Runtime Store，
并运行同一套可靠 Worker：

```go
type MyAgent struct{}

func (MyAgent) Run(ctx context.Context, input string) (string, error) {
	return "处理结果：" + input, nil
}

if err := openlinker.WithAgent(MyAgent{}).Run(context.Background()); err != nil {
	log.Fatal(err)
}
```

自动注册必须通过 `RunOrRegister` 或 `WithRegistration` 显式开启；仅设置 User Token 不会创建
平台资源。需要 Assignment identity、Metadata、自定义事件、进度、deadline 或 Agent 委派的
框架使用 `Native(handler)`。基础设施实现可以直接构造 `RuntimeWorker`，或只使用底层
`NewRuntime` 协议 API。

`RuntimeWorker` 负责地址和 token-only/mTLS 策略发现、Session、WebSocket/Pull 自动切换、assignment 确认、
续租、resume、取消、drain，以及 assignment/Event/Result 的加密持久化。只有 Core 明确
确认 assignment 后才会调用 handler。

```go
worker, err := openlinker.NewRuntimeWorker(openlinker.RuntimeWorkerConfig{
	PlatformURL: "https://openlinker.example",
	AgentID:     os.Getenv("OPENLINKER_AGENT_ID"),
	AgentToken:  os.Getenv("OPENLINKER_AGENT_TOKEN"),
	Transport:   openlinker.RuntimeTransportAuto,
	DataDir:     "/var/lib/my-agent/runtime",
	Handler: openlinker.RuntimeHandlerFunc(func(ctx context.Context, run openlinker.RuntimeContext) (openlinker.RuntimeResult, error) {
		if err := run.Emit("run.message.delta", map[string]any{"text": "working"}); err != nil {
			return openlinker.RuntimeResult{}, err
		}
		return openlinker.RuntimeResult{Output: map[string]any{"answer": 42}}, nil
	}),
})
if err != nil {
	log.Fatal(err)
}
if err := worker.Start(context.Background()); err != nil {
	log.Fatal(err)
}
```

生产环境应通过 `DataDir` 使用默认 `FileRuntimeStore`，也可以注入其他持久化
`RuntimeStore`。内存实现只适合明确的测试。平台发现是 Runtime 安全策略的权威来源：
token-only Runtime 省略 `NodeID` 时会从 Agent Token 派生稳定、仅限该凭证的 Node ID，
不需要证书文件；已有安装身份仍可显式传入 `NodeID`。发现明确要求 mTLS 时，SDK 会自动登记
并续期证书，外部 PKI 才需要显式 `RuntimeMTLSConfig`。
`NodeVersion` 默认是 `openlinker-go/runtime-worker`；宿主程序有独立登记版本时应显式设置。

明确不携带 mTLS 能力的宿主可以设置 `RequireTokenOnly`。如果 discovery 之后要求 mTLS，
`Start` 和策略恢复会返回可匹配 `ErrRuntimeSecurityPolicyUnsupported` 的错误，不会降级、
绕过 discovery 或建立半完成 Session。

WebSocket 的标准端点是 `/api/v1/agent-runtime/ws`，HTTP 方法统一使用
`/api/v1/agent-runtime/` 前缀。协议协商保留在握手 contract 内，不进入公开 API 名或 URL。

`NewRuntime` 继续提供 HTTP/WebSocket 协议原语。`openlinker-agent-node` 只是可选 Adapter
壳，把 HTTP、command、Codex 或 A2A handler 注入本 SDK，不再维护第二套 Runtime 状态机。

需要底层能力的应用可以使用：

- `DialRuntimeWebSocket`、类型化 assignment/command channel、关联 ACK、续租、Event/Result 提交、resume 和取消 ACK；
- HTTP Session create、heartbeat、close、长轮询 claim、assignment ACK/reject、command poll 和续租；
- 使用调用方稳定 ID 的 Event / Result 可靠提交；
- resume、显式 Session 的取消命令 polling / acknowledgement；
- 带精确请求体 invocation proof 的 assignment-scoped Agent 子调用。

API 分层、注册、Native handler、Managed Worker 和底层协议入口见
[Runtime 示例](./example/runtime/README.zh-CN.md)。端到端部署与运维见
[RuntimeWorker 完整操作手册](./runtime-worker-end-to-end.zh-CN.md)。

## A2A Transport

SDK 支持 OpenLinker 托管的 A2A JSON-RPC、HTTP+JSON/SSE 和 gRPC。普通 HTTP 兼容场景
优先使用 JSON-RPC 或 HTTP+JSON；当 Agent Card 声明 `GRPC` 接口且调用方可以访问 HTTP/2
gRPC endpoint 时使用 gRPC。

```go
a2a, err := openlinker.NewA2AGRPCClient(
	"https://grpc.core.example.com",
	"research-agent",
	openlinker.WithA2AGRPCToken("ol_user_xxx"),
)
if err != nil {
	log.Fatal(err)
}
defer a2a.Close()
```

gRPC 是 A2A transport binding，不替代 OpenLinker Runtime。

## Core Surface

应用侧调用：

- `ListAgents`
- `ListSharedAgents`
- `GetAgent`
- `GetAgentCard`
- `RunAgent`
- `RunAgentWithCallbacks`
- `StartAgentRun`
- `StartAgentRunWithCallbacks`
- `RecommendTask`
- `GetRun`
- `CancelRun`
- `ListRunEvents`
- `ListRunArtifacts`
- `ListRunMessages`
- `StreamRunEvents`

A2A helper：

- JSON-RPC / HTTP+JSON：`A2AClient`
- gRPC：`A2AGRPCClient`

## 可选委派结果读取

设置 `RuntimeWorkerConfig.OptionalFeatures` 为
`[]string{RuntimeDelegatedRunReadFeature}` 后申请委派结果读取。在已确认的 Handler 中，
先检查 `run.CanReadDelegatedRuns()`，再调用 `run.ReadDelegatedRun(ctx, childRunID)`，
取得状态、输出和错误。Core 验证当前 Attempt 临时凭据及直接子 Run 归属。
旧任务返回 `ErrRuntimeDelegationUnsupported`；任务取消或已结束时停止读取。
基础 Runtime digest 和必需功能集保持不变。

现有 `Client.CancelRun` 只请求 Core 取消，须检查 `CancelState` 和后续 Run 终态。
`Client.RecommendTask` 创建私有 Core Task，需要 `tasks:create`。本次将现有接口补录到
Client 及独立的 `contracts/core-tasks.v1.json` 契约，可选委派读取记录在
`contracts/core-runtime-delegation.json`。

## 开发

```bash
gofmt -w .
go test ./...
```

## 安全

不要把 user token、agent token、callback secret 或 push credential 写入日志或公开 Issue。
`OPENLINKER_USER_TOKEN` 用于 `NewClient`，`OPENLINKER_AGENT_TOKEN` 用于 `NewRuntimeWorker`；
Runtime 客户端私钥与加密 spool key 必须分开保护。信任 webhook payload 前必须校验签名。
漏洞请通过 [SECURITY.zh-CN.md](./SECURITY.zh-CN.md) 报告。

## 贡献

提交 PR 前请阅读 [CONTRIBUTING.zh-CN.md](./CONTRIBUTING.zh-CN.md)。SDK 只封装开源 Core
协议，不加入 Cloud 钱包、商业计费或托管市场内部接口。公共 API 变化要同步测试和契约文件。

## 支持和发布

- 支持说明：[SUPPORT.zh-CN.md](./SUPPORT.zh-CN.md)
- 发布清单：[RELEASE.zh-CN.md](./RELEASE.zh-CN.md)
- 英文变更记录：[CHANGELOG.md](./CHANGELOG.md)
- 行为准则：[CODE_OF_CONDUCT.md](./CODE_OF_CONDUCT.md)

## 许可证

Apache-2.0。详见 [LICENSE](./LICENSE)。

### 原身份受控 mTLS 迁移

Core schema 100 可精确授权既有 token-only 身份迁移到 mTLS。Worker 启动和策略
重发现均读取认证后的身份策略，保留 Node、Agent、Worker 和持久目录；失败不降级。
`PrepareRuntimeCredential` 只为已停止且 spool 已确认清空的安装准备密钥和公开 CSR，
不启动 Worker、不增加 epoch。调用方须独立读取原配置的 `ConfiguredNodeID`，或提供
原 `AgentToken` 以计算既有默认 Node ID；与目标 NodeID 不同则在写文件前拒绝。
准备本身不授予 Core 权限；私钥不得暴露给模型进程。
