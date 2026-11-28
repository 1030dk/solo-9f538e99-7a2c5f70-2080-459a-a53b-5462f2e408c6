# RTP 返送丢包按时交付测试平台

用真实 UDP 链路验证「RTP 返送（反馈 + 修复）在丢包/延迟后能否按时按序交付」。
FastAPI 提供 `/docs`（Swagger）与一个浏览器表单页 `/`，故障参数只下发给中间
转发端，发送端与接收端均无故障视角。

## 架构

```
            媒体 (RTP, UDP)                 媒体 (RTP, UDP)
  发送端  ───────────────────►  故障注入转发端  ───────────────────►  接收端
    ▲                                   │                                 │
    │            反馈 (NACK, UDP)       ▼                                 │
    └───────────────────────────────────┴─────────────────────────────────┘
```

- `app/sender.py`：按 20ms 节拍发送两组各四包原包；NACK 模式只在收到反馈时
  重传，RED 模式每组主动发一个 XOR 冗余包。每组额外媒体包（重传或冗余）至多 1 个。
- `app/proxy.py`：**唯一**持有故障表（按原包序号丢弃/加延迟）的组件；转发反馈
  包时加固定单程 20ms，转发修复包（PT=97/98）时加固定单程 20ms，修复包不查故障表。
- `app/receiver.py`：真实检测丢包（收包见空洞立即 NACK；末包丢失由检测定时器
  发现），按组按序交付：包齐即交，到 150ms 截止仍缺则标缺号继续；已交付组不被
  迟到包补写；全部序号运算支持 16 位回绕。
- `app/rtp.py`：RTP（PT=96 原包 / 97 重传 / 98 冗余）与自定义 NACK 编解码。
- `app/runner.py`：编排一次完整测试，以 SSE 流式返回全部事件和结尾统计。

## 交付规则（对应需求）

- 连发两组等长 RTP 媒体包，每组 4 包，原包间隔 20ms。
- 修复包、反馈包单程各延迟 20ms（由转发端施加）。
- 每组最多 1 个额外媒体包，重传与冗余共用预算。
- 每组至多丢 1 个原包、其余原包延迟不超过 20ms 时，从本组首包计划发出起
  150ms 内原样交齐（API 校验强制该故障约束）。
- 按组按序：轮到本组且四槽齐全立即交付；截止仍缺则在交付事件中给 `missing_seqs`
  并继续下一组；迟到包只产生 `late_packet_ignored` 事件，绝不回写已交付组。

## 启动

### docker compose

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000/  或 http://localhost:8000/docs
```

容器内所有测试 UDP 套接字均建立在 loopback 上，仅需发布 8000 HTTP 端口。

### 本地（无容器）

```bash
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 运行测试

`POST /run`，请求体示例（起始序号 65533，触发 65535→0 回绕）：

```json
{
  "start_seq": 65533,
  "repair_mode": "nack",
  "faults": [
    {"drop": false, "delay_ms": 0},
    {"drop": false, "delay_ms": 0},
    {"drop": false, "delay_ms": 0},
    {"drop": true,  "delay_ms": 0},
    {"drop": false, "delay_ms": 0},
    {"drop": false, "delay_ms": 0},
    {"drop": false, "delay_ms": 0},
    {"drop": true,  "delay_ms": 0}
  ]
}
```

响应为 `text/event-stream`，事件类型：`run_started`、`packet_sent`、
`original_received`、`nack_sent`、`retx_received`、`fec_received`、
`fec_recovered`、`nack_ignored`、`group_delivered`、`late_packet_ignored`、
`run_finished`（含实发修复包/反馈包统计）、`stream_end`。

`tests/` 内置五个场景：

| 文件 | 场景 |
| --- | --- |
| `scenario_a_last_packet_loss.json` | 两组末包均丢失（回绕），NACK 重传，150ms 内交齐 |
| `scenario_b_timeout_late.json` | 一组预算耗尽后超时标缺，迟到包不补写 |
| `scenario_c_no_fault.json` | 无故障基线，零修复零反馈 |
| `scenario_d_red.json` | XOR 冗余恢复（RED） |
| `scenario_e_delay20.json` | 7 包各延迟 20ms 边界 + 1 丢包重传 |

命令行客户端：

```bash
python3 scripts/run_client.py tests/scenario_a_last_packet_loss.json
```

## 实测结果摘要（本机 loopback）

- 场景 A：两组分别在约 133ms / 212ms（截止 150ms / 230ms，相对各组首包）
  原样交齐；NACK→重传单程往返约 40ms；序号 65535→0 回绕正确。
- 场景 B：缺号组在 230ms 截止标缺 `seq=4` 交付，300ms 延迟原包于约 442ms
  到达被记为 `late_packet_ignored`，已交付内容不补写；第二个 NACK 因每组
  额外包预算耗尽被拒（`nack_ignored_budget=1`）。
- 场景 C/D/E：基线零修复、RED 两组均靠 FEC 恢复、20ms 延迟边界全部按时交齐。
- 同一场景连跑多轮、两个场景并发运行结果一致，无任务/套接字泄漏。
