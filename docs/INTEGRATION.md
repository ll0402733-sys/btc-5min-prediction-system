# 接入与运行

## 两条入口要分清

`collect_public.py` 是独立的公开现货采集器。它的文件给研究和数据分享用，**不会自动替代原系统的 Prediction 合约信号源**。

完整链路是：

```text
Binance 公开现货 WS ──┐
Binance Prediction GET ├─ logger / paper bot ── S4、S6 只读报价 ─┐
公开服务器时间校准 ───┘                         R30 只读报价 ─┤
Predict 市场 / 盘口 GET ─────────────────────────────────────┘
Predict 官方结算 GET ── 对齐市场与费用 ── 影子结算证据文件
```

现货的分钟开盘价、Binance Prediction 的参考价、Predict 的参考价不一定相同。不能用一个平台的涨跌替另一个平台结算；缺失的当时盘口也不能用现在的盘口“补回”。

## 配置放哪里

默认运行根目录是这个仓库。可在启动前设置 `BTC_5MIN_ROOT` 指向另一个专用目录；不要指向已有实盘目录或别人的数据目录。

| 本地文件 / 变量 | 用途 |
|---|---|
| `live/live_credentials.env` | Binance Prediction GET 所需的 API key 与 secret |
| `live/predict_credentials.env` | 只读流程只用 `PREDICT_API_KEY` |
| `BTC_BINANCE_PROXY` | Binance 网络代理；不设置为直连 |
| `PREDICT_PROXY` | Predict 网络代理；不设置时跟随 Binance 配置 |
| `control/proxy/status.json` | 实测公共服务器时间偏差、往返耗时、状态更新时间 |
| `live/PREDICT_LIVE_ENTRY_PAUSED` | 初始化时创建的实盘暂停标记 |

配置示例都是空值。没有导出真实配置，也没有默认钱包。默认入口不创建 `*.confirm` 授权文件、不移除暂停标记。

`PredictReadOnlyClient` 不创建钱包签名器，只读 API 和用无签名 SDK 计算报价。历史 `PredictShadowWorker` 仍保留在实盘源码中，但新启动器使用独立的 `tools/shadow_readonly.py`，不调用那个实盘 worker。

S4/S6 新入口只收集新出现的这两个信号单元，模拟金额 2U。它保留信号市场状态并记录自适应状态，检查信号是否超过 20 秒、盘口是否超过 5 秒。该入口有独立版本 `public_s4_s6_v1`，没有复刻旧实盘进程里所有对照组；它的数据不要冒充旧账户的连续历史。R30 使用原有完整实现和自身的严格检查。

## 看哪些文件能判断在正常工作

| 文件 | 应观察到的变化 |
|---|---|
| `control/proxy/status.json` | 大约每 5 秒更新；`operational=true` |
| `control/logs/btc_spot_prediction_feed.json` | 新时间戳、行情年龄、合约信息 |
| `data/rule_research_trades.jsonl` | 新信号与后续结果；无信号时不保证每分钟新增 |
| `control/logs/public_s4_s6_state.json` | 读取位置、时钟状态、新尝试数 |
| `control/logs/predict_quote_shadow.jsonl` | S4/S6 的 `QUOTED` 或 `QUOTE_FAILED` |
| `control/logs/price_reversal_predict_shadow.jsonl` | R30 的触发、跳过、报价等记录 |
| `control/logs/predict_quote_evidence.jsonl` | 普通影子按 Predict 官方结果核算后的证据 |
| `control/logs/predict_r30_evidence.jsonl` | R30 的对应证据 |
| `control/logs/predict_shadow_reconcile_state.json` | 已结算数、待结算数、文件读取重试 |

目录里的 `.log` 是本地排错日志，可能包含请求信息。不要整包上传。

## 常见问题

- **现货能连，模拟没信号：** 先确认 Binance Prediction API 的读取资格与合约返回。只有公开 WS 不足以跑原策略。
- **Predict 401：** 检查本地 API key，不要把 key 发到 Issue。API key 是敏感信息，即使它不等于钱包私钥。
- **429：** 降低并发与调用频率。多个 key 不一定带来更多额度，同一应用共享限额。
- **没有报价：** 区分没有信号、信号过期、时钟失效、市场未匹配、盘口过旧和接口失败。不能为增加样本数关闭这些检查。
- **文件读取失败：** 原 R30 和结算核对保留有限重试和错误计数。不要让多个进程同时写同一文件；同步盘、杀毒扫描和编辑器也可能短暂锁文件。
- **内存增长：** 原始轨迹按日保存，导出逐行读取、用磁盘去重。保留清理策略前先备份需要的原始研究数据。
- **数字对不上：** 核对市场 ID、策略版本、时间区间、模拟金额、手续费、平局、未结算和重复数据。影子全额成交假设不能代替实盘部分成交明细。

## 参考的官方文档

- [Binance Spot WebSocket](https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams)
- [Binance Spot REST](https://developers.binance.com/en/docs/products/spot/rest-api)
- [Binance 仅市场数据端点](https://github.com/binance/binance-spot-api-docs/blob/master/faqs/market_data_only.md)：公开采集器使用 `data-stream.binance.vision`，补数使用 `data-api.binance.vision`，均不发送密钥。
- [Binance 开发文档目录](https://developers.binance.com/)：Prediction Trading 与 Spot 权限和接口分开查看。
- [Predict API 认证](https://dev.predict.fun/trading/authentication)：主网市场读取使用 API key；钱包操作另需 JWT。
- [Predict API](https://dev.predict.fun/api)、[WebSocket](https://dev.predict.fun/websocket)、[Python SDK](https://github.com/PredictDotFun/sdk-python)

接口、费率、权限和限流可能变化。遇到接口变更，以官方文档及返回结果为准。
