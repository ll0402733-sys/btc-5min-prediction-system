# 我们需要什么数据

先解决连续性，再加策略。一次好运和一段有优势的策略，很容易在几十笔样本里看起来一样。

## 优先积累的内容

1. 同一五分钟市场的完整现货轨迹：时间、成交、盘口、开盘附近和到期附近的变化。
2. 每次信号的策略版本、方向、阶段、信号价格、市场状态。普通信号的 30/60/120 秒是开盘后阶段，R30 是到期前 30 秒，别混用。
3. Predict 的市场 ID、当时盘口、可买数量、报价时间与耗时、手续费。失败和跳过也要留在本地，不只保存成功样本。
4. 同一个 Predict 市场的官方结果、结算读取时间，以及仍未结算的记录。
5. 缺失区间、重连、读取重试、时间偏差。没有这些，很容易把停机期间当成“策略没有交易”。

现阶段先积累不同日期、时段、波动行情的数据。不要为了增加数字重复算同一市场，或不断试参数后只留下最好的那组。改策略要留版本，后续新数据单独验证。

## 不需要密钥的贡献方式

```powershell
# 连续采集，按 UTC 日期保存；Ctrl+C 停止
.\.venv\Scripts\python.exe tools\collect_public.py --seconds 0

# 示例日期自行改；必须包含时区，起止时间按分钟对齐，结束时间不含在结果里
.\.venv\Scripts\python.exe tools\backfill_spot.py --start 2026-12-01T00:00:00Z --end 2026-12-02T00:00:00Z
```

历史 K 线只能补价格轨迹。它不含当时的完整 Predict 可成交盘口，也不证明当时能成交。补数记录明确标记为 `binance_spot_rest_backfill`，不能和实时影子混算。遇到中断，工具保留部分文件并报错；检查最后一根 K 线，再从缺失时间另起一个范围。

## 分享前导出

```powershell
# 公开行情：通配符由工具展开；输出文件必须是新文件
.\.venv\Scripts\python.exe tools\export_dataset.py "data/public/spot-*.jsonl" --output exports\spot-batch-01.jsonl

# 影子：使用已核对的证据文件，不要把实盘账本和各种原始日志混进去
.\.venv\Scripts\python.exe tools\export_dataset.py control\logs\predict_quote_evidence.jsonl control\logs\predict_r30_evidence.jsonl --output exports\shadow-batch-01.jsonl

# 合并其他人已经导出的文件；重叠记录去重
.\.venv\Scripts\python.exe tools\export_dataset.py "local/shared-*.jsonl" --output exports\merged-batch-01.jsonl
```

导出器重建每条记录，只接收固定的字段和类型。不转发任意嵌套对象、错误全文、钱包地址、订单哈希、签名、配置或请求头；白名单数值字段里夹入文本也会拒绝。输出目录默认被 Git 忽略，程序不会上传。

它输出 `written`、`rejected`、`duplicates` 三个计数。拒绝数不是亏损数，而是格式不支持、字段不合规或记录还没写完整。原始文件留在本地查原因。

`btc_public_v1` 保留公开现货事件和来源；`btc_shadow_public_v1` 保留规范化后的市场 ID、信号单元、方向、报价、金额及官方结算。所有影子都带 `full_fill_assumption=true`。没有官方结果的记录不会导出净收益。

导出格式是便于分享的精简子集，不是原始轨迹的完整替代品。首次导出不要同时混入同一笔原始报价和后来更新的结算版本；选最新证据快照。合并遇到同一身份的记录保留先出现的一条，文件名按排序读取；不要把不同时间的结算快照当作新的样本。

## 怎样交给项目

目前没有中心数据库，不用注册额外账户或交出密钥。先在 GitHub Issue 说明你采集的日期范围、来源、版本、总条数、缺失情况和导出计数。准备好经过检查的小型导出包，再由维护者确认接收方式；大文件不直接塞进代码仓库。

公开行情也受数据提供方条款约束。贡献者自行确认有权分享。个人的实盘交易和账户信息不属于这个数据征集范围。

下一步如果做集中采集，先定版本化 schema、增量上传、校验、去重和来源追踪，再接对象存储或数据库。把这些规则做好，比先堆一个看起来很大的总收益数字更有用。
