# BTC 五分钟预测：从采集到模拟、影子和复盘

这套代码是边跑边改出来的。它观察 BTC 现货盘口和成交，把信号映射到五分钟预测市场，再记录报价、结果和费用。

开源的是代码和空白配置。个人账户、私钥、API 密钥、代理订阅、交易账本和历史收益数据都没有放进来。

**先从采数据开始。默认启动器只运行研究进程，不启动实盘。** 当前完整研究链路按 Windows + Python 3.12 验证；原系统用到了 Windows 文件锁，还没有完成 Linux 适配。

## 里面有什么

| 部分 | 做什么 | 需要什么 |
|---|---|---|
| 公开行情采集 | 保存 BTC 逐笔聚合成交、20 档盘口、1 分钟 K 线 | 网络，不需要密钥 |
| 历史现货补数 | 下载已经收盘的 1 分钟 K 线 | 网络，不需要密钥 |
| 模拟研究 | 按原有规则产生信号、记录假设交易和官方结果 | Binance Prediction 的读取资格和本地 API 配置 |
| S4 / S6 独立影子 | 收到新信号后，读取 Predict 真实盘口，估算 2U 买入报价 | 上述信号源 + Predict API key；不需要钱包私钥 |
| R30 影子 | 到期前 30 秒观察反转机会，保留原有时效、轨迹和结算检查 | 完整研究链路、健康时钟和可访问的 API |
| 官方结算核对 | 用 Predict 的官方结果计算影子的假设净收益 | Predict API key |
| 实盘执行源码 | 保留原来的下单、限额、暂停、未知订单处理逻辑供审阅 | 默认启动器不会调用，本文不提供一键实盘 |

模拟数字、影子报价收益和真实账户利润是三种数据。影子按当时盘口估算全额成交，不能当成实际成交记录。仓位、手续费口径和策略版本不一致时，也不能直接相加。

## 五分钟跑通一个示例

在 PowerShell 执行：

```powershell
git clone https://github.com/ll0402733-sys/btc-5min-prediction-system.git
cd btc-5min-prediction-system
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe tools\runtime.py
.\.venv\Scripts\python.exe tools\collect_public.py --demo
.\.venv\Scripts\python.exe tools\export_dataset.py data\public\demo.jsonl --output exports\demo.jsonl
```

示例会生成 10 条**合成数据**，只用来检查安装和导出流程。它没有收益，也不会访问交易账户。

然后采一分钟真实公开行情：

```powershell
.\.venv\Scripts\python.exe tools\collect_public.py --seconds 60
```

看到“本次新增公开行情”大于 0，再检查 `data/public/spot-日期.jsonl`。持续采集用 `--seconds 0`，停止用 Ctrl+C。网络失败会重连；文件没增长，就不能把“进程还在”理解成“数据正常”。

默认直连。需要代理时，只配置自己能合法使用的地址，例如：

```powershell
$env:BTC_BINANCE_PROXY = 'http://127.0.0.1:7890'
$env:PREDICT_PROXY = $env:BTC_BINANCE_PROXY
```

仓库不附带代理节点或订阅。代理变量要在启动进程前设置；API 不可用时先查网络、账户资格和平台限制。

## 接入完整模拟和影子

1. 运行 `tools/runtime.py`。它会创建 `live/live_credentials.env` 和 `live/predict_credentials.env`，已有文件不会覆盖。
2. 在本地编辑前一个文件，填写有 **Binance Prediction 读取权限**的 `BINANCE_API_KEY`、`BINANCE_SECRET_KEY`。普通现货权限不代表能读取 Prediction 合约。
3. 在 [Predict 开发者控制台](https://developers.predict.fun) 申请 API key，填写后一个文件的 `PREDICT_API_KEY`。跑这里的只读入口不需要账户地址、签名私钥或钱包登录。
4. 检查配置并启动：

```powershell
.\.venv\Scripts\python.exe tools\run_research.py --check
.\.venv\Scripts\python.exe tools\run_research.py
```

启动器依次启动时钟、行情、模拟、策略统计、S4/S6、R30、官方结算核对。任一进程退出，会停止这次启动的其他进程，错误保留在本地 `control/logs`。它不安装开机任务、不自动开实盘。保持这个终端运行；按 Ctrl+C 停止。

`--check` 只检查配置字段，不代表 API 权限已经验证。具体链路和故障定位见 [接入说明](docs/INTEGRATION.md)。

## 想一起积累数据，怎么参加

最有用的是连续的新数据：信号出现时的盘口、真正能买到的价格、报价耗时、缺失区间，以及同一市场的官方结算。只有收盘涨跌，解释不了当时为什么成交不了。

没有 API 资格也能贡献公开现货采集和历史补数；有 Prediction 信号源和 Predict API key，可以跑只读影子。**不需要把私钥交给任何人。**

- [采什么、怎么导出、怎么合并](docs/DATA.md)
- [从零搭建时踩过的坑](docs/BUILD_NOTES.md)
- [参与开发与提交数据](CONTRIBUTING.md)

目前没有集中接收服务器，程序不会自动上传。先在本地积累，按白名单导出，再检查并分享。多个采集器记录同一市场，不等于多了一批独立交易样本。

## 验证

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -B -m pytest -q
.\.venv\Scripts\python.exe tools\audit_release.py
```

测试使用临时目录、假密钥，并阻断外部网络。GitHub Actions 也会在 Windows 上运行测试和发布文件检查。测试通过说明这些行为符合测试预期，不代表未来能盈利。

代码采用 [MIT](LICENSE) 许可证。第三方 API、数据和 SDK 仍按各自的条款使用。
