# A股 Level2 历史数据 API · DataFlow Python SDK

**用 Python 实时查询已入库的沪深 A 股 Level2 历史数据。** `dataflow-l2` 按股票、日期、时段和字段查询逐笔成交、逐笔委托与十档盘口快照。只研究一只股票时，无需先下载全市场文件。这里的实时查询不提供盘中行情推送。

[免登录预览 100 笔真实成交](https://level2.dataflowserver.org/products/level2/api/?utm_source=github&utm_medium=repository&utm_campaign=level2_2026_q4&utm_content=sdk_sample_preview#free-sample) · [单股查询示例](#单股查询示例) · [数据覆盖与计费](https://level2.dataflowserver.org/products/level2/api/?utm_source=github&utm_medium=repository&utm_campaign=level2_2026_q4&utm_content=sdk_readme_pricing#pricing) · [全市场整包与 CSV 字段](https://github.com/submato/ashare-l2)

`sample_trades()` 免费试读，无需密钥。自选明细使用独立的 API 流量包：`query()` 返回 pandas DataFrame，`download()` 保存压缩 CSV。命中本地缓存不重复扣量。

Python SDK for on-demand historical China A-share Level 2 data (SSE and SZSE): tick-by-tick trades, individual orders and 10-level order book snapshots. Fixed sample free; custom queries metered. No live market feed.

## 安装

Python 3.11+。**自选历史新查询需要 0.1.10 或更高版本**。在运行脚本的 Python 环境中从 [PyPI](https://pypi.org/project/dataflow-l2/) 安装或升级：

```sh
python -m pip install -U "dataflow-l2>=0.1.10"
```

升级后重启 Python 进程或 Notebook 内核。原有查询代码、API Key 和缓存目录不用改。基础安装包含 `pyarrow>=18`。免费试读无需密钥，也不需要以下扩展：

- 付费下载：`python -m pip install -U "dataflow-l2[paid]>=0.1.10"`（含 cryptography）。
- 使用 `query()` 返回 DataFrame：`python -m pip install -U "dataflow-l2[pandas]>=0.1.10"`（含 cryptography 和 pandas）。

需要给 AI 客户端接入 stdio 工具时，可一次安装 [MCP 服务](https://github.com/submato/a-share-level2-mcp) 和 SDK：

```sh
python -m pip install -U dataflow-l2-mcp "dataflow-l2[paid]>=0.1.10"
```

## 免费试读：100 笔成交里有几笔超过 50 万元？

```python
from decimal import Decimal
from dataflow_l2 import Level2

rows = Level2().sample_trades()
amounts = [Decimal(r["price"]) * Decimal(r["volume"]) / 10000 for r in rows]
print(len(rows), "笔成交，超过 50 万元的有", sum(v > 500000 for v in amounts), "笔")
print(f"最大单笔 {max(amounts):,.2f} 元")
```

无需密钥。固定样本为 600519.SH 在 2025-12-31 的 100 笔成交，**9 笔超过 50 万元，最大一笔 2,085,000.00 元**。价格除以 10000 换算为元，数量为股。全部记录在同一毫秒，不能按时间去重，也不适合测连续交易信号。代码采用 MIT 许可，行情数据不在此许可范围内。

- `sample(days)` 返回 `600519.SH` 在 2025 年的固定汇总字典，可选 `1、5、23、243` 个交易日。不是指定日期的查询。
- `sample_trades()` 读取[真实逐笔成交 CSV](https://level2.dataflowserver.org/products/level2/api/sample/trades.csv)，返回 100 个字典，不含表头。各列保留字符串，避免丢失前导零或大整数精度。接口不可用时抛出网络异常（如 HTTP 404）；格式或行数不符抛出 `ValueError`，不会替换为模拟数据或切换到收费接口。

继续练习：[大单筛选](https://github.com/submato/ashare-l2/blob/main/scripts/large_trades.py) · [资金流统计](https://github.com/submato/a-share-capital-flow) · [十档盘口回放](https://github.com/submato/a-share-order-book) · [逐笔回测](https://github.com/submato/a-share-tick-backtest)。

<a id="历史明细可能扣流量"></a>

## 单股查询示例

**如何用 Python 查询 A 股开盘第一分钟的逐笔成交？** 安装上面的 `dataflow-l2[pandas]`，用 `trades` 选成交通道，将时段限制为 09:30:00 至 09:30:59.999。以下自选明细查询会消耗流量，免费试读请用 `sample_trades()`。

先[查自选股票的覆盖范围和流量规则](https://level2.dataflowserver.org/products/level2/api/?utm_source=github&utm_medium=repository&utm_campaign=level2_2026_q4&utm_content=sdk_trade_example)。建议从一只股票的一个交易日开始，确认字段和单位后再扩大范围。

先在进程环境中安全注入专用 `LEVEL2_API_KEY`。不要把密钥写进代码、命令历史或对话。下面两个方法会主动访问历史数据服务；只在确认接受计费后执行。**SDK 本身没有 MCP 的二次确认开关。**

```python
from dataflow_l2 import Level2

client = Level2()
params = dict(
    symbol="600519.SH", start_date="2025-01-02", end_date="2025-01-02",
    channel="trades", fields=["time", "price"],
    start_time="09:30:00", end_time="09:30:59.999",
)
path = client.download(**params)  # pathlib.Path，压缩文件 .csv.gz；空结果为 None
print(path)
frame = client.query(**params)    # 同参数复用缓存；空结果为 DataFrame
print(frame.head())
```

`channel` 可选 `trades`（逐笔成交）、`orders`（逐笔委托）、`quotes`（十档行情快照）。字段、日期可用性以服务端为准。`fields` 和起止时间可省略；缩小**查询条件**可以减少下载量，`head()` 只影响本地展示。大区间建议按月使用 `download()`。

### 开盘集合竞价：查 09:15 至 09:25 的历史快照

想知道开盘前有多少条行情更新，用 `quotes` 而不是 `trades`。下面是另一笔独立的收费查询，需安装 `dataflow-l2[pandas]`：

```python
from dataflow_l2 import Level2

quotes = Level2().query(
    "600519.SH", "2025-12-31", "2025-12-31", channel="quotes",
    start_time="09:15:00", end_time="09:25:00.999",
    fields=["time", "bid_px1", "ask_px1", "bid_vol1", "ask_vol1"],
)
if quotes.empty:
    print("该时段没有快照，先核对交易日和覆盖范围")
else:
    print(len(quotes), "条快照；最后一条原始记录：")
    print(quotes.tail(1).to_string(index=False))
```

集合竞价的盘口字段与连续竞价含义可能不同，最后一条快照不一定是开盘成交价。需要[更换证券或查询日期](https://level2.dataflowserver.org/products/level2/api/?utm_source=github&utm_medium=repository&utm_campaign=level2_2026_q4&utm_content=sdk_opening_auction)时，先验证一笔，再开始批量任务。

### 批量查询之前

- **服务端提示（0.1.8 起）**：`client.last_warnings` 是本线程最近一次查询的提示元组，批量下载按请求顺序汇总。每项包含 `code`、`level`、`message` 和可选的 `details`。按 `code` 判断，勿解析文案。新增提示也会以 `RuntimeWarning` 显示。缓存重放交付时的提示，不额外联网；老缓存与旧服务端仍可使用。
- **未来日期**：按北京时间判断。只查未来日期会直接报错，不扣量。跨未来日期时，SDK 先查询该通道最新可用交易日，发出 `RuntimeWarning`，再按实际截止日查缓存或拆分批次。例如，最新数据到 12 月 25 日时，查询 12 月整月只交付到 25 日。新数据入库后实际区间可能变长，重新整段下载可能再次扣量；只补新数据请从下一交易日开始，重试旧下载请使用提示中的实际截止日。
- **部分记录异常**：支持异常行报告的服务会剔除时间无效或已核实损坏的记录，保留其余数据。请留意 `RuntimeWarning`，并用 `client.last_dropped_rows` 查看按交易日统计的剔除行数（如 `{'2021-04-26': 4}`）。这是筛选时段前的异常行数，不是实际缺失的成交笔数。缓存命中也会提示，要求完整交易日的研究应排除相应日期。
- **跨日缺记录**：支持缺日报告的服务会跳过没有该证券记录的交易日，不补零。`download()` 和 `query()` 会发出 `RuntimeWarning`，可用 `client.last_missing_days` 读取最近一次查询的缺日元组（如 `('2022-06-27',)`），命中缓存也会提示。仅所选时段为空不算缺日。缺日不代表停牌或零成交。缺少源文件或读取失败仍会报错；超过 256 个缺日请分段查询。
- **空结果**：检查代码后缀、上市日期、停牌与数据覆盖。短窗口无成交不代表整天没行情；扩大时段或换通道属于新查询，可能扣量。不要循环刷新空结果。
- **HTTP 402**：先[检查余额或补充流量](https://level2.dataflowserver.org/products/level2/api/recharge/?utm_source=github&utm_medium=repository&utm_campaign=level2_2026_q4&utm_content=sdk_balance_help)，也可缩短日期范围、减少字段。不要反复提交原请求。
- **提示升级 SDK**（V2 HTTP 409，V3 HTTP 400）：本次未受理、未扣量。按[安装说明](#安装)升级到 0.1.10 或以上并重启 Python 或 Notebook 内核。用 `python -m pip show dataflow-l2` 核对当前环境的版本，无需更换 API Key。请保留缓存和原订单重试记录。
- **HTTP 429**：暂停并发任务，按 `Level2Error.retry_after` 提示等待。优先串行查询；繁忙不等于没有数据。

<a id="v3"></a>

### 可选直接交付与重试（0.1.9 起）

升级不改变默认计费流程。`Level2()` 仍用 V2，收齐文件后确认扣量。仅在接受**先扣量、后传输**时使用 `Level2(delivery="v3")`。V3 通过 HTTPS 直接返回文件，无需再发确认请求。空结果不扣量，但文件未收齐也可能已经扣量。

- 首次请求前，SDK 在本机缓存中保存订单标识。不会自动重发付费查询，也不会从 V3 自动回退到 V2。旧的 `.pending` 订单仍优先按原协议确认。两个模式共享已完成的缓存。
- 断线或未收到响应时，保留原 SDK、API Key、缓存和参数，**在首次扣量后 30 分钟内**重新调用。服务端重新导出并校验订单和结果，一致时不重复扣量。不是字节级续传。跨未来日期时请使用原实际截止日；不要换用官网单文件版重试 PyPI 版订单，两者请求的交付格式不同。
- 遇到 V3 的 409 冲突或 410 过期，请先核对历史扣量。`refresh=True` 和 `clear_cache()` 不会放弃未完成的 V3 订单。仅在确认放弃原订单、接受重新扣量并停止其他下载后，才可手动移除该异常的 `exc.retry_file` 指向的单个 `v3-retry` 文件。移除不会退款。
- V3 的 `client.last_timings["delivered_bytes"]` 是收齐的文件大小，不代表本次新增扣量。`source="resume"` 表示沿用上次的订单标识。

### 默认 V2 交付格式与计费（0.1.5 起）

收费查询使用 `POST /v2/query`，确认仍使用 `POST /v1/confirm`。SDK 不会退回旧版查询接口。部分查询改用 Parquet，可能缩短下载时间、减少流量；小结果和部分 ETF 等仍可能使用 CSV.gz。**按服务端实际交付的文件字节数扣量**，与本地导出的文件大小无关。并非所有查询都会提速或节省流量。

- `query()` 直接读取已验证的 Parquet 或压缩 CSV。保留返回列顺序，`date` 为字符串，`time` 为九位文本（如 `093000000`），成交和委托编号使用可空的 `UInt64`。
- `download()` 仍返回 `.csv.gz` 路径。若交付的是 Parquet，SDK 在本机分批转换并缓存 CSV，两份文件都会占用磁盘。使用相同参数和缓存调用两个方法，无需再查一次。若本地转换中断，请保留缓存，解决磁盘等问题后用原参数重试；即使重试 `download(refresh=True)`，也会先恢复未完成的转换并发出提醒。
- 升级后可继续使用旧缓存和待确认文件，不必清空缓存。若只想另存 DataFrame，执行 `frame.to_parquet("ticks.parquet", index=False)` 即可，不会联网。
- 成功收货后，`client.last_timings` 中的 `delivery_format` 和 `confirmed_bytes` 是交付格式和回执确认的字节数。`source="resume"` 指原订单恢复确认，不能按新订单重复统计。缓存命中不产生新回执。
- 遇到未受理的并发限制时，`Level2Error.retry_after` 给出建议等待秒数。SDK 不会自动重发收费查询。

默认缓存位于 `~/.cache/dataflow-l2/`，可用 `Level2(cache_dir="...")` 指定私有目录。付费缓存按密钥、服务地址和完整请求隔离，包含空结果；确认提交后存储的是可直接读取的压缩明细，请妥善保管。删除缓存、变更密钥或参数可能导致重新计费。下载收到加密结果后才确认；确认中断时，保留 `.pending` 并用原参数和原缓存重试。`Level2Error.status == 410` 表示预留已过期，再次调用可能重新查询。不要无限自动重试。

## 交易日与批量续传（0.1.4 起）

`download()`、`query()` 遇到全程休市的日期范围，在本地返回 `None` 或空 DataFrame，不联网、不计费。混合区间仍是一次查询，不拆分已缓存的请求。内置 2007–2026 年 XSHG 休市日历（与服务端 `exchange_calendars 4.13.4` 一致）；其他年份仅跳过周末，工作日交给服务端判断。

```python
# 调用时立即执行。下例最多 4 笔：两只证券 × 9 月 30 日、10 月 8 日两个交易日。
results = client.download_batch(
    symbols=["588080.SH", "600519.SH"],
    start_date="2026-09-30", end_date="2026-10-08",
    channel="quotes", fields=["wind_code", "time", "ex_code"],
)
for symbol, day, path in results:
    print(symbol, day, path)  # 该交易日查询为空时 path 为 None
```

- 按交易日、证券输入顺序串行执行，重复代码只处理一次。每笔未缓存请求单独计费。整段下载与逐日下载的缓存键不同，不要对同一范围混用两种方式。
- 遇错即停，异常备注标明证券与日期。保持密钥、缓存目录和查询参数不变，重新运行即可复用已完成的单日文件，优先恢复待确认回执。未收齐的单个文件需重下，不是字节级续传。
- 连续查询时复用同一个 `Level2` 实例。每个实例最多保留一条空闲连接，下一笔请求只复用同进程、同源、空闲不足 15 秒的连接。可用 `with Level2() as client:` 或 `client.close()` 释放空闲连接。`Level2(keep_alive=False)` 关闭跨查询复用，单笔查询和确认仍可共用连接。断线不自动重发付费查询，只有已保存的同一笔确认可以重试。
- `client.last_timings` 记录当前线程最后一次调用的诊断信息，不含密钥。`source` 为 `closed`、`cache`、`network` 或 `resume`。`query_connection_reused` 表示是否沿用上一笔的连接，`reused_connection` 表示确认时是否沿用本次查询连接。
- 比较性能时区分首次请求、连续请求和本地缓存。`total_s` 是一次网络下载或 `query()` 返回前的总耗时（秒），包括本地转换；`query_s` 是等待响应头时间，`download_s` 包含接收及落盘，`confirm_s` 为确认往返，`decrypt_s` 为解密及保存。`frame_s` 为生成 DataFrame 耗时，`csv_s` 为 Parquet 转 CSV 或复用已转换文件的耗时。`server_*_s` 已包含在客户端耗时内，不要重复相加。批量下载只记录最后一笔，不代表整批耗时。

## 刷新或清除本地缓存（0.1.2 起）

只需要纠正一笔数据时，给原来的 `download()` 或 `query()` 加一次 `refresh=True`。新结果会替换该笔缓存，后续去掉这个参数即可复用。**每次主动刷新都可能重新扣量。** 新交付通过验证前保留原文件；验证通过后，旧的 CSV 导出会随之失效。

从 0.1.3 开始，沪市 ETF（51、56、58 开头）的纯数字、`.SH`、`.SZ` 在其他参数相同时共享缓存。升级会复用已有结果，不会自动重下旧文件。如果有待确认的下载，刷新会先恢复确认、返回该笔结果并发出 `RuntimeWarning`，不会再发一笔查询。仍需新数据时再显式刷新一次。

```python
path = client.download("588080.SH", "2026-12-04", "2026-12-04",
                       channel="quotes", refresh=True)
```

要清除某只证券所有日期、时段、字段和数据类型的缓存，单独运行 `client.clear_cache(symbol="588080.SH")`。它只处理当前缓存目录、密钥和服务地址下的该证券，保留免费样例和待确认文件。沪市 ETF 的纯数字、`.SH` 和 `.SZ` 写法会一起清理。

清理不联网、不扣量，返回立即删除的查询条数。旧版没有证券标记的缓存会在下次访问时失效，因此即使返回 `0`，下次查询也可能重新扣量。刷新和清理二选一即可。

共享缓存目录时，等待同一笔刷新成功的调用会复用该结果。`query()` 读完 DataFrame 后才释放缓存锁。`download()` 返回的是缓存路径，若需长期保存，请在清理或再次刷新前自行复制文件。

## 本地测试与打包

在本仓库根目录运行，离线测试模拟所有数据请求：

```sh
uv venv --python 3.12
uv build --out-dir dist
uv pip install dist/dataflow_l2-0.1.10-*.whl 'cryptography>=42' 'pandas>=2'
.venv/bin/python -m unittest discover -s tests -v
```

发布维护者：在 PyPI 为 `dataflow-l2` 配置 GitHub Trusted Publisher（`submato/a-share-level2-python`，工作流 `publish.yml`，环境 `pypi`），在 GitHub 为环境设置审批人。更新版本并审核默认分支后，手动运行发布工作流。构建和上传分属不同任务，不使用长期令牌。
