# A 股历史 Level2 Python SDK

按个股、日期和时段查询逐笔成交、逐笔委托和十档行情，不推送盘中行情。
[在线查询和流量计费说明](https://level2.dataflowserver.org/products/level2/api/?utm_source=pypi&utm_medium=package&utm_campaign=level2_2026_q4&utm_content=a-share-level2-python)
· [完整文档与示例](https://github.com/submato/a-share-level2-python#readme)

旧版收费查询接口已停用，请用 `python -m pip install -U "dataflow-l2[pandas]>=0.1.6"` 升级并重启 Python 进程或 Notebook 内核。无需修改业务代码或 API Key。
需要 Python 3.11+，基础安装包含 `pyarrow>=18`。

## 先算一次大单成交额，无需密钥

基础安装 `python -m pip install -U "dataflow-l2>=0.1.5"` 即可。下面只读取贵州茅台的 100 笔固定成交，不访问付费接口。

```python
from decimal import Decimal
from dataflow_l2 import Level2

client = Level2()
rows = client.sample_trades()
amounts = [Decimal(r["price"]) * Decimal(r["volume"]) / 10000 for r in rows]
large = [amount for amount in amounts if amount >= 200000]
print(f"{len(large)} 笔，合计 {sum(large):,.2f} 元")
```

预期输出：`34 笔，合计 16,124,000.00 元`。样例来自 2025-12-31 的同一毫秒，不能按时间去重。这是单笔金额筛选，不识别交易者身份。

[换成自选股票，查看日期覆盖和费用](https://level2.dataflowserver.org/products/level2/api/?utm_source=pypi&utm_medium=package&utm_campaign=level2_2026_q4&utm_content=pypi_large_trades) · [开盘集合竞价快照示例](https://github.com/submato/a-share-level2-python#readme) · [资金流统计](https://github.com/submato/a-share-capital-flow) · [十档回放](https://github.com/submato/a-share-order-book) · [逐笔回测](https://github.com/submato/a-share-tick-backtest)

## 换成历史明细（可能扣流量）

完整历史明细需要流量包和本机环境变量 `LEVEL2_API_KEY`。安装 `dataflow-l2[paid]` 后可用
`download()` 下载 `.csv.gz`，或安装 `dataflow-l2[pandas]` 后用 `query()` 读取 DataFrame。

先用一只股票、一个交易日试查。集合竞价阶段要看盘口变化，请用 `channel="quotes"`。空结果时先核对上市日期、停牌、通道和时段，不要反复刷新。HTTP 402 请[检查剩余额度](https://level2.dataflowserver.org/products/level2/api/recharge/?utm_source=pypi&utm_medium=package&utm_campaign=level2_2026_q4&utm_content=pypi_balance_help)；429 请降低并发并按 `retry_after` 等待。

**0.1.9 可选升级。** `Level2()` 默认仍使用 V2，收齐后确认扣量。同一实例可跨查询复用 HTTPS 连接；
使用 `with Level2() as client:` 自动释放，或用 `Level2(keep_alive=False)` 关闭跨查询复用。

只有显式使用 `Level2(delivery="v3")` 才启用直接交付。**V3 在发送文件前扣量，断线也可能已扣量。**
不自动重发或回退 V2。请在首次扣量后 30 分钟内用同一 SDK、密钥、缓存、参数和实际截止日重试；
相同订单、相同结果不重复扣量。409 冲突或 410 过期时先核对历史扣量，不要清缓存重新下单。
已保存的旧版待确认订单仍优先按原协议处理。详见 [V3 交付与重试](https://github.com/submato/a-share-level2-python#v3)。

0.1.8 增加通用服务端提示，不强制升级。`client.last_warnings` 返回本线程最近一次查询的提示元组，每项含 `code`、`level`、`message` 和可选的 `details`。请按 `code` 判断，文案可能调整。缓存命中重放交付时的提示，不额外联网获取文案。

0.1.7 起，纯未来日期直接报错，不扣量。结束日期在未来时先联网获取该通道最新可用交易日，提示并以实际截止日查询或读取缓存。新数据发布后区间变长，整段重查可能重新扣量。按北京时间判断。
服务端剔除无效时间或已核实损坏的记录时，SDK 发出 `RuntimeWarning`，可用 `client.last_dropped_rows` 读取各日剔除行数。剔除行数不等于缺失笔数。

0.1.6 起，跨日查询遇到该证券全天无记录时保留其他交易日，发出 `RuntimeWarning`，不补零。
通过 `client.last_missing_days` 查看缺失日期，缓存命中也会提示。缺日不代表停牌或零成交；
仅指定时段无记录不计为缺日。缺源文件或读取异常仍会报错，超过 256 个缺日请分段查询。

0.1.5 起，部分查询使用 Parquet 交付，可能提速并减少流量；小结果、部分 ETF 等仍可能使用 CSV.gz。
按实际交付的文件字节数扣量，不按本地导出大小计算，并非每笔查询都能节省流量。
`query()` 可直读 Parquet，保留列顺序、日期字符串、九位时间文本和可空 `UInt64` 编号。
`download()` 按需在本机分批转为压缩 CSV。转换中断时，保留缓存并用原参数重试即可。

两种方法共用缓存，历史区间命中不联网、不扣量。升级后可继续使用旧缓存和待确认文件。
默认缓存目录为 `~/.cache/dataflow-l2/`。

0.1.4 起自动跳过周末和 2007–2026 年已知的交易所休市日。`download_batch()` 按交易日、
证券顺序串行下载，返回 `(证券代码, 日期, 压缩文件路径或 None)` 列表。每笔未缓存下载单独计费。
遇错保留缓存，用原参数重跑，已完成的单日文件不重复下载。不要与重叠日期的整段查询混用。

```python
# 需要下载权限；调用即执行，可能扣量
from dataflow_l2 import Level2

client = Level2()
results = client.download_batch(["588080.SH", "600519.SH"], "2026-12-04", "2026-12-07", channel="quotes")
print(client.last_timings)  # 最后一笔下载的分段耗时（秒）
```

在 `download()` 或 `query()` 中传入 `refresh=True` 可单次刷新。也可用
`client.clear_cache(symbol="588080.SH")` 清理当前密钥和服务地址下该证券的全部历史明细缓存。
清理本身不扣量，返回立即删除的条数；旧版未标记的缓存下次访问时失效。
待确认文件会保留。主动刷新或清理后重新下载可能再次扣量。

0.1.3 起，沪市 ETF（51、56、58 开头）的纯数字、`.SH`、`.SZ` 在其他条件相同时共享缓存。
并发等待同一笔刷新时复用成功结果。若刷新遇到待确认的下载，SDK 先恢复确认并发出
`RuntimeWarning`，不会自动再查一次。升级不会自动重新下载历史文件。

`client.cache_hits` 仅在本实例中统计缓存命中。官网免费试读请求默认带 `client=sdk`，
不附带密钥或设备标识；可用 `Level2(sample_client=None)` 关闭该标记。
