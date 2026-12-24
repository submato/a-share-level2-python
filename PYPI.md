# A 股历史 Level2 Python SDK

按个股、日期和时段查询逐笔成交、逐笔委托和十档行情，不推送盘中行情。
[在线查询和流量计费说明](https://level2.dataflowserver.org/products/level2/api/?utm_source=pypi&utm_medium=package&utm_campaign=level2_2026_q4&utm_content=a-share-level2-python)
· [完整文档与示例](https://github.com/submato/a-share-level2-python#readme)

旧版收费查询接口已停用，请用 `python -m pip install -U "dataflow-l2[pandas]>=0.1.5"` 升级并重启 Python 进程或 Notebook 内核。无需修改业务代码或 API Key。
需要 Python 3.11+，基础安装包含 `pyarrow>=18`。可免密试读贵州茅台的固定样例：

```python
from dataflow_l2 import Level2

client = Level2()
print(client.sample(days=1))
print(client.sample_trades()[:3])
```

完整历史明细需要流量包和本机环境变量 `LEVEL2_API_KEY`。安装 `dataflow-l2[paid]` 后可用
`download()` 下载 `.csv.gz`，或安装 `dataflow-l2[pandas]` 后用 `query()` 读取 DataFrame。

0.1.5 起，部分查询使用 Parquet 交付，可能提速并减少流量；小结果、部分 ETF 等仍可能使用 CSV.gz。
按实际交付的文件字节数扣量，不按本地导出大小计算，并非每笔查询都能节省流量。
`query()` 可直读 Parquet，保留列顺序、日期字符串、九位时间文本和可空 `UInt64` 编号。
`download()` 按需在本机分批转为压缩 CSV。转换中断时，保留缓存并用原参数重试即可。

两种方法共用缓存，命中不联网、不扣量。升级后可继续使用旧缓存和待确认文件。
默认缓存目录为 `~/.cache/dataflow-l2/`。

0.1.4 起自动跳过周末和 2007–2026 年已知的交易所休市日。`download_batch()` 按交易日、
证券顺序串行下载，返回 `(证券代码, 日期, 压缩文件路径或 None)` 列表。每笔未缓存下载单独计费。
遇错保留缓存，用原参数重跑，已完成的单日文件不重复下载。不要与重叠日期的整段查询混用。

```python
# 需要下载权限；调用即执行，可能扣量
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
