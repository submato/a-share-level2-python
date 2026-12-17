# A 股 Level2 Python SDK

用 `dataflow_l2.Level2` 读取免费成交样例，或按证券、日期、时段和字段下载历史逐笔成交、逐笔委托、十档行情快照。不是盘中实时推送。

[查看数据说明、覆盖范围和计费规则](https://level2.dataflowserver.org/products/level2/api/?utm_source=github&utm_medium=repository&utm_campaign=level2_2026_q4&utm_content=a-share-level2-python)

## 安装

Python 3.11+。在独立虚拟环境中从 GitHub 安装：

```sh
python -m pip install 'dataflow-l2 @ git+https://github.com/submato/a-share-level2-python.git'
```

只读免费样例不需要第三方运行依赖。需要付费下载时把上面的 `dataflow-l2` 换成 `dataflow-l2[paid]`（cryptography）；要返回 DataFrame 则换成 `dataflow-l2[pandas]`（包含 cryptography 和 pandas）。发布到 PyPI 后可改用 `python -m pip install 'dataflow-l2[pandas]'`。

需要给 AI 客户端接入 stdio 工具时，可一次安装 [MCP 服务](https://github.com/submato/a-share-level2-mcp) 和 SDK：

```sh
python -m pip install \
  'dataflow-l2[paid] @ git+https://github.com/submato/a-share-level2-python.git' \
  'dataflow-l2-mcp @ git+https://github.com/submato/a-share-level2-mcp.git'
```

## 免费试读，无需密钥

```python
from dataflow_l2 import Level2

client = Level2()
print(client.sample(days=1))
rows = client.sample_trades()
print(len(rows), rows[:2])
```

- `sample(days)` 返回 `600519.SH` 在 2025 年的固定汇总字典，可选 `1、5、23、243` 个交易日。不是指定日期的查询。
- `sample_trades()` 读取[真实逐笔成交 CSV](https://level2.dataflowserver.org/products/level2/api/sample/trades.csv)，返回 100 个字典，不含表头。各列保留字符串，避免丢失前导零或大整数精度。接口不可用时抛出网络异常（如 HTTP 404）；格式或行数不符抛出 `ValueError`，不会替换为模拟数据或切换到收费接口。

## 历史明细：可能扣流量

样本日期为 2025-12-31，`price` 除以 10000 得到元，`time` 格式为 HHMMSSmmm。代码采用 MIT 许可，行情数据不在此许可范围内。可用独立示例练习[十档回放](https://github.com/submato/a-share-order-book)、[逐笔回测](https://github.com/submato/a-share-tick-backtest)和[大单统计](https://github.com/submato/a-share-capital-flow)。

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

`channel` 可选 `trades`、`orders`、`quotes`。字段、日期可用性以服务端为准。`fields` 和起止时间可省略；缩小**查询条件**可以减少下载量，`head()` 只影响本地展示。大区间建议按月使用 `download()`。

默认缓存位于 `~/.cache/dataflow-l2/`，可用 `Level2(cache_dir="...")` 指定私有目录。付费缓存按密钥、服务地址和完整请求隔离，包含空结果；确认提交后存储的是可直接读取的压缩明细，请妥善保管。删除缓存、变更密钥或参数可能导致重新计费。下载收到加密结果后才确认；确认中断时，保留 `.pending` 并用原参数和原缓存重试。`Level2Error.status == 410` 表示预留已过期，再次调用可能重新查询。不要无限自动重试。

## 本地测试与打包

在本仓库根目录运行，离线测试模拟所有数据请求：

```sh
uv venv --python 3.12
uv build --out-dir dist
uv pip install dist/*.whl 'cryptography>=42' 'pandas>=2'
.venv/bin/python -m unittest discover -s tests -v
```

发布维护者：在 PyPI 为 `dataflow-l2` 配置 GitHub Trusted Publisher（`submato/a-share-level2-python`，工作流 `publish.yml`，环境 `pypi`），在 GitHub 为环境设置审批人。更新版本并审核默认分支后，手动运行发布工作流。构建和上传分属不同任务，不使用长期令牌。
