# Catalog 与研究输入

从只读来源建立 Catalog Lock，准入后按实际消费时点读取数据。显式保存输入时，一并保留其物理布局和恢复身份。

## 导航

- [数据接入与字段口径](#catalog)
- [直接读取与输入归档](#direct-inputs)
- [Parquet 快照](#snapshot-layout)
- [股票原始分钟成交量](#equity_minute_raw_volume_pit)

[术语表](index.md#常用名称)。

<a id="catalog"></a>

## 基本数据接入：让框架认识你的行情

数据字段、单位、物理来源及可见性由 Catalog 声明。接入已有日线表后，用独立审批编译 Catalog Lock。

### 使用顺序

在已有只读数据源上依次查看表结构、声明字段与可见时间、核对审批材料、编译 Catalog Lock，再交给研究包准入。示例中的尖括号表示待替换值。[入门合成数据](getting-started.md#workspace-quickstart)可用于先练习流程。

研究包同次准入按数据库路径、来源名称和环境复用只读连接。各请求仍分别统计证券、日期、字段和过滤条件。遇到结构漂移或准入失败时关闭连接。

### 日线策略的完整行情与开盘价

股票 `cn_equity.daily_bar` 第3版提供未复权 OHLCV，high/low绑定真实物理列，完整日线保持 `available.daily.v1/next_session_open` 可见性。当天开盘价通过已有 `cn_equity.session_open_state` 的date/code/open投影按 `session_open` 单独取得。开盘请求不能把当天high/low/close/volume作为已知行情。

日线策略在同一个列式data bundle内显式声明 `bars_request_id` 和 `open_request_id`。两个请求的证券和日期范围必须一致，均采用raw口径。框架同时检查物理字段映射和批准Catalog的可见性规则。

自建股票或ETF来源可使用自己的dataset ID及source profile，仍须满足相同合同。股票价格精度为2位，ETF为3位，策略声明的资产类型须与证券及Catalog一致。

### 1. 先判断手上的数据能走哪条路

| 手上的数据 | 接入方式 | 还要准备什么 |
| --- | --- | --- |
| 已有 DuckDB 日频表 | 本页主教程：观察表结构 → 编写数据说明 → 确认 → 编译 | 字段含义、证券代码、时区、可见时间和修订方式 |
| 已有 Parquet 文件 | 可以观察结构。正式读取要符合已实现的数据绑定或输入归档格式 | 不能只把数据库路径换成文件路径就假定能运行 |
| 原始分钟 Parquet | 使用分钟数据及其来源声明 | 完成分钟边界、时区、稳定排序、历史市场规则。见[分钟规则](minute-rules-and-operators.md#minute_rule_provenance) |
| CSV、Excel、外部 API | 先在研究流程之外整理为受支持的数据源 | 类型、时间、重复记录与缺失值的处理说明。当前没有通用一键导入按钮 |

本页不采集行情，不创建或修改源数据表。若现有字段不够，先补齐来源事实，再单独安排数据整理。

### 2. 看懂最小的日频表

假设已有 DuckDB 表 `daily_prices`，含下列字段。这是一种可接入的表形状，不要求所有供应商使用同名字段。

| 字段 | 例子 | 含义 |
| --- | --- | --- |
| `session`，DATE | `2024-01-02` | 行情所属交易日 |
| `instrument`，VARCHAR | `SYN.A` | 证券唯一标识，例子使用虚构代码 |
| `close`，DOUBLE | `10.25` | 当日收盘价，单位为元。本例声明未复权 |
| `available_at`，TIMESTAMPTZ | `2024-01-02T15:10:00+08:00` | 这条记录何时真正可供研究使用。例值仅演示格式 |

`session` 和 `available_at` 不是一回事。1月2日收盘价，不能拿去决定1月2日上午的买入。`available_at` 应来自实际发布或采集记录，不能为了让检查通过而统一填写一个猜测时点。

这张表只够演示收盘价研究的数据接入。交易回测还可能需要开盘价、成交量、交易日历、停牌、涨跌停、费用、公司行动或期货合约规则。接入成功不代表已经具备完整回测数据。

本例按 `(session, instrument)` 唯一，4 列均非空，并且**不重放修订版本**。如果供应商会覆盖旧值，这种声明不能用来声称恢复当年的原始版本。需要版本与发布时间事实，或明确限制研究结论。

### 3. 只读查看表结构

在已安装 QuantWitness 的 PowerShell 中执行。将 `$db` 换成已有数据库，`$setup` 换成自己选定的仓库外目录。目录不存在才创建。

```powershell
$db = '<已有数据库的绝对路径>'
$setup = Join-Path (Get-Location).Path '../quantwitness-work/data-setup'
New-Item -ItemType Directory -Path $setup -Force | Out-Null
python -m research_pipeline catalog discover --source-kind duckdb --source $db --object daily_prices --profile source --environment prod --output "$setup/inventory.json" --json
if ($LASTEXITCODE -ne 0) { throw '读取表结构失败；先检查路径和表名' }
$inventory = Get-Content -LiteralPath "$setup/inventory.json" -Raw | ConvertFrom-Json
$inventory.columns | Format-Table
$inventory.schema_revision
```

`source` 是数据源的名字，`prod` 是环境名字。两者必须与后面的数据说明一致。这里的“prod”只是绑定名称，命令仍然只读。

结果里的 `columns` 告诉你实际列名、类型和是否允许空值。`schema_revision` 记录这次观察到的结构。**观察表结构不会自动判断价格单位、复权方式或历史可见性。**

### 4. 把字段和可见时间写成数据说明

将下面模板保存为 `$setup/catalog-definition.yaml`。按实际结构调整 `object_name`、`physical_column`、类型和空值约定，将 `expected_schema_revision` 的占位内容替换成上一步返回的值。其余名称是研究时使用的逻辑名称，可以与物理列名不同。

<details>
<summary>展开：一张日频收盘价表的完整 Catalog 模板</summary>

```yaml
bundle_version: catalog-bundle-v1
coverage_slots:
  - slot_id: my_daily_prices
    decision: approved
    target_ids: [my.daily_prices]
policies:
  - policy_id: my.daily.available.v1
    policy_type: availability
    rules:
      available_after: source_available_at
      available_time_field: fld_my_available_at
      missing_available_time: reject
      timezone: Asia/Shanghai
  - policy_id: my.daily.drift.v1
    policy_type: schema_drift
    rules: {schema_changed: reject, unknown: reject}
  - policy_id: my.daily.revision.v1
    policy_type: revision
    rules: {mode: none}
datasets:
  - dataset_id: my.daily_prices
    market: cn_stock
    instrument_type: equity
    frequency: daily
    object_name: daily_prices
    source_profile: source
    environment: prod
    expected_schema_revision: REPLACE_WITH_INVENTORY_SCHEMA_REVISION
    primary_key: [fld_my_session, fld_my_instrument]
    sort_order: [fld_my_session, fld_my_instrument]
    event_time_field: fld_my_session
    available_time_policy: my.daily.available.v1
    drift_policy_id: my.daily.drift.v1
    revision_policy_id: my.daily.revision.v1
    result_cardinality: one_or_more
    fields:
      - field_id: fld_my_session
        logical_name: my.daily.session
        physical_column: session
        data_type: date32
        semantic_type: date
        unit: day
        nullable: false
        availability_policy: my.daily.available.v1
        observation_model: market_event
        observation_keys: {event_time_field: fld_my_session, available_time_field: fld_my_available_at}
      - field_id: fld_my_instrument
        logical_name: my.daily.instrument
        physical_column: instrument
        data_type: string
        semantic_type: identifier
        unit: dimensionless
        nullable: false
        availability_policy: my.daily.available.v1
        observation_model: market_event
        observation_keys: {event_time_field: fld_my_session, available_time_field: fld_my_available_at}
      - field_id: fld_my_close
        logical_name: my.daily.close_raw
        physical_column: close
        data_type: float64
        semantic_type: price
        unit: CNY
        nullable: false
        availability_policy: my.daily.available.v1
        observation_model: market_event
        observation_keys: {event_time_field: fld_my_session, available_time_field: fld_my_available_at}
      - field_id: fld_my_available_at
        logical_name: my.daily.available_at
        physical_column: available_at
        data_type: timestamp
        semantic_type: datetime
        unit: microsecond
        nullable: false
        availability_policy: my.daily.available.v1
        observation_model: market_event
        observation_keys: {event_time_field: fld_my_session, available_time_field: fld_my_available_at}
```

</details>

`physical_column` 对应数据库列。`field_id` 和 `logical_name` 供研究声明引用。`rules: {mode: none}` 是本例的数据假设，不应照搬给存在历史修订的数据。

模板中的 `decision: approved` 只是声明内容。正式编译仍需要单独的确认文件。

### 5. 确认数据说明，再编译为 Catalog Lock

确认的对象是字段含义、价格单位、可见时间、修订约定和实际表结构。不是确认“策略会赚钱”，也不是批准写入数据库。

<details>
<summary>展开：生成独立确认文件</summary>

将这段代码保存为 `$setup/review_catalog.py`。核对过上面的说明后再执行。输入自己的署名，生成与该说明对应的确认文件。不要复制别人的确认文件去批准修改后的数据说明。

```python
import sys
from datetime import datetime, timezone
from pathlib import Path

import yaml
from research_pipeline.catalog import load_declarative_catalog

source, output = map(Path, sys.argv[1:3])
if output.exists():
    raise SystemExit("确认文件已存在，请先检查已有记录")
reviewer = input("已核对数据说明、可见时间和修订约定，请输入确认人署名：").strip()
if not reviewer:
    raise SystemExit("未填写确认人，不生成确认文件")
proposal = load_declarative_catalog((source,), allow_generated_approvals=True)
decisions = []
for item in proposal.decisions:
    decision = item.to_dict()
    decision["decided_by"] = reviewer
    decision["decided_at"] = datetime.now(timezone.utc).isoformat()
    decision["reason"] = "已核对本次字段、单位、数据时点、修订约定和物理结构"
    decisions.append(decision)
output.write_text(
    yaml.safe_dump({"approval_version": "catalog-approvals-v1", "decisions": decisions},
                   allow_unicode=True, sort_keys=False),
    encoding="utf-8",
)
print(output)
```

```powershell
python "$setup/review_catalog.py" "$setup/catalog-definition.yaml" "$setup/catalog-approvals.yaml"
if ($LASTEXITCODE -ne 0) { throw '未生成确认文件' }
```

</details>

```powershell
python -m research_pipeline catalog validate --definition "$setup/catalog-definition.yaml" --approvals "$setup/catalog-approvals.yaml" --json
if ($LASTEXITCODE -ne 0) { throw '数据说明不完整；先处理返回的问题' }
python -m research_pipeline catalog compile --definition "$setup/catalog-definition.yaml" --approvals "$setup/catalog-approvals.yaml" --output "$setup/catalog-lock" --json
if ($LASTEXITCODE -ne 0) { throw 'Catalog 编译失败' }
$lock = Join-Path $setup 'catalog-lock'
python -m research_pipeline catalog dataset search my.daily_prices --catalog-lock $lock --format json
python -m research_pipeline catalog field search my.daily.close_raw --catalog-lock $lock --format json
```

看到数据集和收盘价字段后，说明数据目录已经建立。这里没有复制行情。`catalog-lock` 保存的是说明与确认记录。日后修改说明，应重新确认并生成一个新目录，不直接编辑已编译的 Lock。

### 6. 交给研究包：这一步才检查实际输入能否使用

按[创建研究](getting-started.md)准备研究包，令它的数据请求引用 `my.daily_prices` 和本页的字段。现成合成示例引用自己的数据集与算法，不能只换一个数据库路径就当成真实研究。

```powershell
$package = Join-Path (Get-Location).Path '../quantwitness-work/my-research'
python -m research_pipeline package lint --package $package --catalog-lock $lock --json
if ($LASTEXITCODE -ne 0) { throw '研究包仍有未填写或不一致的声明' }
python -m research_pipeline package admit --package $package --catalog-lock $lock --data-db $db --output "$setup/plan" --json
if ($LASTEXITCODE -ne 0) { throw '未通过数据与时点准入；查看具体缺失项' }
```

`$package` 要指向已经填写完整的研究包，`plan` 输出目录应不存在。自定义算法按研究包要求另外提供 bundle。准入通过后，再按研究教程执行 `run → report`。

**常见卡点：** 表名不对就改绑定。类型或结构变化就重新观察和确认。可见时间没有证据就补来源。

缺历史市场规则就缩小研究范围或补齐规则。不要通过关闭检查把错误的数据变成“可用”。

### 接入边界与进阶参考

- 本例演示日频、单数据库、显式行可见时间。多个数据源、分钟归档、因子发布与下一交易日可见规则见下文和[数据读取](#data_plane)。
- Catalog 描述可见性，实际数据读取和算法消费者执行这些约定。不能仅靠填写 `available_at` 就宣称所有研究自动无前视。
- 工作目录含结构观察、说明、确认、Lock 和计划。不要把它们当作通用默认数据随源码分发。源数据库始终只读。

### 从发现结果交给准入

```powershell
python -m research_pipeline catalog dataset search <关键词> --catalog-lock <持久Catalog-Lock目录> --format json
```

QuantWitness 不附带任何供应商或个人数据库的默认 Catalog。使用者先通过
`catalog validate/compile --definition ... --approvals ...` 生成自己的持久 Catalog Lock。搜索、
lint 和 admit 都复用这一个显式目录。框架不会猜本机数据库或私有仓库位置。

`catalog discover/compile/docs` 的输出位置由调用方明确指定，不依赖源码所在的父仓库。`discover` 不允许覆盖输入数据源或写入源目录。`compile` 的 release 不能与声明、审批
输入重叠。

`docs` 不能写进不可变的 Catalog Lock。其他工作目录名称不影响输出权限。

机器结果的 `catalog_context.lock_reference` 是本次实际加载、可直接传给
`package lint/admit --catalog-lock` 的稳定目录。dataset 命中项的 `bindings` 逐项来自这份
Catalog Lock，包含当前 dataset/binding 版本、`source_profile`、`environment` 和
`object_name`。`catalog_context.source_profiles` 与 `next_commands` 说明每个 profile 应填入
哪一个显式只读路径，但不会猜测本机数据库位置。

field 搜索返回相同 Catalog 上下文，不在每个
field 上复制 binding。blocked dataset 的 `bindings` 为空，也不会生成 admit 建议命令。

### 财报口径体检

对已编译的 Catalog Lock 和相应 DuckDB 运行只读抽样检查。

```powershell
python -m research_pipeline catalog audit-finance --release '<Catalog Lock目录>' `
  --source '<DuckDB路径>' --profile source --environment prod --json
```

`--release` 支持同义别名 `--catalog-lock`，`--source` 支持同义别名 `--data-db`；使用 `--summary` 时，摘要字段包含 `audit_status`、`checked_dataset_count`、`skipped_dataset_count` 和 `warning_count`。

省略 `--dataset-id` 时，检查所有声明累计数值字段的数据集。可重复指定 `--dataset-id` 缩小范围。命令按证券代码排序，每表默认抽样前 100 只证券，取最新报告年度及之前 2 年的数据。可用 `--sample-instruments` 和 `--lookback-years` 调整。每表最多检查 3 个直接绑定的累计字段。有直接绑定的累计营收字段时，从这些字段中选取。否则从其他直接绑定的累计字段中选取。同一证券和报告期存在多条记录时，优先使用最新公告。

至少有 10 组可比公司年时，按字段类型判断 `12-31` 的值低于 `09-30` 的样本比例。营收字段用两期均为正值的样本，告警阈值为 15%。其他累计字段的告警阈值为 60%。达到对应阈值时，输出 `data.status=warn` 和样本示例，命令退出码仍为 `0`。查看 `data.checked_datasets` 和 `data.skipped_datasets` 可区分已检查、空表和未检查的数据集。纯年报或第四季度与第三季度数值恰好相等时，可能没有足够证据触发告警。可正可负的利润字段出现回落时，要结合供应商口径判断。本检查使用当前可见的库内修订，只用于定位数据源口径问题。

### 下游缓存使用 Catalog 子集哈希

```python
from research_pipeline.catalog import CompiledCatalog

catalog = CompiledCatalog.load("path/to/catalog-lock")
cache_key = catalog.subset_hash(
    ["cn_instrument.master", "cn_market.trading_sessions"],
    source_profile="source",
    environment="prod",
)
```

子集哈希包含选中数据集的声明、字段和匹配的物理绑定，以及直接引用的可见性、修订、物理绑定漂移策略和转换。可独立指定数据源或环境来收窄绑定。数据集传入顺序和重复项不影响结果。子集哈希适用于跟踪这些声明的缓存。实际数据版本、分钟范围策略等独立依赖仍需按各自的身份判断缓存能否复用。全局 `catalog_hash` 继续用于 Catalog Lock、正式准入和恢复身份。

### package admit 自动完成什么

1. 从 ResearchPackage 的 QueryIR 找到唯一 dataset/version。
2. 在显式只读数据源中解析唯一 source profile、environment 和 binding。
3. 观察当前物理 schema，生成 drift attestation。
4. 核对字段用途、as-of、可见性、修订和来源身份。
5. 编译 typed DAG、ResultSpec 和指标可达性。
6. 完成准入校验后原子发布不可变计划。
7. 核对数据库 size/mtime 前后不变。

正式因子数据在准入时取得短共享租约。系统按请求表的 `factor_storage_state` 反查当前 published publication。系统核对 validated 计算运行、不可变 Catalog 正文和配方关系表。

质量记录和数值异常记录也参与核对。系统把类型化发布事实写入已准入计划。因子发布和研究读取相互隔离，
框架不计算或发布具体因子。

`factor.custom.daily` 使用 `trade_date + stock_code + factor_id` 物理键和 `value` 数值列。只读准入仍须有当前 publication、修订及可见性规则。`available.daily.v1` 的
`next_session_open` 必须按真实交易日历计算。

混合可见时点的配方不能套用单一日频政策。具体因子定义、风险模型、publication 身份和项目验证结果均由项目侧声明及保存。

调用方不传内部 drift 文件，也不在研究图中手工填写 Catalog/PIT hash。

### PIT 最低要求

- 财报：报告期不等于可见时间，按公告日或明确 available_at 对齐。
- 成分、行业、ST、停牌、复权、市场规则：按历史快照或有效区间查询。
- 日期型 QueryIR `as_of` 按 `fixed_clock` 自身时区解释为该本地日的排他结束，即次日
  `00:00`。分钟型 `as_of` 是带时区的绝对时点。两者都不能晚于 `fixed_clock`。
- 日频数据声明 `available.daily.v1` 时，admit 必须确认规则内容为
  `available_after=next_session_open`，并把该业务语义写入已准入计划。日频消费者
  使用该计划和真实交易日历判断下一开盘可见时点。
- 分钟数据：盘中只使用当时已完成的 bar。
- 修订数据：只能选择 as-of 时点已经出现的版本。
- 标签：不能成为特征、信号、选模或交易输入的祖先。

日频合同在 package 编译、Catalog 准入和实际算子消费处闭合。列式数据平面不额外声称按
每一行日频数据做 PIT 过滤。当前计划合同是`admitted-query-plan-v6`，冻结快照布局及准入事实。

输入或合同变化后
从package重新admit。计划版本升级不改写已经提交的Result。

### 什么时候重新 compile Catalog

数据集、字段、policy、binding 或审批变化时，重新编译 Catalog。普通研究复用当前 Lock。每个研究仍在 admit 时对显式数据源观察漂移，因为物理数据可能变化。

### 失败动作

- dataset/field 不存在：修 Catalog 或缩小研究声明。
- binding 不唯一：明确 source profile，不猜默认源。
- schema 漂移：更新 Catalog 并重新审批，或修复数据源。不绕过。
- 可见性/修订证据缺失：保持 NOT_RUN。

<a id="direct-inputs"></a>

## 直接读取研究输入

在直接读取和显式保存普通查询输入之间选择。

### 使用顺序

普通数据请求默认交付准入计划、字段、日期、执行估算和来源修订。消费者按需读取只读 DuckDB 或已有 Parquet 归档。Result 保存实际来源类型。直接输入不预扫全部数据，交付的不是物理快照。精确的 `data.row_count` 来自物化，直接读取的实际行数见消费节点运行记录。

同一批普通请求可暂时共享同一物理数据库的只读实例，各请求单独核对来源和可见时点。因子请求只在自己的发布租约内打开因子库和别名。投影补齐质量检查所需的主键和事件时点，证券字段只在请求声明了证券轴时添加，交易日历仍执行日期、主键和预算检查。

单消费时点按时态事实、可见性、修订和生效区间选择记录，之后应用业务过滤及行数限制。来源复验与 Arrow 批流共用只读连接；准入预算不足以执行 SQL 时态窗口时，改用有界 Arrow 批选。Parquet 首次打开时核验分区内容，读取期间用同一清单与文件状态检查变化。

### 保存与恢复

`run`、`workspace run`、`workspace execute` 可显式传入 `--persist-inputs`，将普通查询输入保存为列式工件。不传该选项时使用直接来源。该选择随首次运行调用冻结，恢复保持原选择。

导入已发布的分钟金融快照时，保留来源计划、运行记录、快照及其实际输入凭证。导入节点按正式快照表核对实际生产祖先和对应请求，普通研究请求仍按本次运行的数据方式消费。操作见[已发布金融快照](lean-spot-and-futures.md#结果与金融计算)。

直接引用依赖原数据库或归档位置。执行和恢复检查来源修订。来源变化时须重新准入，不把新数据接入旧检查点。

移动或清理运行目录时同时保留引用的来源。报告直接读取正式 Result，无须重新读取行情。

正式 Result、模型、运行计划、必要诊断以及持久 holdout 账本继续保存。最终评价已经打开的区间保持已消费状态。

### 日线与一分钟

分钟准入通过`--minute-data-root`读取所选月文件的元数据，冻结路径、实际schema、来源修订及声明预算。运行节点共用该扫描计划，恢复核对原来源。QueryIR的半开结束时间与`as_of`共同决定有效范围，分区、会话及运行日期保持一致。职责和持仓依赖见[准入与执行边界](lean-spot-and-futures.md#admission-execution)。

公开研究周期为 `1d` 和 `1m`。分钟行情、特征和标签只接受 `interval_minutes=1`，不生成多分钟派生行情。日线直接查询日频源。

当 DuckDB 日线视图用 `CAST(to_timestamp(秒级时间戳列) AS DATE)` 生成日期，且日期列通过简单投影交付时，直接读取会增加原始时间戳的扫描范围。范围覆盖会话时区和时间戳舍入边界，原日期过滤继续精确裁剪。视图保留原字段、类型和数据合并逻辑，时点规则继续决定哪些日期可见。其他视图沿用常规查询。

一分钟直接读取原分钟月文件。月文件按证券、字段与请求时间裁剪，在内存中按交易日组织，同月后续交易日不重复扫描整月。读完的日期释放，跨月释放旧月。

日线行情在 Launcher 内按交易日读取已准入的只读 DuckDB 或现有 Parquet 工件。现货规则直接读取冻结规则 Parquet。期货从冻结规则或独立结算工件读入同一交易日的金融事件。内存额度覆盖逐日行情、金融事件与读取缓存。超过声明额度时失败，不写交换文件。读取统计保留月扫描次数、行组数和行数。

月缓存压缩重复证券代码，跨月释放旧月和空闲 Arrow 内存。行情逐批转换、逐批打包。日信号文件的结构与日期范围在本次执行中只准备一次。

实际交付仍按决策日和核心可见时间过滤。分项耗时见[LEAN 执行诊断](lean-spot-and-futures.md#lean-execution)。

预读只改变读取时机。策略行情窗口仍受模拟时钟与 Catalog 可见规则限制：一分钟在完成后可见。日线按 `next_session_open` 在下一交易日开盘可见。

撮合只能使用成交时已知的信息。规则、公司行动、信号和历史窗口继续按消费时点裁剪。

声明、执行模型及结果表见 [LEAN 执行](lean-spot-and-futures.md#lean-execution)。

### 期货分钟 Feature 与 Label 的日历

独立项目 Feature／Label 直接消费 `data.minute.scan` 时，使用自身节点显式声明的
`minute_scope`。普通 `data.minute.scan → research.bars.minute_resample → 项目分区消费者`
同样要求项目消费者自身声明与行情同源的 `minute_scope`，缺少或冲突时在准备阶段拒绝。项目算子的参数声明必须允许该 JSON 参数，节点再填写对应引用。

仅在节点
增加字段、而 bundle 未声明参数，会被参数校验拒绝。例如，算子薄声明的参数列表包含：

```yaml
parameters:
  - {name: causal_plan, value_type: json, required: true}
  - {name: minute_scope, value_type: json, required: true}
```

研究包中对应 Feature／Label 节点的参数使用本包实际生成的引用：

```yaml
parameters:
  minute_scope:
    contract_version: minute-scope-input-v1
    name: market
    calendar_hash: <本包冻结日历身份>
    rules_hash: <本包冻结规则身份>
  causal_plan:
    # sources与work_items沿用正式因果声明。
    ...
```

准备阶段按 `causal_plan.sources[].request_id` 绑定日历，检查请求证券、有效起止、夜盘及
历史可见版本。缺少自身声明或完整覆盖时拒绝。同一请求不能绑定不同 scope，不从策略
节点推断独立 Feature／Label 的来源。

当前 `minute-scan-plan-v2` 冻结 scope 小引用和准入来源时区，扫描 lineage 保留同一来源。持久计划加载及 Worker 同时核对扫描引用、节点冻结参数和实际日历内容。普通分区路径由
父进程从冻结环境交接来源根与引用，不把路径或大日历写入公用行情工件。

Worker 仅读取
scope 的证券、时段和政策列式文件，不解码规则表。同组分区共用已核对的日历。

raw 分钟 `dt` 是来源墙钟。会话解析按已准入来源时区定位，夜盘归属冻结日历声明的交易日，
不能把墙钟整数当作 UTC。项目日历使用其实际政策 ID，并在会话开盘及分钟时点允许的范围内
选择可见 revision。

未来才可见的版本不能提前生效。参考样本不作为默认日历。

旧扫描计划不跨当前合同恢复。历史研究工件保持只读，需要执行时按当前声明重新准入。

显式 `stateless_session` 的因果 Worker 在节点会话内复用归档来源的首次完整验证。复用仍绑定同一直接来源描述、原准入计划和实际归档引用。每次读取核对已绑定数据文件、
manifest 与提交标记的大小及修改时间，来源变化时拒绝继续。

窗口、投影、排序、质量检查
和实际交付时间轨迹仍逐批执行。验证会话不写入 checkpoint，也不跨节点或进程恢复。

归档有序扫描在同一验证生命周期内复用真实 Parquet footer。扫描按冻结过滤表达式裁剪不相交的文件和行组，再读取业务列。裁剪不依赖目录或文件名。

缺少统计的行组继续扫描，
命中行组保留原文件顺序和原过滤规则。footer索引复用前仍核对实际文件是否变化。

同一验证会话还复用已验Direct描述及其归档绑定。描述文件变化或准入计划内容变化时拒绝。
复用不改变全局计划身份算法，也不跨运行保存。普通直接读取在同一已解析对象内复用
归档计划核对结果，实际来源绑定仍在扫描前后检查。

#### 模型表逻辑验收复用

同一次串行运行内，模型消费者共用正式工件验证会话。首次消费仍完整核对表的逻辑记录身份。验收成功后，后续节点可在同一正式commit、真实目录、文件状态及表声明内复用结果，再按fold投影读取。

文件修改、替换或声明变化会拒绝复用。直接调用开发reader而没有正式工件绑定时仍完整验收。缓存不写入计划或checkpoint，也不跨运行复用。

`bounded_parallel` 的隔离节点不共享模型表逻辑验收缓存，包括 `workers=1`。每个计算进程保持首次完整逻辑验收，不通过跨进程代理传递新的缓存证明。节点退出后释放其工作集。串行主进程内的消费者仍可共享同一次运行已完成的逻辑验收。

<a id="data_plane"></a>

## 数据读取与输入归档

数据平面依据准入 QueryIR 执行只读投影、时间筛选和有界批流。

### 处理规则

显式保存输入时，数据节点在首个未命中 partial 的请求打开只读数据库，复用同路径连接并在退出时关闭。已物化快照的恢复不打开源库。仍复验来源修订，按请求检查范围、时态事实、质量和资源包络。因子发布租约见[正式因子库发布绑定](#正式因子库发布绑定)。

Parquet writer 直接消费有界 Arrow 分块，不额外合并整块数据。发布清单和物化返回值复用已经核对的逻辑快照计划身份，独立计划核对与内容校验继续执行。月份顺序、行组和缓冲的详细规则见[Parquet 快照布局](#snapshot-layout)。

### 公司行动批内时态读取

分钟复权快照按最多128只证券处理公司行动。每批只从当前已准入来源读取一次完整时态字段，在本次调用内保留有界Arrow历史。各公告可见时点继续调用同一TemporalSelectionPlan选择算法。

QueryIR谓词在版本选择后执行，稳定实体字段仍可提前裁剪。证券代码不属于稳定实体键时保留更宽的历史，代码过滤仍在原选择边界执行。源as_of截止、修订胜者、历史生效日变化和缺失历史检查保持原口径。

批内历史的Arrow缓冲合计禁止超过节点内存预算的四分之一。单次扫描仍受原批行数与字节上限限制。预算不足时拒绝该节点，不裁掉历史版本。

每批完成后释放历史，不跨节点、进程或run保存。正式Result与checkpoint仍按本次输入及实现身份恢复。

### 正式因子库发布绑定

当前准入计划使用`admitted-query-plan-v6`，同时冻结快照布局策略。因子源计划的`factor_publication`保存当前表实际引用的
publication、compute run、Catalog、实现记录、整表内容身份和覆盖日期。这些字段参与
`plan_hash`及后续DatasetArtifact身份。

只存在表或 Catalog 声明不足以准入。publication 必须为 `published`，计算运行必须为 `validated`。Catalog 快照正文须能复算到同一哈希。

请求日期必须落在当前 `factor_storage_state` 覆盖范围内。

`factor_compute_run.code_commit`只是重建启动时的Git基线，不单独代表实际计算实现。研究端读取运行 `staging_path` 下的 5 份发布审计 JSON。研究端用数据库已保存的 `manifest_hash` 复算审计链，再取得真实 `compute_code_hash`。

审计目录缺失、正文被改、实现摘要与来源/Catalog不
一致时均拒绝准入。不能用后来提交的SHA替换当时计算身份。

因子准入只短暂取得共享读租约。显式物化时，`data_plane.service` 持有完整租约。服务先复验发布身份，再执行只读 Arrow 查询。

提交前，服务复验来源与发布身份。服务完成不可变工件提交、引用验证和最终复验后，才释放租约。直接来源每次读取同样在完整共享租约内复验发布身份并读取，结束前再次复验。

研究端不导入因子 Publisher，也不写因子数据库。锁侧文件是发布协议的一部分。新物化使用含布局声明的 v6 计划，旧计划不能自动采用新布局，必须重新 admit 并建立新 run。

历史 Result 与已提交来源快照保持只读。

数据平面是研究主链唯一打开数据库的层。它只接受已经通过 Catalog/PIT 准入的 QueryIR，默认保存来源引用并按需读取有界 Arrow 批次。`run --persist-inputs` 显式保存普通查询结果时，才生成 Arrow/Parquet 输入快照。

### 输入

- 已准入 QueryIR
- Catalog Lock 与当前 binding
- 显式只读数据库
- 有界日期、字段、资产和排序
- 固定 as-of、clock 和资源预算

自由 SQL、动态模块和项目 runner 不属于输入合同。

### 输出

默认 `reference_dataset_plan()` 生成 DirectDatasetRef，保存已准入计划、来源位置、schema、来源修订和执行预算。读取和恢复复验同一来源，数据库保持只读，不允许临时落盘。已有归档默认引用原文件。

显式保存时，`materialize_dataset_plan()` 生成 DatasetArtifactRef。引用包含物理快照、manifest、schema、来源修订和分区。两类引用均通过 `research-data-bundle-v1` 和 ExternalArtifact 交给 Runtime，由数据平面 resolver 提供统一批读取接口。

日期范围统一使用 `DateRangeV1`。Runtime通过数据平面的列式引用读取数据，不自行查询研究数据库。

对于已物化的文件引用，Supervisor 首次完整验证后冻结 manifest 与文件列表。同一 run
的后续 resolver 和 iterator 只复用这份内存绑定，并继续执行列、分区、路径和时态选择约束。
独立调用数据平面验证器时仍逐次完整验证。新的 run 或新的 resume 进程不会继承该内存绑定。

同次目录遍历只解析一次根目录，复用已经核实的祖先路径。每个候选文件仍核对真实位置和类型，随后执行原有内容、schema 与文件集合检查。遍历结束不保存路径信任。小表文件布局与读取 batch 分开控制，具体上限和恢复规则见[快照布局](#snapshot-layout)。

同一 data 节点以单个 request 的直接来源引用或 DatasetArtifactRef 为最小恢复单位。每项提交后
只在 run 内记录 request id、当前 admitted plan hash、引用和只读数据库指纹。恢复时逐项复验，
不把整个 ResearchPackage 身份复制到每项，也不新增逐 request ExternalArtifact。最终正式
`research-data-bundle-v1` 的内容与一次性成功执行一致，下游不能读取该 partial index。

### 只读保证

- 连接使用只读模式。
- 运行前后核对数据库 size/mtime。
- 输出目录禁止与数据库、计划、package 或其他只读输入重叠。
- 查询必须有界，避免无意全表扫描和大内存物化。

### 时间保证

排序、窗口和过滤使用 Catalog 中的事件时间与可见时间语义。分钟 resample 只形成已完成 bar。财务或规则数据不以报告期、交易日标签替代公告/生效时间。

SQL 与逐决策工件先选择当时可见的最新修订。系统再判断修订的有效区间，并筛选业务条件。系统按 `QueryIR.sort` 排序后，执行 `QueryIR.limit`。

例如同一公告从盈利 10 修订为亏损 -10，
两版都已可见时，筛选正利润不会返回旧版。只在整个实体内恒定的键条件可提前下推。

新版已经关闭的有效区间不会回退到旧版继续生效。业务过滤不能掩盖最新修订冲突或有效区间重叠。过滤和排序使用的隐藏字段保留到选择完成，
返回结果仍只含请求的公开列。

逐决策来源物化保留请求证券和业务日期范围内的完整版本事实。不按 QueryIR `as_of` 删除晚修订版本，也不提前套用结果 `limit`。晚修订版本用于检测公司行动缺史。实际金融值仍按消费时点和请求截止时点选择，禁止读取未来值。

原始事实流仍受 `max_rows/max_bytes` 约束。消费时跨批次、跨文件完成实体选择，
利用已准入的主键升序前缀和组内查询排序保持稳定结果。

### 期货日频与结算可见性

期货日频来源须使用当前会话可见性政策。
旧 `session_close/completed_session_close` 政策拒绝准入。
准入必须显式绑定本次项目的完整冻结日历。
日期字段不能直接作为数据可见时刻。

当前政策包含 3 项：

| 政策 | 可见时间 |
| --- | --- |
| `available.futures.open.v1` | 所属交易日首个可交易时段开盘 |
| `available.futures.daily.next-session.v1` | 当日 17:00 与会话结束之后的下一实际会话开盘 |
| `available.futures.settlement.next-session.v1` | 当日 17:00 与会话结束之后的下一实际会话开盘 |

后 2 项使用 `next_session_open_after_1700` 假设。
时区为 `Asia/Shanghai`。
夜盘、节假日和下一会话均来自冻结日历。
系统不回退到自然日或固定 `15:00`。

准入按真实合约、有界日期和历史可见版本生成逐日事实。
计划保存日历正文及其身份、政策版本、覆盖日期和实际可见时点。
SQL 与逐决策消费者使用同一份计划事实。
缺合约、日期、日历或 Catalog 政策不一致时，准入拒绝。

执行覆盖由本次合约、日期和完整日历决定。
当前路径不读取独立的期货收盘参考 JSON。
日历或来源绑定变化后，重新准入并创建新运行。
历史发布材料、Result 和实际依赖继续保留。

### Provider 资源包络

- `QueryIR.budget.max_rows/max_bytes` 约束 provider 输出。逐决策模式下包含保留的全部版本事实，不能反推 DuckDB、Arrow 或 Python 的总 RSS。
- admit 从真实数据节点 `ResourceBudget` 编译 provider 分配：DuckDB memory、单批 batch/writer 开销、进程余量、CPU 和 temp。当前进程余量为 `max(96 MiB, memory/8)`。这是代表查询校准后的分配策略，不是逐 allocator 的伪精确计数。
- 当前正式支持包络要求数据节点至少批准 256 MiB。低于下限会在对象统计或 provider 打开前拒绝。变长列没有 Catalog 上界、不支持的 VIEW/SQL 形状或窗口工作集无法落入 memory/temp 时也会在扫描前拒绝。
- 对“单个 JSON 字符串数组 + 有限分类关系”的受支持 VIEW。admit 会从只读对象定义冻结原始表、日期列、JSON 列、输出列和本次分类值。DuckDB provider 按该证据使用 `UNNEST(from_json(...))` 的投影展开，避免执行 `json_each` 横向连接产生与正式输出无关的巨大中间结果。无法完整识别的形状仍在准入阶段拒绝，不猜测改写。
- DuckDB 与 Parquet provider 都按批准分配设置 DuckDB memory/temp、Arrow batch 和 CPU，不会为通过而缩短日期、删列、抽样或改变研究输入。Runtime 在本次运行的 checkpoint 事件中记录进程树 RSS 和临时空间峰值。
- 贴身回归为定宽 20 万行、256 字节变长字符串 16 万行、排序/窗口 30 万行。每类由 pytest 启动全新进程，走真实临时 DuckDB/Parquet/Arrow，并同时观察子进程及后代 RSS、Arrow 读取量、进程 I/O 与 temp/spill。
- 逐决策事实查询没有 SQL `LIMIT`，排序预算按完整来源上界计算。即使只有可见性过滤、没有修订窗口也一样。降低最终结果 `limit` 不会降低该预算。超出 memory/temp 时在 provider 数据扫描前拒绝。后置业务字符串条件不能替代来源版本字符串长度上界。
- `VerifiedDataset` 的普通、逐决策和原始事实扫描均关闭线程并行、批次预读与 Parquet 整段预缓冲，fragment 预读限制为 1。每批继续检查批准的行数和字节上限。消费者暂停迭代时，不为整个多文件来源提前排队读取。
- `VerifiedDataset.parquet_uncompressed_bytes()` 只读取已验证当前绑定的 Parquet footer，为确需完整 pandas 矩阵的消费者提供数据页前下界。它只负责明显超界早拒绝，实际批次和 pandas 保留量仍由 `PandasFrameBudget` 逐步记账。

### 失败动作

schema、来源、PIT 或路径身份失败时停止生成工件并返回到 package admit。已有旧工件不能靠改 manifest 重新获得资格。

### 物化身份与重用边界

普通数据 provider/compiler 使用 v2，分钟数据使用 v3。这些版本进入逻辑快照身份。旧实现若已在源筛选阶段丢弃修订事实，不能通过新读取器恢复缺失版本，必须重新物化。

旧 request partial 不作为当前执行的复用证据。正式节点仍按实现身份、计划和输入闭包判断是否可复用，不修改既有 Result。

普通 as-of 与逐决策查询的扫描内存都按 `required_scan_fields` 计量，包括选择版本、判断区间和业务筛选所需的隐藏列。输出列更少不会降低这些扫描成本。

### 封存输入

`package admit`、`run`、`workspace run/execute` 支持 `--input-snapshot-manifest`，与
`--data-db/--source-db` 互斥。归档清单按 request_id 引用原 AdmittedQueryPlan、已提交的
DatasetArtifactRef 或 raw 分钟 PartitionedDatasetRef、明确允许根以及当前批准的 binding_id。
研报正文的 `--source-archive-root` 与行情归档是不同输入。

清单格式为 `archived-input-manifest-v1`，路径相对于清单文件解析，准入时转为绝对路径并内联原计划：

```json
{
  "contract_version": "archived-input-manifest-v1",
  "requests": {
    "daily_bar": {
      "kind": "dataset",
      "original_plan": "source-plan/queries/daily_bar.json",
      "root": "source-artifacts/data",
      "reference": {"...": "完整 DatasetArtifactRef 内容"},
      "binding_id": "approved_archive_daily"
    }
  }
}
```

`reference` 必须是原工件完整引用对象。示例省略其字段。raw 分钟使用 `kind=minute`，
`reference` 为完整 PartitionedDatasetRef，`root` 为明确分钟根。清单本身不批准物理绑定。

归档来源只支持逻辑查询等同重用，不能扩大列、证券或日期。当前 Catalog 必须为快照真实字段
声明独立物理绑定并完成审批。投影快照不能证明原数据库整表 schema。来源原有可见性、修订
政策和 claim 上限继续适用，不因离线文件存在而获得新的 PIT 保证。

归档准入在有界投影中同时检查全局键顺序和字符串宽度。已按主键及版本字段严格递增的来源逐批重放，
不预留全量排序工作集。无序来源继续在批准内存内排序，超预算拒绝。

发布门禁仍检查每批顺序、唯一性和 PIT。逐决策时态快照保留全部已封存版本及隐藏可见性字段，按主键和版本顺序重新发布。原计划与新准入的时态选择合同必须一致。

业务读取仍通过逐决策接口绑定观察时间，不能直接读取未来版本。分钟沿用现有文件引用扫描，并与冻结清单的文件、范围和股票池核对。该分支不连接 DuckDB
或 SQLite，结果报告 `input_source=archived_snapshot`、`database_opened=false`，不报告
未经执行的 `database_unchanged`。

清单内容冻结进正式计划。恢复使用同一来源，清单变化须重新准入。

归档物化失败保留 request 级诊断，包括本次请求、已打开状态、批准预算和已完成请求列表。
原恢复入口复验并复用已提交快照，失败请求按原冻结来源继续。不创建另一份恢复索引。

快照的月份分组和事件时间边界使用Arrow列运算。单月输入直接复用原数据块，多月按原行序分组。月份布局、行组、来源版本及逐行可见时间门禁保持不变。

发布质量门禁在会话初始化时保存固定的schema、证券集合、完整主键和时间范围。批内PIT、证券范围和主键顺序使用Arrow列运算，Python只读取批次边界及错误位置。分钟仍限定在半开时间范围内且不晚于as-of。

时态来源检查完整版本顺序。跨批重复与乱序、空值排末、最早失败行和同行PIT优先的返回错误顺序保持不变。

批次保活按物理源库路径去重。包含因子发布输入的源库及其别名不参与批次保活。所有连接继续限定在单请求因子读取租约内。

<a id="snapshot-layout"></a>

## Parquet 快照布局

Parquet 快照以计划冻结布局，按月份或主键流保存。

### 使用顺序

在准入阶段冻结布局策略，通过正式输入保存入口生成文件清单和分区。消费者按已声明的排序合同读取，恢复核对原计划、实现和文件身份。

`adaptive-bounded-v1` 分别限制输入 batch、待写布局缓冲和文件内行组。

### 默认策略

| 参数 | 默认值 | 含义 |
| --- | ---: | --- |
| `small_table_max_rows` | 65,536 | 小表累计行数上限 |
| `max_buffer_bytes` | 8 MiB | 待写 Arrow 数据的字节上限 |
| `row_group_size` | 65,536 | 单次行组累计行数上限 |
| `target_file_rows` | 262,144 | 单文件累计行数上限 |
| `target_file_bytes` | 32 MiB | 单文件累计未压缩 Arrow 数据上限 |
| `compression` | `zstd` | Parquet 压缩 |

小表同时满足行数和字节上限时，输出 `small/part-000000000000.parquet`。超过任意上限后，普通大表按 `row_group_size` 与 `max_buffer_bytes` 累积有界块，并按 `year=YYYY/month=MM` 分区。日期升序领先的请求直接写出。

证券等其他主键领先、月份会反复出现的请求。先把有界 Arrow IPC 块追加到临时月份文件，再逐月编码 Parquet。同月内保持来源输入顺序，文件数由各月总行数和字节上限决定，不随输入块数增长。

最多同时打开一个 Parquet writer，不为所有月份同时保留编码器或内存缓冲。月份暂存使用系统临时目录，支持通过 `TEMP`、`TMP` 设置位置。暂存容量约为投影 Arrow 数据及 IPC 元数据大小。需要计入调用方的临时目录磁盘预算，完成及异常退出时清理。

文件字节上限度量未压缩 Arrow 数据，不能据此推断压缩文件长度。当前 writer 版本为 `pyarrow-parquet-v3`。

空表仍受 `result_cardinality` 约束。允许空结果时发布保留 schema 的单个空文件。默认拒绝。单行 Arrow 数据超过缓冲字节上限时直接拒绝，不临时放宽上限。

### 扫描顺序与时态事实

带时区时间戳按来源本地日期检查范围并划分月份，支持地区时区和固定偏移，例如 `+08:00`。月份计算不改变原列的时区、瞬时值和行顺序。

普通快照保持原月份布局的扫描顺序：先按年月排列，同月内保留来源输入顺序。小表在有界缓冲内合并月份，跨输入 batch 的划分不改变该顺序。对日期领先的主键，该顺序与准入主键顺序一致。

证券领先的主键可能跨多个月份，月份扫描顺序不等于完整 QueryIR 排序。`ArtifactResolver.iter_batches` 提供分片扫描、投影与过滤，不承诺 QueryIR 的全局排序。

归档物化也会在已有预算内按主键排序。其他消费者需要全局顺序时应使用其既有的明确排序合同，不能推断目录扫描已经有序。

`temporal_source` 始终写入连续编号的 `primary-key-stream`，不按月份重排，不选择或合并版本。隐藏的可见时间、修订字段及所有版本保留。`iter_batches_at` 仍在真实消费者时点做可见性与版本选择。

### 冻结与恢复身份

`AdmittedQueryPlan` v6 的 `snapshot_layout` 保存完整策略，包括策略 ID、writer 版本、压缩、分区语义、行组和所有行数/字节门槛。它进入 plan hash。逻辑快照绑定 plan hash。

物理 manifest 再绑定实际文件及同一策略。`snapshots` 与 `snapshot_layout` 同时进入数据物化算子及 Runtime adapter 的显式源码闭包，布局实现变化会改变 checkpoint 实现身份。直接传入与计划不一致的策略会在创建 staging 前拒绝。

当前物化要求计划包含冻结的 `snapshot_layout`，不能由调用方临时替换布局。缺少布局声明的计划须重新准入后使用。恢复仍核对当前计划、实现与正式工件身份。

旧 writer 版本的计划需要重新准入。已保存结果和输入文件不改写。

### 内存边界与取舍

待写缓冲既限制行数，也限制 Arrow 字节，并复制输入 slice，避免仅保留少量行却间接持有整个来源 batch。待写 RecordBatch 片段累计至 64 个时在同一缓冲内合并，限制极小输入 batch 引起的元数据对象堆积。`combine_chunks`、月份重排和小表切换到大表时存在有界副本共存，不能把 `pending.nbytes` 当作进程峰值。

provider 分配在输出 batch 之外预留三份 `max_buffer_bytes`，默认 24 MiB，用于布局复制、合并和交接工作集。普通大表不同时积压下一块。月份归并也只读取一个有界IPC块。

块数据、月份 take 副本和 writer 输入最多三份数据共存。块合并期间的输入片段与合并结果也在该预留内。当前输入 batch、Parquet 编码工作区、Python 日期和索引对象、schema、文件元数据及解释器仍由 provider 与进程余量覆盖。实际进程树资源治理继续生效。

该预留不等于精确 RSS 上限，也不自动扩大已批准资源。

小表单行组减少文件打开和元数据工作，同时会扩大单月过滤的候选解码行数。这项取舍受小表门槛限制。大表保留月份分区与统计量裁剪。

性能比较必须同时列出全量读取、日期筛选、发布耗时及缓冲/进程内存。局部吞吐不能代表完整研究链耗时。

<a id="equity_minute_raw_volume_pit"></a>

## 股票分钟 raw 成交量与 PIT 准入

理解股票原始分钟数据能支持哪些研究。

### 开始前

- 输入：当前股票分钟来源、实际结构和有界请求。
- 输出：来源身份、完成分钟准入和声明限制。
- 命令中的尖括号内容是待替换参数。

### 使用顺序

1. 使用当前股票分钟数据集。
2. 保持价格和成交量的 raw 口径。
3. 声明带时区的有界请求。
4. 通过 Catalog 和完成分钟准入。
5. 记录当前快照研究的结论限制。

当前发布合同已经与本地物理事实对齐：

- `cn_equity.minute_bar@3` 唯一绑定 `min1_stock`。
- 来源语义是 `raw + collected + pit_allowed`，不再提供旧的重建数据集。
- 价格和成交量字段只允许 raw 口径。
- `available.minute.completed_bar.v1` 只允许已经完成的 bar 进入正式研究。

`package admit` 不要求调用方提供供应商历史版本清单。该类清单无法恢复仓库没有保存的旧版本，也不能证明供应商从未修订。准入检查当前 Catalog binding、实际 schema 和带时区的有界 QueryIR。`as_of` 必须不早于 bar 完成时点。输入还必须满足稳定主键排序和 `raw + collected + pit_allowed` 语义。

Runtime 继续记录本次实际读取的来源 revision 和内容身份。其用途是判断能否恢复旧 checkpoint、比较两次结果和解释输入变化。它不能反推出供应商在历史当天保存的版本。

### 结论上限

股票 raw 分钟可以支持“基于当前保存供应商快照的历史研究观察”。不能声称精确重放供应商历史当天版本。若某个研究必须精确重放，研究项目需要在运行前保存版本化查询切片或来源快照。如果过去未保存版本，精确重放缺少依据。禁止倒填 `available_at`。

raw bar 的准入不放宽其他 PIT 输入：

- 前复权、后复权仍需要决策时点可见的因子快照。
- 成分、ST、上市状态、行业、市值、停牌和市场规则仍需要历史快照或有效区间。
- `AUDIT` 只允许用于观察，例如扫描、对账和重采样，不能流入 Feature、Label、Signal、Statistics 或交易仿真。
- 正式消费读取已发布的 Result。可见时间和交易规则由实际生产入口执行。

### 与采集审计的分工

采集侧的 raw/pre/post 远端抽样、marker 和分钟文件对账用于发现采集或复权口径差异。它们不会自动修改 DuckDB、Parquet 或 Catalog，也不作为每次研究的硬门禁。抽样失败应回到采集任务调查数据内容。

Catalog/schema/completed-bar 失败则回到 ResearchPackage 准入修正合同。两类问题的消费者和处理动作不同，不能用一次远端抽样代替研究准入。也不能用 Catalog 通过证明供应商绝对正确。
