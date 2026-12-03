# 开始研究

从合成换手率示例开始，再创建自己的研究包、接入真实数据并安排开发评价。


- [换手率教程](#workspace-quickstart)
- [创建研究](#getting-started)
- [Workspace 模板与接续](#workspace-continuation)
- [AI 研究](#ai_workflow)

<a id="workspace-quickstart"></a>

## 第一项研究：换手率因子

使用虚构证券和合成数据运行第一项研究。所需输入随示例生成。

### 研究要回答什么

换手率表示一段时间内股票交易的活跃程度。本例检验：过去换手率较低的股票，之后收益是否更高。

研究方法参考华泰证券的换手率类因子报告。本教程保留“历史窗口、排序分组、未来评价”的结构。它是教学实验，不是原文12个因子的完整复现。

| 名称 | 本例的含义 |
| --- | --- |
| 因子 | 用于给证券排序的数字 |
| 观察窗口 | 计算平均换手率的过去交易日 |
| 信号 | 按平均换手率从低到高形成的排序 |
| 分组 | 将证券分为5组 |
| 标签 | 信号形成之后的收益，用于评价 |
| 研究包ResearchPackage | 数据、算法、时点和输出的声明 |
| 扩展包bundle | 封存的项目算法及其依赖 |
| 结果包Result | 正式结果表、指标和来源引用 |

### 准备环境

需要Python 3.10或更新版本。需要同一版本的完整源码。

示例命令使用PowerShell。命令从公开仓库根目录执行。

1. 获取源码。

```powershell
git clone https://github.com/ljjtim/QuantWitness.git
cd QuantWitness
```

2. 创建隔离环境。

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

Linux或macOS改用 `source .venv/bin/activate`。

3. 安装框架和示例依赖。

```powershell
python -m pip install --upgrade pip
python -m pip install ".[dev]" "pyarrow==21.0.0"
```

4. 检查命令入口。

```powershell
& python -m research_pipeline --help
```

如果终端找不到模块，确认已激活上一步的环境。

### 运行研究

输出目录必须尚不存在。示例只向这个目录写运行文件。

1. 指定输出目录。

```powershell
$work = Join-Path (Get-Location).Path '../quantwitness-work/turnover-first'
```

2. 执行示例。

```powershell
python examples/turnover_factor/run.py --output $work
if ($LASTEXITCODE -ne 0) { throw '研究未完成，查看终端错误' }
```

脚本依次生成合成输入、构建项目扩展、声明研究包。框架检查来源与时点后，执行算法并发布Result。

3. 打开研究报告。

```powershell
Get-Content -LiteralPath (Join-Path $work 'report.md')
```

4. 查看结果入口。

```powershell
Get-Content -LiteralPath (Join-Path $work 'receipt.json')
```

收据记录正式结果位置。不要把终端进度或临时表当作最终结果。

### 怎样读结果

先确认程序退出码为0。再确认收据包含正式Result的位置。

正式 `observations` 表按因子值从低到高分为 5 组。
第 1 组为低换手率，第 5 组为高换手率。
Markdown 报告展示指标摘要，不逐行展示分组成员。

本例有 20 只证券和 9 个合成交易日。
窗口使用观察日之前的 3 个交易日，不包含观察日。
正式 Result 保存 120 行分组观察。
最后 20 行的未来标签为空，分组仍保留。

正式指标使用 5 个合格观察日。
指标为低组减高组收益差的算术均值：`0.016`。
单位是小数收益，对应 1.6 个百分点。
本例使用等权分组，指标直接取两组收益差的均值，未作年化，也未经过交易账户撮合。

若要查看分组成员，读取正式 `observations` 表。
在示例输出后，用同一环境运行：

```powershell
$env:TURNOVER_RESULT_RECEIPT = Join-Path $work 'receipt.json'
@'
import json
import os
from pathlib import Path
from research_pipeline.results import load_result_context

receipt = json.loads(Path(os.environ['TURNOVER_RESULT_RECEIPT']).read_text(encoding='utf-8'))
context = load_result_context(
    receipt['result_directory'], result_store=receipt['result_store'],
    additional_table_ids=('observations',),
)
for batch in context.snapshot.iter_table_batches(
    'project.turnover_factor.observations.v1', batch_size=20,
):
    print(batch.to_pydict())
    break
'@ | python -
```

命令只读取正式 Result 的首批 20 行。
观察列为 `session`、`code`、`mean_turnover`、`group` 和 `forward_return`。

该数值用于核对合成数据下的分组计算。真实市场效果须另用历史样本和适用的费用与账本验证。

### 文件为什么要分开

| 文件或目录 | 用途 | 是否保留 |
| --- | --- | --- |
| `package/` | 本次研究的完整声明 | 保留 |
| `bundle/` | 已封存算法 | 保留 |
| `catalog/` | 数据字段、来源与时点规则 | 保留 |
| `inputs/` | 本次输入归档 | 保留 |
| `plan/` | 已准入计划 | 保留 |
| `run/` | 事件与检查点 | 需要恢复时保留 |
| `results/` | 正式结果 | 保留 |
| `receipt.json` | 结果位置 | 保留 |
| `report.md` | 可阅读的报告 | 保留 |

具体输出以[示例说明](../examples/turnover_factor/README.md)为准。Result可能引用目录外的输入，迁移时一并携带。

### 怎样接入真实数据

真实研究需要自己的合法数据源。框架不附带个人行情库或付费数据。

1. 确认换手率的单位和分母。
2. 声明行情、换手率与可见时间。
3. 按历史日期确定证券资格。
4. 保留完整观察窗口。
5. 把未来收益单独作为标签。
6. 声明分组、权重和费用。
7. 用小样本核对计算。
8. 使用新研究目录运行完整样本。

原报告的完整研究还涉及行业与市值中性化。它包含月度回归、IC和多种分层组合。真实复现还需核对原文样本、复权和上市历史。

信息系数（IC）度量因子排序与未来收益的关系。IC不是组合收益，也不包括交易费用。

详细操作见[创建研究](#getting-started)和[数据接入](catalog-and-inputs.md#catalog)。项目公式放在扩展源码。

### 常见错误

| 现象 | 原因或处理 |
| --- | --- |
| 输出目录已存在 | 使用新的目录，避免覆盖结果 |
| 找不到示例脚本 | 获取完整源码，安装包不包含示例目录 |
| 模块导入失败 | 激活环境，重新核对安装命令 |
| 来源或时点检查失败 | 核对Catalog声明与输入，不删除检查 |
| 资源不足 | 查看节点请求和运行总容量 |
| 运行中断 | 用`inspect`查看原运行，再按返回建议恢复 |

```powershell
python -m research_pipeline inspect --run-root "$work/run" --json
```

修改输入、算法或配置后，创建新的准入计划。只重建报告时，直接读取已有Result。

### 接下来学什么

- [研究包](research-package-and-cli.md#research_package)：理解声明文件。
- [项目扩展](../EXTENSIONS.md)：添加自己的公式。
- [模型研究](qlib-modeling.md#walk_forward_model)：训练并评价模型。
- [LEAN教程](../examples/lean_quickstart/README.md)：处理订单与账户。
- [AI研究](../integrations/rdagent/README.md)：自动提出开发候选。

<a id="getting-started"></a>

## 创建自己的研究

完成[换手率入门](#workspace-quickstart)后，准备研究问题、数据来源、计算方法和评价方法。来源须说明可见时间，算法须有独立数值检查。

### 前置条件

[换手率入门](#workspace-quickstart)提供完整声明和算法。
按[源码获取步骤](../README.md)取得同版示例。
Python安装包不包含示例目录。

现成示例可以直接复制到研究目录。自建项目先生成草稿，再按[创建当前 ResearchPackage](#3-创建当前-researchpackage)补齐声明。

### Windows 当前会话使用 UTF-8

机器 JSON 始终按 UTF-8 字节输出。
Windows 下先在当前 PowerShell 会话设置：

```powershell
$env:PYTHONUTF8='1'
```

该设置同时保证 argparse help 和第三方库文本经过 UTF-8 通道。
只影响当前 PowerShell 会话。

### 1. 先固定研究口径

先写清研究假设、资产、频率和样本区间。
再声明观察、决定和执行时点。

| 范围 | 需要填写的内容 |
| --- | --- |
| 数据 | 预热、复权、公司行动、停牌、涨跌停和ST |
| 评价 | 基准、费用、参数空间、留出区间和主要指标 |
| 运行 | 结论上限、固定时钟、随机种子和资源预算 |

缺失值可以在 `package lint` 后补，但不能把猜测写成用户已经确认的事实。

### 2. 查能力、数据和算子

```powershell
python -m research_pipeline capabilities --format json
python -m research_pipeline operator list --format json
python -m research_pipeline artifact describe data.columnar-bundle.v1 --format json
python -m research_pipeline catalog dataset search daily --catalog-lock <持久Catalog-Lock目录> --format json
```

`planned` 只能发现，不能运行。
注册表已有同语义算子时直接复用。
保存搜索结果中的
`catalog_context.lock_reference`。
dataset 命中项的 `bindings` 会列出 `source_profile`、
`environment` 和物理对象。

后续按 `next_commands` 填入每个 profile 的只读数据库路径，不猜路径。

### 3. 创建当前 ResearchPackage

使用中性研究包草稿开始研究。

```powershell
python -m research_pipeline package init work/my_research --json
```

生成的四份 YAML 还不是正式 ResearchPackage。
填写研究身份、来源与市场适配、指标与结论上限、数据请求、时点、图节点和结果表之后再准入。
未填的草稿可以运行 `lint` 查看当前阻断字段，不能 `admit`。
项目扩展也使用 admit、run 和 report。独立 lint 用于主动诊断。

### 4. 按需诊断声明缺口

```powershell
python -m research_pipeline package lint --package work/my_research --catalog-lock <搜索结果.catalog_context.lock_reference> --json
```

完整包的 lint 会编译 QueryIR 和 typed operator graph，检查 ResultSpec、指标可达性、来源声明，并报告 OperatorDefinition 已声明的资源预算。
草稿 lint 会指出当前阻断的声明字段。
它不会打开研究数据库，也不会授予运行资格。

如果需要项目算子，先创建一个不存在的新目录：

```powershell
python -m research_pipeline operator scaffold --output work/my_operator --project-id my-research --operator-id project.my-operator --format json
```

按返回的 `next_commands` 完成 `operator validate/build`，再在 lint 和 admit 中提供 bundle。
admit 后，bundle 闭包进入不可变计划。
scaffold 是 typed identity 示例，必须替换为真实算法并补贴身测试，
不能把示例输出当成研究证据。

### 5. 用显式只读数据源正式准入

```powershell
python -m research_pipeline package admit `
  --package work/my_research `
  --catalog-lock <搜索结果.catalog_context.lock_reference> `
  --data-db <source:prod只读DuckDB> `
  --output work/plan `
  --json
```

admit 自动从 package requests 和 Catalog Lock 解析 binding，观察当前 schema，形成漂移与 PIT 闭包，并核对数据库 size/mtime 前后不变。
失败时按结构化缺失项修 package、Catalog 或数据源，不手写内部 hash。

### 6. 运行和恢复

```powershell
python -m research_pipeline run --plan work/plan --data-db <只读DuckDB> --artifact-root work/artifacts --run-root work/run --result-store work/results --clock 2026-01-01T00:00:00+08:00 --root-seed 0 --json
python -m research_pipeline inspect --run-root work/run --json
```

- 进程中断：`resume --run-root work/run --json`
- 可重试节点失败：`retry-node --run-root work/run --node <node> --json`
- 终态 run 从某节点形成新子 run：`rerun-from --run-root work/run --output-run-root work/child-run --node <node> --json`
- package、Catalog、数据修订、实现、clock 或 seed 变化：重新 admit，再新建 run。

### 7. 直接消费 Result

Runtime 成功后发布正式 Result，报告直接读取它：

```powershell
python -m research_pipeline report --result <Result目录> --result-store work/results --output work/report.md --json
python -m research_pipeline compare --left-result <左Result目录> --right-result <右Result目录> --json
python -m research_pipeline export-result --result <Result目录> --output work/exported --json
```

报告、compare 和 Dashboard 使用正式 Result，不重新执行研究。
归档时保留结果及其引用的持久输入，详见[Result](results-and-evidence.md#evidence)。

日常运行可用 [Workspace 一次执行](#一次执行)，主动诊断用 [package lint](#4-按需诊断声明缺口)。

### 常见失败怎么改

| 失败 | 含义 | 下一步 |
| --- | --- | --- |
| package schema 或算子端口错 | 声明不闭合 | 修改 package 后重新 lint |
| Catalog/binding/漂移/PIT 失败 | 数据在决定时点不可证明可用 | 修 Catalog、来源或查询，再 admit |
| bundle 身份变化 | 实现已经变化 | 重新 build、admit，新 run |
| checkpoint 身份变化 | 旧结果不可安全复用 | 新 run，不能手改状态 |
| 算法测试或生产规则失败 | 数据、计算或金融转换不符合声明 | 定位并修正对应实现或输入，再执行受影响用例 |

### 从完整研究起点开始

| 研究目的 | 起点 | 需要明确的研究事实 |
| --- | --- | --- |
| 按材料复现固定公式 | [公开公式示例](../integrations/rdagent/examples/volume_concentration/README.md) | 公式、输入字段、窗口、缺失规则和独立参考。真实材料由研究者确认 |
| 让 RD-Agent 执行参数研究 | [研究包循环](../integrations/rdagent/examples/package_campaign/README.md) | 基包、允许变体、开发范围、评价字段、预算与停止条件 |
| 日频特征与 Qlib 模型 | [Qlib 研究起点](../examples/qlib_portfolio/README.md) | 特征和标签可见时间、候选模型、时间切分与研究用途 |
| 预测到组合、成交和成本 | [Qlib 组合起点](../examples/qlib_portfolio/README.md)的 `portfolio` 模式 | 固定 test 预测排名规则、目标权重、次会话开盘成交、费用与账本计算 |

可运行的公式、参数循环与模型起点自带公开合成输入。
先在仓库外输出目录得到正式结果，再改动自己的研究参数。
换成真实数据时重新声明数据可见性、来源和适用市场。
合成例用于检查声明的计算关系，不代表真实市场效果。

公式复现与探索研究分别使用对应入口：固定公式根据独立参考判断是否复现正确。
探索研究可以改变获准参数，但必须保存每个候选及失败记录。
新增算法仍放项目扩展，不能通过修改框架核心把某个项目写成所有研究的默认规则。

自定义指标见[研究包的指标声明](research-package-and-cli.md#specresearchyaml)。
算法正确性在开发验收中用手算及确定性案例检查，生产路径保留可见时间、标签、holdout 和资金规则。

<a id="workspace-continuation"></a>

## Workspace 模板复用与执行接续

用完整研究包、Catalog Lock 和输入来源建立工作区。保留原执行标识以便恢复。

### 使用顺序

1. 用 `workspace init --from-package` 复制声明。
2. 用 `workspace execute` 完成研究。
3. 保留返回的 `execution_id`。
4. 用 `workspace inspect` 查看原执行。
5. 用 `--execution-id` 指定原编号。

Workspace 将完整 ResearchPackage 交给准备与准入、运行、Result 和报告服务。新研究建立新 execution。中断研究通过显式 execution_id 接续原执行。

### 从完整声明建立研究

```powershell
python -m research_pipeline workspace init <新工作区> --from-package <完整研究包> --json
python -m research_pipeline workspace init <新变体工作区> --from-package <完整研究包> --parameter target.contracts=2 --json
```

目标必须不存在。初始化按来源布局复制完整声明及包内分钟输入，保留图、QueryIR、时点、种子、ResultSpec、来源、指标和金融口径。省略模板时创建中性草稿。

parameter 仅替换模板已有的 `NODE.PARAM`，值使用 JSON。未知节点、未知参数、重复键和不兼容类型拒绝。JSON 对象整体替换。

参数变化产生新包身份，需要重新准入。批量变体可使用 package expand-variants。

外部特征模板必须包含字段、键、可见时间和消费者。模型模板保留标签成熟时间、切分、训练与 holdout。组合模板保留持仓、交易规则、费用和估值。只提供名称或一个 CSV 不能补齐研究合同。

### 一次执行

```powershell
$workspace = '<工作区目录>'
$catalog = '<Catalog-Lock目录>'
$archive = '<输入归档清单.json>'
$operatorBundle = '<算子bundle目录>'
$flowText = python -m research_pipeline workspace execute --workspace $workspace --catalog-lock $catalog --input-snapshot-manifest $archive --extension-bundle $operatorBundle --json
$flowExit = $LASTEXITCODE
$flow = ($flowText | ConvertFrom-Json).data
if ($flowExit -ne 0) { $flowText | Write-Output; throw '研究执行失败；按阶段诊断处理' }
$executionId = $flow.execution_id
Get-Content -LiteralPath $flow.report_path
```

数据库来源使用 data-db/source-db，与 input-snapshot-manifest 互斥。分钟根按研究输入显式提供。clock 和 seed 来自包。显式值必须一致。

普通 execute 在同次调用内合并准备与准入。一次解析、静态诊断和物理来源检查后将准备对象交给运行。不先完整执行独立 lint 再重复编译。

持久计划仍为恢复保留。需要主动检查时单独运行 package lint。

成功返回 `status=succeeded`、`execution_status=succeeded`、`result_directory`、`result_id`、`result_store` 和 `report_path`。报告直接消费本次 Result。命令状态与执行状态分别记录：报告失败不改变 Result 已发布的事实。

### 接续原 execution

```powershell
python -m research_pipeline workspace inspect --workspace $workspace --json
python -m research_pipeline workspace execute --workspace $workspace --execution-id $executionId --json
```

同一工作区内，每次分配和完成登记只更新对应的执行记录。用 `workspace inspect --workspace <工作区> --execution <执行编号> --json` 查看单次执行；完成登记后可读到完成状态和已记录的 Result 标识。使用 `--execution-id` 接续已有执行时，不再强制要求重复传入 `--catalog-lock`（仅新建执行必传）。

不指定 execution-id 的 execute 建立新执行。指定原编号时沿用原 plan、invocation、输入、预算和持久 holdout 锚点。即使在 `report` 阶段失败，返回的失败诊断仍保留 `report --result ...` 的建议命令和 `next_action`；接续或首次生成报告时会自动清空 `package` 与 `source_archive_root`，避免因原归档包位置导致报告阶段报错。不以新执行代替恢复。

| 原执行事实 | 接续动作 |
| --- | --- |
| plan 已发布、run 目录为空 | 加载原计划，启动原 execution 的 run |
| invocation 存在、尚无 Result | 依据 inspect 建议调用 resume 或 retry-node |
| 节点成功但 Result 未发布 | 原 resume 重试组装，不重复计算成功节点 |
| Result 已发布 | 核对身份、补齐 completion/index，再生成报告 |
| Result 与报告均存在 | 返回原结果，不重复研究或报告 |
| 输入、实现或记录身份冲突 | 拒绝接续，按诊断处理，不覆盖冲突记录 |
| 缺少正式恢复依据 | 拒绝猜测路径或重新训练 |

Result 发布和导航记录写入之间中断时，从正式 Result 恢复运行、计划和结果身份。已写 completion 而索引未更新时补齐索引。已有身份冲突立即拒绝。

continuation.json 只保存位置和调用参数。原 plan、invocation、Result 和 checkpoint 负责正式恢复依据。恢复不重置已打开的留出区间。

报告失败后可直接使用返回的 Result：

```powershell
python -m research_pipeline report --result $flow.result_directory --result-store $flow.result_store --output <新报告.md> --json
```

目标报告必须不存在。workspace run、resume 和 retry-node 只执行或恢复运行服务，成功后可单独 report。execute 负责串起完整报告流程。

### 资源建议

运行前的 resource_forecast 展示真实节点资源声明、capacity、shortages、输入归档引用文件的字节和进程启动开销。数据库规模或峰值没有可靠依据时保持 unknown。

预算不足显示 configuration_insufficient。建议不自动提高额度、改变 workers、样本或 seed。并行总占用和实际峰值由运行时监管。资源建议不替代正式资源验收，见[资源预算](runtime-and-resources.md#project_resource_budgets)。

### Dashboard 与保留

```powershell
python -m research_pipeline workspace dashboard --workspace $workspace --json
```

清单为 `research-dashboard-workspace-v4`，条目使用 entry_id、label、result 和 result_store，路径相对工作区生成根。只列与 execution 的 run/result 身份一致、可读取的正式 Result。即使原 `run` 运行目录与 `result-finalize.json` 已被归档删除，`workspace dashboard` 仍会回退按 `result_store` 中的正式 Result 目录定位并校验导出。没有可用结果时移除旧清单并返回诊断。

各阶段耗时与节点缓存命中情况可随运行记录到 Result 目录下的可选观测文件 `execution-cost.json`（校验时检查 JSON 结构，不参与 `result_id` 哈希，迁移导出随 Result 一并携带）。

正式 Result、原计划和 holdout 账本按[工件生命周期](runtime-and-resources.md#artifact-lifecycle)保留。输入引用的持久目录迁移时一并携带。

<a id="ai_workflow"></a>

## AI 研究：从想法到可检查的实验

你负责选择值得研究的问题和确认研究约定。
AI 可以帮助提取定义、写候选代码、提出下一轮实验。
QuantWitness 负责把每次实验放进同一套数据检查、执行与 Result 保存流程。

复现时，禁止改写原公式。
探索时，允许提出新方案，但只能根据开发样本做选择。

### 选一条适合你的路径

| 目标 | AI 做什么 | 你需要确认 | 操作指南 |
| --- | --- | --- | --- |
| 复现 PDF 中的因子 | 提取定义，生成、修复计算代码 | 页码、公式歧义、窗口、缺失值、信号时点 | [公式复现](../integrations/rdagent/docs/formula-reproduction.md) |
| 比较现有参数方案 | 按预算调度研究包变体 | 参数菜单、开发范围、评价指标 | [研究循环](../integrations/rdagent/docs/research-campaign.md) |
| 探索新因子 | 提出表达式并根据结果反思 | 支持的字段与算子、经济含义 | [因子研究](../integrations/rdagent/docs/factor-research.md) |
| 探索模型结构 | 提出受支持的前馈网络连接并生成代码 | 结构范围、训练预算与开发目标 | [模型研究](../integrations/rdagent/docs/model-research.md) |
| 因子和模型一起探索 | 在统一预算下选择研究方向 | 各分支范围与停止条件 | [联合研究](../integrations/rdagent/docs/joint-research.md) |

RD-Agent 是可选安装。
普通命令行研究不要求连接大模型，核心运行时也不隐式加载模型客户端。
环境要求见 [RD-Agent 集成](../integrations/rdagent/README.md)。

### 可以怎样给 AI 下任务

下面是一份任务表达示例，不是一个可以直接传给命令行的参数文件：

> 请复现这篇研报第 4—6 页的因子。先列出公式、输入字段、回看窗口、缺失值处理和信号可用时点，并标注原文位置。没有写明的地方列为待确认，不要猜。确认后先用可手算的合成数据验证，再用我提供的历史数据运行。保存每个候选的代码、Result 和算法测试。不要因收益不佳而修改原公式。

探索任务可以写成：

> 在已经冻结的开发数据中，比较收盘价因子的候选表达式。使用指定调用预算与停止条件，只返回成功 Result 中的开发指标。禁止读取最终 test/holdout 来挑选候选。若失败，说明是数据、资源、实现还是输入问题，不把失败记为零收益。

这些约定需要落到研究包和请求文件里。
聊天内容不能代替实际配置，也不能给代理额外的数据写入或交易权限。

### 为什么要把最终样本留在循环外

如果 AI 每一轮都看最终测试结果，再不断修改方案，最终测试集就变成了训练建议。
分数可能越来越好，未来效果却没有变好。

QuantWitness 的开发循环只接收成功 Result 中的开发指标。
最终方案选定后，再单独安排样本外评价。
最终留出数据的访问会记录在账本中，运行失败也不会自动抹掉已经发生的访问。

### 一次研究的标准动作

1. 写清研究对象、范围、待检验关系和结果单位。
2. 确认数据在决策时已可见。
3. 用 ResearchPackage 冻结输入、算法、参数和预算。
4. 用手算和确定性案例检查算法。
5. 用 Workspace execute 准备、准入并执行研究。
6. 读取正式报告中的指标和声明限制。

财报按公告或可见时间进入计算。
未来公布的数值不能回填报告期。
独立 package lint 用于主动诊断声明。
必要的差分对照检查公式、时间边界和金融转换。
计算关系与投资效果分别解释。

完整命令链见[创建自己的研究](#getting-started)。

### 失败后如何继续

先用 `inspect` 看当前状态和建议。
进程中断通常使用 `resume`。
某个节点处于允许重试的状态时，使用 `retry-node`。
不要手改封存结果、删除留出数据的访问记录，或把上次结果复制成一次新运行。

算法用例失败、生产 PIT 阻断、资源不足和运行中断分别处理。
失败不作为零收益反馈。
修复公式与比较投资效果是不同任务。

### 数据和模型服务的边界

研究数据库只读。
模型密钥保存在仓库外配置中。
PDF 提取可能把指定页面的文字发送给模型服务，实际调用会计入预算。
确认有权使用材料后再执行。
项目扩展是受信任本地代码，不是安全沙箱。

当前执行按受支持公式、表达式和模型范围实现。
任意论文、任意代码、任意历史行情，都不能仅凭接入 AI 就自动获得正确性保证。
