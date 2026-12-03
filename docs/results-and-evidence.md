# Result 与研究证据

从已发布 Result 读取正式表、指标和声明事实，生成报告、比较或导出。框架的声明、准入、执行与恢复共用同一条研究主链。

[框架约定](#framework-contracts) · [Result 内容与结论](#evidence)
[直接消费接口](#evidence--直接消费接口) · [自定义指标](#evidence--接入自定义指标)
[正确性与归档](#evidence--正确性由哪里保证)

<a id="framework-contracts"></a>

## 框架约定：从研究输入到结果交付

了解研究声明、输入、执行与结果之间的约定。

<a id="framework-contracts--开始前"></a>
### 开始前

- 输入：当前版本声明、受支持来源及实际实现。
- 输出：通过主链保存的计算结果和声明事实。
- 命令中的尖括号内容是待替换参数。

<a id="framework-contracts--使用顺序"></a>
### 使用顺序

1. 用 ResearchPackage 固定研究内容。
2. 检查来源、可见性和执行条件。
3. 按冻结计划执行计算步骤。
4. 等待正式 Result 原子发布。
5. 从 Result 生成报告或开发反馈。

QuantWitness 面向本机研究：正确取数、按当时可见信息计算、执行金融规则、保存可继续使用的 Result。研究声明、运行与报告共用一条主链。

框架只支持当前版本合同，不提供旧版本兼容层或自动迁移。旧Result、计划、checkpoint和旧发布资源不能用于当前运行。版本升级不删除用户研究结果、输入或holdout账本。当前金融规则内部的历史生效记录继续按PIT选择。

<a id="framework-contracts--主链与模块"></a>
### 主链与模块

研究声明 → 准备与准入 → 列式输入 → 可恢复 DAG → Result → 报告或 AI 开发反馈。

| 模块 | 负责的事实 |
| --- | --- |
| catalog | 数据集、字段、物理绑定、可见时间及持久 Lock |
| packages | 四份声明、静态诊断、算子图与正式准入计划 |
| application | 公开命令和 Workspace 共用的准备、准入、运行、恢复与结果交付 |
| data_plane | 独占只读数据访问，生成有界列式输入 |
| runtime | 调度、事件、资源、项目 Worker、checkpoint 和恢复 |
| domain / simulation | 历史规则、订单、成交、资金、持仓、费用与公司行动 |
| research | 特征、标签、模型、统计和留出消费 |
| results | 正式表、运行摘要、发布与直接消费 |
| evidence | Result 时间序列分析等仍有调用者的计算合同 |
| extensions | 项目代码、端口、依赖和资源声明及 bundle |
| cli | 显式参数、异常输出和服务委托 |
| operations / platform | 诊断、资源与纯基础合同 |

应用服务不反向导入 CLI。研究算法不直接查库。核心不反向依赖 Dashboard。包编译不执行交易或重算研究。

<a id="framework-contracts--研究声明与一次准入"></a>
### 研究声明与一次准入

ResearchPackage 由 package.yaml、sources/sources.yaml、localization.yaml、spec/research.yaml 组成。中性草稿须填写来源、研究范围、时间、图、指标、结果表、费用、种子和资源。当前没有公共 Recipe。

独立 package lint 面向操作者，一次报告本地声明缺口，不打开研究数据库。普通 Workspace execute 合并准备与准入，同次解析、静态诊断和物理来源检查后交接类型对象。持久计划为跨进程执行和恢复保留。

准入检查当前 Catalog 物理 binding、实际 schema、请求边界、PIT 和输入版本。运行只接受已准入计划。实际来源、实现、参数或恢复环境变化后重新准入。源码和数据没有变化的同次对象不在每层重复扫描。

项目自定义指标使用 spec/research.yaml 的可选 metric_definitions 列表，每项采用 MetricDefinition.to_dict() 格式。指标绑定实际生产表、单位、样本和实现。一项正式指标必须命中唯一 producer。

<a id="framework-contracts--数据与时间"></a>
### 数据与时间

- 数据库默认只读，输入与输出位置分离。采集、修复、建表和因子发布需要独立授权。
- QueryIR 明确字段、证券、日期、排序和预算，大表有界读取。
- 财报按公告或可见日期使用。历史成分、行业、ST、停牌、规则和复权使用相应历史快照或有效区间。
- 分钟只使用已完成 bar。同日开盘不能消费全天日线，业务日期和开盘日期按 Catalog 已批准规则对齐。
- Feature 的祖先禁止包含 Label。每条 Feature/Label 保留其实际事件、可见与决策时间。
- AUDIT 输入仅供观察，不能流入特征、标签、信号、统计或交易执行。
- raw collected 分钟不要求证明供应商未保存的版本。修订数据和公司行动仍受真实版本可见性约束。

归档输入通过 input-snapshot-manifest 显式提供，与数据库来源互斥。准入冻结完整清单及当前绑定，恢复禁止替换来源。时态数据保留版本流。

<a id="framework-contracts--金融与模型"></a>
### 金融与模型

交易执行在状态转换处检查可用现金、可卖数量、T+1 和冻结。费用、参与率、数量格点、保护价和成交顺序也参与检查。公司行动按登记、除权、付款、股份到账和可卖时点执行。费用与金额使用声明精度。

项目分钟策略使用冻结的 LEAN 安装、插件和 Python bundle。后续完成分钟 Close 加声明滑点成交。未完成 LEAN 节点整体重跑，成功上游按 checkpoint 合法复用。支持范围见[LEAN](lean-spot-and-futures.md#lean-execution)和[策略协议](lean-spot-and-futures.md#strategy-protocol)。

日频模型按 split、fit、predict、metrics、selection、holdout 执行。处理器只拟合训练范围，候选仅按开发指标选择。序列窗口要求完整历史，与表格候选使用相同合格末端。正式评价使用 raw 标签。

最终评价绑定稳定研究系列。同系列窗口、候选、seed、期限、证券和数据版本变体共享已打开区间。读取前在系列锁内登记 opened，失败消费不重置。详情见[研究系列](qlib-modeling.md#holdout-series)。

<a id="framework-contracts--运行结果和恢复"></a>
### 运行、结果和恢复

默认主 DAG 串行，显式有界并行仍共用总预算。资源验收和正式交接完成后才发布 checkpoint。失败材料保留。输入、实现、clock/seed 或配置漂移不能当作缓存命中。

Result 原子发布，保存正式表、配置、实现与输入引用。直接消费接口见[Result](#evidence)。报告按需读表，不扫描无关载荷，也不重训或重跑交易。声明的 claim_level 和 limitations 不因图表成功提高。

Workspace 成功返回 succeeded、Result 位置和 report_path。报告失败保留执行成功。接续沿用原 execution。

所有节点成功但 Result 未发布时，原 resume 只重试组装。已发布 Result 不重新打开。

迁移和归档同时保留持久输入及 holdout 锚点。export-result 复制 Result 本体。报告摘要不能替代正式表。gc 默认只读预览，apply 仅隔离，历史清理另行批准。

<a id="framework-contracts--开发验收"></a>
### 开发验收

算法正确性使用手算案例、确定性用例和必要的差分对照。开发用例检查实际生产拒绝或状态转换。检查场景包括公告当日、未来 bar、Label 祖先和 T+1。最低佣金、部分成交、跨日到账和 holdout 重复打开也属于检查场景。

公开能力仍按实际范围声明。合成用例证明相应工程行为，真实数据验收对应其版本、来源和窗口。命令成功不自动成为认证或盈利证明。历史结果和性能记录保持原样，新改动的收益按同输入完整流程实测。



<a id="evidence"></a>

## 读懂 Result 与研究结论

读取正式结果，并判断结果能支持什么结论。

<a id="evidence--开始前"></a>
### 开始前

- 输入：已经原子发布的正式 Result。
- 输出：报告、比较或导出的 Result 副本。
- 命令中的尖括号内容是待替换参数。

<a id="evidence--使用顺序"></a>
### 使用顺序

1. 取得正式 Result 目录。
2. 用 `load_result_context` 或命令行加载。
3. 按实际表和窗口消费结果。
4. 结合指标定义、样本和限制解释结论。
5. 保存 Result 和实际输入依赖。

Result 保存一次研究的正式计算输出、运行摘要、配置、代码和输入版本引用。报告、比较、导出和 AI 开发反馈直接消费它。

<a id="evidence--result-保存什么"></a>
### Result 保存什么

- 研究包与计划身份、固定时点、种子、实现及依赖身份。
- 正式表、字段、单位、样本范围、指标定义和计算状态。
- 实际需要的模型文件、策略状态、订单、成交、资金、持仓、费用与公司行动记录。
- 输入来源和持久位置，以及恢复所需的引用。
- 模型开发范围、选择结果及最终留出消费账本。

LEAN项目的正式执行表为 orders、intents、daily、trace、fills、positions、account_events 和 lifecycle。金融指标单独保存在metrics。行情、历史规则、公司行动和信号输入使用持久工件与计划引用。

结果同时保留实际需要的账户、策略state、运行锁与策略输入。报告读取所需正式表，归档携带对应引用依赖。

研究数据库只读。Result 原子发布后保持不可变，不能编辑表或状态来改变研究结论。恢复使用原计划与合格 checkpoint。报告从 Result 读取所需表，不重跑交易或训练。

<a id="evidence--成功与结论级别"></a>
### 成功与结论级别

Runtime 节点成功后还需正式发布 Result。`run` 返回 `result_finalized`，Workspace 完整流程成功返回 `status=succeeded` 与 `execution_status=succeeded`。报告失败保留已发布的 Result，单独重新生成报告即可。

`claim_level` 和 `limitations` 是结果中的声明事实。`local_only` 等能力状态表示已记录的适用范围，不能仅凭命令成功、图表生成或某个收益数字扩大范围。

研究节点直接生成正式表与指标，运行状态描述执行和发布是否成功。数据可见性、标签、资金规则及holdout在相应消费者处处理。研究结论依据声明、实际样本和生产结果解释。

<a id="evidence--直接消费接口"></a>
### 直接消费接口

```python
from research_pipeline.results import (
    ResultContext,
    load_result_context,
    build_result_report,
    render_result_report,
    compare_results,
    export_result,
)

context = load_result_context(result_directory, result_store=result_store)
markdown = render_result_report(context)
report = build_result_report(context).to_dict()
```

`load_result_context(result, *, result_store=None, additional_table_ids=())` 接收 Result 目录或正式清单路径。额外表通过 table_id 显式指定。`ResultContext` 包含 `snapshot`、`metrics`、`claim_level`、`limitations`、`research_cost_assumption`。运行摘要位于 `context.snapshot.bundle.run`。

`ResultSnapshot.iter_table_batches(schema_id, *, columns=None, batch_size=8192, filters=())` 按文件清单顺序返回 Arrow RecordBatch。`columns` 只投影返回列。`filters` 为 `DatasetFilter` 元组，多项条件取交集，筛选字段可以不在返回列中，但必须存在于该表。

`filters=()` 保留无过滤读取，`columns=None` 返回全部列。`batch_size` 必须为正整数，每批行数不超过它。空表或没有命中行时总返回行数为零，迭代中可能出现空批次。

```python
from datetime import date
from research_pipeline.results import DatasetFilter

context = load_result_context(
    result_directory, result_store=result_store,
    additional_table_ids=("predictions",),
)
for batch in context.snapshot.iter_table_batches(
    "research.model-predictions.v2",
    columns=("entity_id", "observation_session", "prediction", "actual"),
    batch_size=4096,
    filters=(
        DatasetFilter("candidate_id", "eq", "ridge"),
        DatasetFilter("stage", "eq", "validation"),
        DatasetFilter("fold_id", "eq", "fold-1"),
        DatasetFilter("horizon_sessions", "eq", 1),
        DatasetFilter("observation_session", "ge", date(2020, 1, 1)),
        DatasetFilter("observation_session", "le", date(2020, 3, 31)),
    ),
):
    consume(batch)
```

示例中的 table_id、schema_id 和选择值须使用实际 Result 声明。筛选在已验证快照上执行。Parquet 行组统计可跳过无关数据，没有统计时仍逐行筛选。

读取保持文件内原顺序，不另做全局排序。已请求表的完整文件摘要、schema 和行数仍按原入口验证，未命中行组不能免除文件验证。未请求的 holdout 表不会因此打开。

批次大小只限制单批行数，累计行数、内存及后续计算预算由消费者检查。模型报告沿用自己的预算门禁。

```powershell
python -m research_pipeline report --result <Result目录> --output <报告.md> --format markdown --json
python -m research_pipeline compare --left-result <左Result目录> --right-result <右Result目录> --json
python -m research_pipeline export-result --result <Result目录> --output <新导出目录> --json
```

包级消费者额外核对 ResearchPackage、计划、metric/claim 合同。直接 compare 的范围是 `formal_metric_facts`，包级比较是 `package_contract_and_metric_facts`。定义、单位、样本、状态或声明不一致时给出不可比较原因，不输出部分排名或部分 delta。

报告文件不覆盖已有文件，JSON 文档版本为 `research-result-report-v1`。HTML 模型、组合与 LEAN 请求见[报告](qlib-modeling.md#qlib-report)和[LEAN 执行](lean-spot-and-futures.md#lean-execution)。

<a id="evidence--接入自定义指标"></a>
### 接入自定义指标

[Arrow自定义指标最小示例](../examples/custom_metric/README.md)提供完整可执行代码：生成合成观察、声明指标、发布正式Result。再由`load_result_context`和报告读取。示例使用合成Arrow和Parquet归档，不连接数据库，实际执行ResearchPackage准入、Runtime及正式Result发布。

项目算子只输出指标表。事件、可达性证明、检查点和发布材料由框架生成。

项目在`spec/research.yaml`的`metric_definitions`中保存`MetricDefinition.to_dict()`。`measurement_semantics`必须完整包含`quantity`、`numerator`、`denominator`、`observation_timing`和`aggregation`。分母为1也必须明确填写。定义中的实现引用、实现摘要、单位、频率、年化及空值政策要对应实际生产算法。

正式指标行使用`metric_ref:string`、`value:float64`、`unit:string`、`sample_start:string`、`sample_end:string`、`sample_size:int64`和`status:string`。样本边界写ISO日期或时间字符串，不直接输出Arrow date/timestamp。样本数为正整数，数值有限，单位匹配定义，完成状态为`computed`。

每个已声明指标在其正式生产表中恰好一行。`ResultSpec`与可达性证明共同绑定生产节点、端口、工件及schema。

发布入口在原子发布前检查正式指标行。直接读取、报告及比较沿用同一行合同。失败时异常指明指标引用、字段、实际值或类型和期望，不能把报告无法消费的表当成已完成指标。具体运行命令及Python、CLI消费者验收见示例README。

<a id="evidence--正确性由哪里保证"></a>
### 正确性由哪里保证

数据读取时检查公告可见时间、completed bar、历史规则及公司行动版本。Feature 不能读取未来 Label，处理器和模型只拟合允许的训练范围。最终 test/holdout 不进入开发反馈，留出访问登记在读取前完成，失败也不重置已打开区间。

下单和账本转换检查可用现金、可卖数量、T+1、费用、成交顺序和权益到账。订单在决策后允许的执行时点成交。指标使用实际金融账本及其声明的单位、费用和样本范围。

算法开发验收使用手算案例、确定性用例、错误输入及必要的差分对照。公式复现先确认原文定义，再测试公式边界。开发测试针对具体失败，不加入每轮研究的事后复算阶段。计算正确、预测关系成立和扣费后策略收益是不同研究问题。

<a id="evidence--归档与迁移"></a>
### 归档与迁移

保存正式 Result、其依赖的持久输入、配置、模型和实现引用。需要恢复时保留原计划、invocation、checkpoint 与工件。研究系列和 holdout 账本是持久锚点，不能随失败轮次一起删除。

export-result 复制 Result 本体。输入位置仍被引用时应一同迁移，不能仅复制一份 Markdown 或安装目录来替代研究材料。工件释放与清理见[生命周期](runtime-and-resources.md#artifact-lifecycle)。

<a id="evidence--已知限制"></a>
### 已知限制

声明可见性依赖真实来源和正确字段语义。生产约束与开发测试不能证明供应商保存了全部历史版本。也不能把合成案例当作真实市场收益证据。

历史 Result、离线报告和历史验收记录保持原样。新研究以当前声明、接口和生产约束执行。
