# 研究包、命令行与运维

在研究包中声明计算合同，通过命令行检查、执行、恢复和交付研究。


- [研究包声明](#research_package)
- [命令行参考](#cli)
- [运行维护](#operations)

<a id="research_package"></a>

## 研究包：把研究问题写成可执行说明

在研究包中绑定数据请求、算法、评价与交付内容。

### 声明前的准备

- 输入：研究问题、数据范围、算法和评价方法。
- 输出：4 份声明、准入计划和正式研究结果。
- 命令中的尖括号内容是待替换参数。

### 研究包使用顺序

1. 用 `package init` 创建草稿。
2. 补齐 4 份声明。
3. 按需要运行独立 `package lint`。
4. 用 `package admit` 检查真实来源。
5. 运行当前准入计划。

ResearchPackage 声明研究问题、数据、计算步骤、评价办法和输出。可用四份 YAML 或一个 `research_package.yaml` 保存完整声明。

自动创建的草稿仍需要填写。下面说明文件布局和必须明确的内容。

### 处理规则

ResearchPackage 的默认布局包含四个文件。

```text
package.yaml
localization.yaml
sources/sources.yaml
spec/research.yaml
```

`package init <新研究包目录> --single-file` 生成单个 `research_package.yaml` 草稿，顶层恰好包含四段。

| 单文件字段 | 对应内容 |
| --- | --- |
| `package` | `package.yaml` 的完整映射 |
| `sources` | `sources/sources.yaml` 中的 `sources` 列表 |
| `localization` | `localization.yaml` 中的 `decisions` 列表 |
| `spec` | `spec/research.yaml` 的完整映射 |

一个包目录只能选一种布局。两种布局均可附带 `README.md` 和 `minute-scopes/`。等价声明产生相同的 `package_hash`，适用同一套 lint、准入和执行规则。工作区参数覆盖、变体生成和来源导入会按对应布局保存更新。

两种草稿都需要填写完整后才能准入。可用 `package lint` 查看缺少的字段。

### 参数变体

`package expand-variants --base <基包> --manifest <清单> --output-root <目录>` 从一个完整基包原子生成多个普通 ResearchPackage。清单必须绑定基包 hash，并为每个变体提供稳定 `variant_id`、package slug、显示名、版本、graph ID。以及用 `node_id + parameter_name` 定位的既有参数覆盖。它不支持深层合并、表达式、模板、Python 或 SQL。

任一变体引用未知节点、未知参数、重复标识或不兼容值类型时，整个输出目录不发布。成功生成的包没有特殊运行语义，仍分别经过原有 loader、Operator 参数 schema、lint、admit、PIT、ResultSpec、run 和 report。

### package.yaml

记录 package 身份、当前 builder、指标合同和 claim 上限。当前创建入口只生成 operator graph package。

### sources/sources.yaml

记录论文、报告、说明或本地资料的来源方式：

- `citation_only`：只有引用，不声称离线重建正文。
- `archived_snapshot`：绑定本地归档正文、清单和内容身份。使用归档正文的命令必须显式提供归档根。

来源身份不能替代数据来源修订或 Catalog/PIT 证明。

### localization.yaml

记录原研究到本地市场、数据、成本、规则和 claim 的改造决定。每项决定说明原口径、本地口径、原因和对结论的影响，不能只写“已适配”。

### spec/research.yaml

项目自定义指标写入可选的 `metric_definitions` 列表，每项使用 `MetricDefinition.to_dict()` 格式。单位、测量语义、输出 schema 和实际生产节点须与 ResultSpec 对齐。

至少声明：

- research_id、资产、频率、时钟和 seed
- 有界 QueryIR requests
- typed operator graph 与参数
- ResultSpec 与公共表
- 指标和 claim 合同
- 研究语义、holdout 和复现要求
- 可选顶层 `research_cost_assumption`：记录明确的研究交易费用/滑点假设；对于声明了 LEAN 策略的研究包，若未显式填写顶层 `research_cost_assumption`，准备阶段会自动投影各 LEAN 策略节点声明的费用/规则假设摘要，并透传至计划、正式 `ResultBundle` 与 Markdown 报告中的“研究费用假设”章节。使用 `compare` 比较两份 Result 时，费用假设不一致会触发 `comparison.cost_assumption_mismatch` 并拒绝可比。另外运行期观测到的执行耗时保存在可选 `execution-cost.json` 中，不参与 `result_id` 哈希。

指标按 ResultSpec 中的来源节点、端口和声明表结构绑定。同类观察节点可以分别输出正式指标表与诊断表。诊断表使用独立结构标识，不参与正式指标选择。多个节点同时声明同一指标结构时仍拒绝准入。

compiler 检查通用不变量。检查范围包括 typed ports、DAG、Feature/Label 祖先和 ResearchSemantics。时间、PIT、seed、资源和金融规则也属于检查范围，不会按 operator 集合猜测完整工作流。

当前没有获准的公共
workflow profile，因此正式 ResearchPackage 不接受未填的占位值。单项目完整流程由项目
package/extension 自己声明。

基础设施 Catalog admission 由 `package admit` 注入，研究作者不在图中手写 Catalog、漂移或 PIT hash。

### lint

```powershell
python -m research_pipeline package lint --package <package目录> --json
```

完整包的 lint 完成不需要数据库的静态检查。检查包括严格 schema、QueryIR、typed ports、DAG 无环和参数。ResultSpec、指标可达性、来源和已声明的资源预算也参与检查。

输出 `execution_ready=false`，并给出缺失项和下一条 admit 命令。草稿 lint 以 `issues` 一次报告独立可判断的缺口，包含 code、file、field、message、action。

YAML 解析失败不伪造依赖检查结果。诊断不产生半完整研究包，也不授予执行资格。

同一次包处理复用声明的解析内容，lint、严格加载、编译准备和准入分别执行各自的检查。下一次命令重新读取文件。参数变体和来源导入修改声明后重新加载。返回的研究声明保持不可变。

### admit

```powershell
python -m research_pipeline package admit --package <package目录> --catalog-lock <搜索结果.catalog_context.lock_reference> --data-db <source:prod只读DuckDB> --output <计划目录> --json
```

admit 先完成不依赖来源内容的声明检查，包括查询窗口、因果约束、策略、参数、ResultSpec 和指标闭包。再加载分钟规则并检查覆盖，之后才读取来源统计和执行 Catalog/PIT 准入。同次检查结果直接交接，仅补入平台生成的来源证明，不重复完整编译。

YAML 声明在加载研究包时解析，分钟 scope 文件在首次消费时加载。scope 文件错误在消费规则时报告。

admit 自动观察物理 schema 和 PIT，把当前 Catalog、数据 revision、clock、seed、core 实现和项目 bundle 闭包绑定到不可变计划。任一身份变化都需要重新 admit。

日期型 QueryIR `as_of=YYYY-MM-DD` 表示 `fixed_clock` 所在时区内该日的排他结束（次日
`00:00`）。分钟型 `as_of` 保留绝对时点。package compiler 会拒绝晚于 `fixed_clock` 的
QueryIR 截止。

日频 `available.daily.v1` 只有在
Catalog 规则为 `next_session_open` 时才准入。项目日频算法必须消费已准入规则和真实交易日映射。数据平面读取不等于日频逐行 PIT 过滤。

直接采集的 raw 分钟查询不额外传历史供应商版本清单。准入要求当前 Catalog binding 明确为
`raw + collected + pit_allowed`，并校验 completed bar、实际 schema、带时区的有界半开区间和
稳定主键排序。Runtime 把本次实际来源 revision 与读取内容身份写入 Result。

输入变化时不能
恢复旧 checkpoint。复权分钟和历史截面状态仍需要各自真实 PIT 快照。

当前公共 Recipe 为空，完整项目拓扑及其参数由项目侧 ResearchPackage 冻结。
市场规则的生效时间、可见性和来源仍须在 Catalog 与准入计划中核验。佣金假设不等于
交易所规则。项目使用完整声明，经 `package admit` 生成当前计划后运行。

### 声明简写

研究包可以省略唯一的 `builder_id`。请求省略 `filters` 表示无附加筛选，省略 `limit` 表示不截行。图节点可省略空的 `inputs`、`parameters`、`strategies`。读取时会补齐这些值，简写与对应完整写法得到相同的包身份和查询。多个请求可用 `universe_ref` 引用同一份 `spec.universes` 定义。请求用途、观察区间、复权方式和预算仍须声明。

### 日频因果排程

中国市场日频项目 Feature 或 Label，可在 `causal_plan` 中用 `daily_schedule` 代替逐日 `work_items`。沿用来源 `daily_time.sessions` 的交易日历，观察日后的首个交易日 09:30 为决策时点。示例中的观察日收盘值在下一个交易日开盘可见。

```yaml
daily_schedule:
  first_observation: '2024-01-02'
  last_observation: '2024-01-05'
  instruments: ['000001.XSHE']
  start_offset: 0
  start_time: '15:00:00'
  end_offset: 0
  end_time: '15:00:00'
  constant_axes: {window_sessions: [1], feature_id: [close]}
  key_order: [0, 1, 2, 3]
```

行键按 `entity_id`、`observation_session`、常量轴排列，日期键取决策日。窗口偏移按交易日计，0 为观察日。标签窗口从决策时点或之后开始，并在决策时点之后结束。日历须覆盖观察区间、窗口和所需后继交易日。

同一冻结日历可混用 `next_session_open`（收盘观测，次日开盘可见）、`business_effective_date`（业务日零点）及 `session_open`（当日 09:30）。可在 `daily_schedule` 中按输入端口覆盖交易日偏移，例如行情预热 60 日，而因子只读观察日，ST 只读观察日零点。

```yaml
source_windows:
  factor: {start_offset: 0, end_offset: 0}
  st: {start_offset: 0, end_offset: 0, start_time: '00:00:00', end_time: '00:00:00'}
```

普通覆盖项必须声明两个偏移，省略的时刻继承全局值。未列出的端口使用全局窗口。各端口独立冻结起止时刻及月份，QueryIR 须覆盖对应范围。特征不能越过决策时刻，次日开盘可见的来源专属窗口最晚取观察日。读取后仍按实际可见时间裁剪。证券键不得使用发布因子。

Feature 的非名单端口可绑定事件时钟 `next_session_open_following_publication_date`。该端口单独声明 `source_windows: {events: {publication_start: '2023-01-01'}}`，起点为冻结日历范围内、不晚于首次观察的自然日。每次取从该日起至决策前一自然日的完整公告流，包含周末、节假日，按冻结日历在严格晚于公告日的首个交易日 09:30 可见。QueryIR 须覆盖完整窗口，不设 limit。公告不能提供名单、行存在键或标签。直读和归档使用相同的来源月份和实际交付时间校验。

动态股票池使用 `membership_request_id` 替换 `instruments`。请求应提供历次完整成分快照，展开时取观察日当天或之前最近一次快照。成分和可选的 `presence_request_id` 都须为已准入、未截行、次日开盘可见的日频 FEATURE 请求，公开投影含日期和证券列。`presence_request_id` 必须来自本特征节点的输入，仅按行是否存在裁剪物理上下文。

排程的所有日线来源须声明 `timezone: Asia/Shanghai`。静态 `instruments` 清单的 `warmup_sessions` 可省略或设为 0。动态成分快照的特征排程可设置 `warmup_sessions: 19`，为后续入池证券保留之前最多 19 个交易日的历史数据。该上下文适合逐证券计算。截面排名、标准化和模型预测须另按观察日资格选股，避免提前使用后续入池信息。标签独立声明结束日，只对已有完整未来窗口的样本评分。

准入阶段只读取展开所需的日期和证券键，在持久计划中冻结有序证券清单、逐日窗口和每个输入要读的月份。归档模式使用当前准入通过的快照，直接读取数据库时同时记录来源文件版本。恢复从计划读取既有排程，来源改变须重新准入。不规则窗口继续显式写 `work_items`。

### 项目算子

包只引用 operator ID/version，不引用 callable 或模块路径。新算法先在包外运行 `operator scaffold`。命令生成当前薄声明和 Worker ABI 示例。

替换为真实算法并补测试后，使用 `operator validate/build` 生成 bundle。将 bundle 显式交给 lint/admit。

项目 bundle 可声明单个正式 `research.feature-set.v1` 或 `research.label.v1` 输出，但必须
同时声明必填 JSON `causal_plan`。package 冻结来源、键、月份和时间窗口。实际准入核对
Catalog 时间角色，Runtime 用受限 iterator 的实际交付及继承状态生成时间事实，项目只写
键和值。

缺合同或来源时间语义不受支持仍提前拒绝，不能自行填写时间证明。具体结构、
资源限制与当前拒绝的来源见 [项目扩展合同](../EXTENSIONS.md)。

项目 bundle 不能导入框架内部、采集器、数据库兼容层或因子发布器。入口只能在 Worker 的
`output_root` 下提交与声明端口和已登记 Artifact/schema 一致的真实工件。被 ResultSpec 选中的表仍
必须是正式 Parquet，不能用 JSON 或 scaffold identity 示例代替。

### 通用算子晋级

只有两个异构真实项目已经消费同一语义，并有独立 oracle、PIT/标签/边界攻击测试、通用参数与 Artifact 合同。且 core 不依赖项目目录时，才做人工晋级判断。晋级后所有消费者重新 lint/admit/run/report。不迁移旧计划和 checkpoint。

公共发现只读取已批准的定义和身份，不在日常运行中查找私有项目。正式晋级审查须显式传入两个项目的目录映射与 pytest 证据根。审查验证声明可编译、算子图异构、实际消费目标算子，并执行不同的 oracle 与攻击节点。

私有项目可在线下审查，不进入公开发行包或公开 CI。仅有临时合成包和能执行的测试节点不足以证明真实跨项目复用。证据测试如涉及写库，执行前另行确认。

<a id="cli"></a>

## 命令行参考

命令中的尖括号是需要替换的路径或标识。保留正式计划、运行目录和 Result 位置。

### 使用命令前

- 输入：已经安装框架，并准备命令要求的显式路径。
- 输出：结构化回执、计划、Result 或派生产物。
- 命令中的尖括号内容是待替换参数。

### 命令使用顺序

1. 用 `--help` 查看目标命令参数。
2. 填写研究包与输入声明。
3. 使用 Workspace 或准入加运行入口。
4. 失败时按回执中的下一命令处理。
5. 直接消费正式 Result。

正式流程是研究声明 → 准备与准入 → 运行 → Result → 报告。Workspace 串联同一应用服务。独立 `package lint` 用于主动诊断声明。

`run`、`workspace run` 和 `workspace execute` 默认直接读取已准入数据库或既有归档。添加 `--persist-inputs` 才保存查询输入。选择随首次调用冻结，恢复沿用原设置。来源引用、依赖保留和日数据预读见[直接输入](catalog-and-inputs.md#direct-inputs)。

### 命令入口

```text
catalog, package, run, resume, retry-node, inspect, rerun-from,
report, compare, export-result, doctor, gc, capabilities,
operator, artifact, workspace
```

`python -m research_pipeline --help` 按常用研究主链、底层分步编排、运维与机器发现展示入口。`workspace --help` 提供日常用法和分步控制导航。参数以各子命令的 `--help` 为准。`--json` 返回完整 data 和 summary，`--summary` 返回摘要、错误和下一条命令，两项互斥。机器输出采用 UTF-8。

### 发现与声明

```powershell
python -m research_pipeline capabilities --format json
python -m research_pipeline operator list --format json
python -m research_pipeline artifact describe data.columnar-bundle.v1 --format json
python -m research_pipeline catalog dataset search daily --catalog-lock <持久Catalog-Lock目录> --format json
python -m research_pipeline package init <新研究包目录> --json
python -m research_pipeline package lint --package <研究包目录> --catalog-lock <持久Catalog-Lock目录> --json
```

`package init` 生成待填写的中性草稿，默认采用四文件布局。使用 `package init <新研究包目录> --single-file` 生成单个 `research_package.yaml`。两种布局的完整声明经相同的校验和准入。`package lint` 只读取声明等材料，报告算子端口、指标、结果表、来源与资源缺口。[研究包布局](#处理规则)

Catalog 搜索返回本次实际加载的 `catalog_context.lock_reference`、来源 profile 和物理 bindings。按这些事实提供数据库路径，不猜测本机位置。公开源码不附带个人或供应商 Catalog。使用自己的定义与审批文件编译持久 Lock。

项目指标格式见 [spec/research.yaml](#specresearchyaml)。

### 项目算子与准入

```powershell
python -m research_pipeline operator scaffold --output <新算子目录> --project-id <项目ID> --operator-id <算子ID> --format json
python -m research_pipeline operator validate --spec <operator.yaml> --source <源码目录> --format json
python -m research_pipeline operator build --spec <operator.yaml> --source <源码目录> --output <bundle父目录> --format json
python -m research_pipeline package admit --package <研究包目录> --extension-bundle <bundle目录> --catalog-lock <持久Catalog-Lock目录> --data-db <只读DuckDB> --output <新计划目录> --json
```

`--source` 是显式源码闭包。扩展入口为同步函数 `run(context, inputs, output_root)`，输出必须符合声明端口和 typed commit。准入后 bundle 随计划冻结，运行和恢复使用该计划。

多个数据源通过可重复的 `--source-db PROFILE=PATH` 指定。归档输入使用 `--input-snapshot-manifest`，与 `--data-db/--source-db` 互斥。分钟输入显式提供 `--minute-data-root`。来源正文采用 `archived_snapshot` 时，提供 `--source-archive-root`。

准入只读检查物理 schema、来源、时区、排序和可见日期。直接采集的 raw 分钟按 `raw + collected + pit_allowed` 及 completed bar 语义准入。复权、财报、成分、行业、ST 和历史规则各自需要当时可见的来源。分钟 AUDIT 仅作观察，不能进入特征、标签、信号、统计或交易仿真。

### 运行与恢复

```powershell
python -m research_pipeline run --plan <计划目录> --data-db <只读DuckDB> --artifact-root <工件目录> --run-root <新run目录> --result-store <ResultStore> --clock <带时区ISO时间> --root-seed 0 --json
python -m research_pipeline inspect --run-root <run目录> --json
python -m research_pipeline resume --run-root <run目录> --json
python -m research_pipeline retry-node --run-root <run目录> --node <节点ID> --json
python -m research_pipeline rerun-from --run-root <父run目录> --output-run-root <新子run目录> --node <节点ID> --json
```

`inspect` 只读展示节点、attempt、checkpoint、心跳、真实进度和 Result 发布状态，并给出唯一 `recommended_action` 及 `next_command_argv`。同身份中断使用 resume。允许重试且仍有余额的错误使用 retry-node。输入、实现或配置变化后重新准入，不能修改原计划或手改成功状态。

Result 的发布状态决定恢复动作，见[维护与恢复](#inspectdoctor-与恢复)。

跨运行复用参数由 run、workspace run 和 workspace execute 共用：

| 参数 | 行为 |
| --- | --- |
| `--reuse-run-root` | 可重复，按显式顺序机会式复用完成态 run 的合格节点 |
| `--require-reused-node` | 与完成态或失败态来源组合。指定节点及必要上游必须复用，不合格即拒绝启动 |
| `--reuse-failed-run-root` | 使用失败run的成功checkpoint。显式要求复用节点时也支持owner已退出的中断run。不能与完成态来源混用 |

恢复与复用核对节点身份、输入、工件和冻结时点，不重置已消费的 holdout。完整规则见[运行与恢复](runtime-and-resources.md#runtime)。

### 资源

正式主 DAG 默认 `deterministic_serial`、workers=1。并行显式选择 `bounded_parallel` 或 `partitioned_batch`，通过 `--workers N` 设置并发上限。总预算不随 workers 增加。

`--resource-memory-bytes`、`--resource-cpu-slots`、`--resource-scratch-bytes` 和 `--resource-process-slots` 设置运行容量。单机串行默认 6 个进程槽。多个独立 CLI 共用资源时，显式提供仓库外 `--resource-state-dir`、进程总额度与等待超时。`run --no-node-timeout` 取消主 DAG 节点累计时长限制。

内存、磁盘、进程与单次回调限时继续生效。详见[资源预算](runtime-and-resources.md#project_resource_budgets)。

`--no-temp-limit` 取消本次运行的临时磁盘额度。
有效预算和运行容量的 `temp_bytes` 记录为 `null`。
`0` 仍表示零额度。
选择随首次调用冻结，恢复使用原设置。
磁盘采样继续执行，其他资源约束继续生效。
共享池必须具有相同容量声明。

### Result 报告、比较与导出

```powershell
python -m research_pipeline report --result <Result目录> --output <新报告.md> --format markdown --json
python -m research_pipeline report --result <Result目录> --output <新报告.json> --format json --json
python -m research_pipeline report --result '<LEAN Result目录>' --output <新报告.html> --format html --json
python -m research_pipeline report --result <Result目录> --format html --request <报告请求.yaml> --output <新报告.html> --json
python -m research_pipeline compare --left-result <左Result目录> --right-result <右Result目录> --json
python -m research_pipeline export-result --result <Result目录> --output <新导出目录> --json
```

可选 `--result-store` 显式指定存储根。compare 对应 `--left-result-store/--right-result-store`。结果消费者读取 Result，报告不连接研究数据库。

Markdown 和 JSON 命令可省略 `--output`，由 CLI 返回正文。HTML 必须提供 `--output`。文件输出采用 UTF-8 排他原子写入。JSON 报告版本为 `research-result-report-v1`。

单一 LEAN Result 的 HTML 报告可省略 `--request`，默认预算为 200 万行和 512 MiB。可用正整数 `--max-rows`、`--memory-mb` 覆盖，两项只适用于自动推导的 HTML 请求。模型报告和包含多组仿真表的 Result 仍须显式指定 `--request`。见[报告说明](qlib-modeling.md#qlib-report)与[LEAN 报告](lean-spot-and-futures.md#lean-execution)。

直接 compare 比较正式指标事实，返回 `formal_metric_facts`。指标定义、单位、样本、状态或声明结论不一致时不给部分 delta。包级语义比较使用 `compare --package`，返回 `package_contract_and_metric_facts`，额外检查两侧 metric/claim 合同。report、compare、export-result 可以指定 `--package` 核对已发布 Result 的包身份、指标和结论范围。比较不同研究包时，另用 `--right-package` 指定右侧声明。该核对直接读取结果，无需重新编译算子图。

export-result 复制正式 Result，不重新执行研究。迁移时同时保留 Result 引用的持久输入依赖。

### Workspace

```powershell
python -m research_pipeline workspace init <新工作区> --single-file --summary
python -m research_pipeline workspace init <新工作区> --from-package <完整研究包> --json
python -m research_pipeline workspace execute --workspace <工作区> --catalog-lock <Lock目录> --data-db <只读DuckDB> --extension-bundle <算子bundle> --summary
python -m research_pipeline workspace execute --workspace <工作区> --execution-id <原编号> --catalog-lock <Lock目录> --summary
python -m research_pipeline workspace dashboard --workspace <工作区> --json
```

新建与接续的参数、成功字段及阶段边界见 [Workspace 模板与接续](getting-started.md#workspace-continuation)。新建空白工作区时可用 `--single-file` 直接生成单文件 `research_package.yaml`（与 `--from-package` 互斥，复制已有研究包时沿用原布局）。当 `workspace execute` 产出的正式 Result 包含唯一 LEAN 仿真表时，成功返回会顺带给出简写 `report --result ... --format html` 的后续命令。

`command_status` 表示命令是否完成。执行状态需要 Result 已正式发布。报告失败保留执行成功与 Result 位置。

### 运维

```powershell
python -m research_pipeline doctor --run-root <run目录> --json
python -m research_pipeline gc --root <工件根> --ttl-seconds 86400 --json
```

`doctor --run-root` 检查运行记录、checkpoint、实际 LEAN 安装及调用记录指向的冻结计划，对分钟范围复验完整规则与日历。回收范围与授权见[垃圾回收](#垃圾回收)。

`--reuse-failed-run-root` 配合显式 `--require-reused-node` 也支持已中断的非终态来源。来源必须具有绑定该run的有效存活记录，原owner与事件写者均已退出。导入前后核对来源身份和事件链稳定。

框架只读来源，不补写失败状态。指定成功节点及其祖先继续按当前实现、输入、PIT和checkpoint完整验收。活动运行或缺少身份记录时拒绝。

<a id="operations"></a>

## 运行维护与问题排查

准备原运行目录、计划、工件和诊断记录。先用 `inspect` 查看进度和建议，再根据问题运行 `doctor`。清理前查看 `gc` 预览。

### inspect、doctor 与恢复

先用 `inspect` 看单个 run 的节点、attempt、checkpoint 和下一动作：

```powershell
python -m research_pipeline inspect --run-root <run目录> --json
python -m research_pipeline doctor --run-root <run目录> --json
```

`doctor` 只读检查当前 Runtime 和扩展注册，不修数据库、不改 Result。

运行项目扩展前需信任其源码和依赖。worker允许正常临时文件与替换操作，不限制任意本地副作用。仅正式提交路径和内容由框架控制。

普通目录、受控 junction 和 hardlink 均按真实路径核验，越出正式根仍拒绝。独立 Worker、超时和进程树清理只提供故障隔离，数据库写入仍须单独授权。

`inspect` 会返回最后错误、尝试次数和余额、正式 checkpoint 复验原因、Result finalize 状态以及唯一建议命令。该过程只读。恢复规则：同身份中断用 resume。

错误码在 retry policy 内且仍有余额才用 retry-node。可重试故障耗尽或取消后的终态重算用 rerun-from。非重试错误和任何身份变化都要修正 package/算子合同、重新 admit 并新建 run。

缺少 finalize 投影时显示 `unknown`。所有节点成功但 Result 尚未发布时，用原 `resume` 重试组装。Result 已发布时，用 `report --result` 直接生成报告。

run 内的工件验证复用不落盘。即使 checkpoint 可复用，新的 `resume` 进程也会重新验证它实际
打开的 ExternalArtifact、DatasetArtifact 和分钟分区。`rerun-from` child 同样建立自己的验证
会话。

若新会话发现内容、manifest、marker、schema、分区或路径身份变化，停止恢复。调查工件来源。禁止复制旧会话状态或写持久 hash 缓存绕过检查。

data 节点在第三个或更后 request 失败时，不要删除 run 内的 `request-recovery`。按既有错误码
执行 `retry-node` 或在中断后执行 `resume`，Runtime 会复验已完成 request 的
DatasetArtifactRef 并只重做失效项。partial index 不是正式输出。

禁止手工复制到其他 run 或交给下游。禁止编辑 plan hash 或引用来强制复用。无法解析的索引会被当作没有恢复记录。

### 垃圾回收

```powershell
python -m research_pipeline gc --root <工件根> --ttl-seconds 86400 --json
python -m research_pipeline gc --root <工件根> --ttl-seconds 86400 --apply --json
```

第一条只生成计划，列出候选文件数、逻辑字节和保护原因。`--apply` 将候选移入 `quarantine/`，不删除隔离载荷，不代表磁盘空间已经释放。

当前命令扫描工件根下的 `staging/`、`cache/` 及 external 暂存目录。external 暂存必须具备生产者停止、Runtime owner 停止和 attempt 终态证据。未知归属和活动对象保留。

成功节点的已交接载荷按 [产物生命周期](runtime-and-resources.md#artifact-lifecycle) 逐文件释放，失败恢复材料和正式输出保留。GC 不扫描、不移动 ResultStore、完成态 run-root 或历史项目轮次，也不会自动建立这些目录之间的引用关系。真实研究归档必须另行保留 Result 本体及其引用的持久输入。

验收摘要不能替代它们。完成态 run-root 只有在 `report`、`export-result` 已证明不再依赖它，并经过独立清理规划和授权后才可处理。

仍被故障排查、人工记录或其他工具直接引用的 run-root 继续保留。

### Workspace 与 Dashboard

Workspace 的分配、恢复和结果登记见[模板与接续](getting-started.md#workspace-continuation)。

Dashboard 直接读取 Result。工作区清单为 research-dashboard-workspace-v4，条目包含 entry_id、label、result、result_store。run_id/runtime_run_id 与 Result 身份必须一致。

缺失、损坏或错绑结果不能进入清单。没有可用结果时移除上一次导出的派生清单。报告与 Dashboard 不连接研究数据库，不重跑交易或提高声明结论级别。

### 数据库

research_pipeline 的数据库访问只读。采集、修复、建表、因子重算和发布不属于运维命令。这些操作必须在对应子系统获得单独授权。

### 故障处理

- 保留失败 run、事件和结构化错误码，先找根因。
- 不编辑 checkpoint、Result 或 plan 来“修通过”。
- 输出目录冲突时使用新目录，不覆盖已提交工件。
- 资源不足时显式调整额度或研究范围，不静默改 seed、样本或算法。已发布 Result 的报告失败只重试报告，不重新消费 holdout。
- Catalog/PIT 阻断时返回数据准入阶段，不能在 Runtime 绕过。

### 检查原则

只运行会改变后续动作的检查。代码改动跑贴身测试。跨层主链变更再跑全量测试、Ruff、compileall、能力 containment、clean wheel 和文档审计。
