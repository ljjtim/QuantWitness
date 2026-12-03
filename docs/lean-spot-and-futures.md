# LEAN 现货与期货执行

- [安装、准入与原生策略](#lean-execution)
- [现货委托、账户与公司行动](#spot_account)
- [期货会话、结算与风险](#lean-futures)
- [正式结果、收益与 HTML 报告](#结果与金融计算)

LEAN 在本地执行已准入的人民币股票、ETF 或期货策略。ResearchPackage 声明输入与执行口径，LEAN 处理实际委托及账户，报告读取正式 Result。

<a id="lean-execution"></a>

## 安装、准入与原生策略

<a id="使用顺序"></a>

### 开始前

用完整公开源码或解压的 sdist 在 Windows x64 和 PowerShell 7 安装 LEAN。wheel 提供 Python 框架。安装脚本和 C# 插件分别位于 `integrations/lean/` 与 `integrations/lean/engine/`。运行无需 Docker。安装和现有策略转换见[LEAN 接入](../integrations/lean/README.md)。首次运行可先用[合成回测示例](../examples/lean_quickstart/README.md)生成策略包和 Parquet。

`run.ps1` 的 `DataDb` 与 `InputSnapshotManifest` 二选一。归档执行不连接数据库。独立命令按 `package admit → run → report` 执行，Workspace 可一次准备、准入、运行与报告。独立 `package lint` 用于主动诊断。

<a id="admission-execution"></a>

### 职责与交接

| 环节 | 负责内容 | 正式交接 |
| --- | --- | --- |
| 声明编译 | 数据用途、字段、算法参数、端口及图依赖 | QueryIR与研究DAG |
| 来源准入 | Catalog绑定、实际schema、物理文件、可见范围及资源预算 | 已准入查询、分钟扫描计划与分区引用 |
| 金融输入 | 历史会话、交易规则、公司行动及其可见时点 | 完整minute-scope及金融快照 |
| 研究计算 | 原生算法内部选股，或上游特征和模型计算 | 原生算法状态，或正式研究工件 |
| 运行交付 | 按冻结范围读取，并按模拟时钟交付 | 行情、财报、Universe、模型目标及账户事件 |
| 交易执行 | 原生委托、资金、可卖量、T+1、费用、成交及权益到账 | simulation.v4与账户终态 |

准入可以解析规则版本、读取Parquet元数据和估算资源。这些工作只确认输入是否满足合同，不调用项目研究算法。流式消费报告实际行中的错误，例如重复分钟和非法价格。

同次准备和执行交接已经解析的对象。独立运行及恢复从持久计划加载。当前输入、实现或配置变化后重新准入，不用旧计划或旧Result代替新取数。

研究包可在 `spec/research.yaml` 的 `universes` 映射中命名股票池，每个值沿用 `{instruments, snapshot_id}` 结构。查询用 `universe_ref` 指向一个名称，也可用 `universe` 单独声明。冻结计划将相同的股票池保存一次，各查询的来源身份和 PIT 边界分别核对。

普通运行按包名和版本记录数值依赖的身份。严格审计和包含锁定留出节点的运行同时核对分发内容记录。报告打开结果时，订单等业务表按请求读取，LEAN 指标定义和数值共用同一次读取。

同一次只读准入按连接复用表与视图的对象清单。各请求仍按自己的筛选范围观察来源。数据库准入摘要的 `scope_statistics.queries` 和 `seconds` 只计实际执行的范围统计 SQL 及其耗时，其他准备工作独立计时。

### 覆盖证券与候选证券

数据覆盖由声明范围、证券身份、真实上市存续和历史来源决定。上市天数门槛、非ST、收益阈值、排名及持仓数量属于研究算法。

候选股票可以每天变化。实际持仓、未完成委托和已登记权益继续保留各自的数据依赖，不随候选删除。性能优化可以按需取报价，但不能只给当日候选交付账户管理所需数据。

执行金融快照按真实覆盖起点生成。选股收益窗口按算法声明计算。扩大物理覆盖不缩短历史窗口，不让新股提前满足原策略的历史条件。新股首发阶段使用当时有效的交易规则，不能套用普通交易日的限制。

### 分钟来源与时间范围

分钟准备使用明确的`--minute-data-root`。物理计划保存所选月文件、实际schema、来源修订和算子声明的扫描预算。scan、resample与LEAN消费同一计划。恢复检查实际来源与计划一致，不用下游默认预算重新生成另一份扫描计划。

同一请求由多个scan节点消费时，物理计划只建立一次。源文件、批次和执行资源预算取各节点允许的最小值，返回行数与能力绑定逐节点检查。预算较宽松的节点沿用共同的最小批次。

同一冻结日历内，会话展开按请求窗口、有效期、版本可见时间、交易日与时段定义复用。LEAN现货执行窗口和研究行情清单共用同窗口的会话结果，同时按各自的证券范围和退市可见时点生成交付内容。

QueryIR的`end_at`是半开区间终点，`as_of`是包含端点的可见截止。有效读取终点为两者共同限定的范围。分区引用、会话覆盖和运行日期沿用这一范围。预读下一日可以发生在后台，交给策略的数据仍必须在当前模拟时点可见。

现货执行窗口同时保存请求起止和真实交易会话起止。盘中启动只初始化当前账户，不补发过去的盘前事件。盘中结束记录当时的可见估值和未完成订单，不提前执行收盘撤单、盘后回调或权益登记。

真实收盘时按市场会话执行这些动作。盘中终态与完整收盘净值分别标明估值时点和口径。

<a id="strategy-protocol"></a>

### 算法与数据绑定

声明版本为`research-lean-native-strategy-v1`。`LeanAlgorithm`包含`language`、`entry_file`、`type_name`，对应封存源码中的实际算法类；Python入口为`.py`，C#入口为已构建的`.dll`。项目bundle通过`lean_algorithm`绑定入口。

`LeanStrategyDeclaration`包含算法、bundle身份、资产、频率、币种、`input_bindings`和`limits`。`LeanDataBinding`保存`binding_id`、`input_port`、`request_id`、`kind`、`resolution`和公开`columns`；日期来源另绑定经Catalog核对的`daily_time`与冻结交易日历。标准 kind 为 bars、event、universe 或 targets，Python 只读直连另支持 pit。初始化与单时间步分别使用`initialize_seconds`和`time_step_seconds`预算，节点继续受总资源预算监管。

算法实现原生Initialize、OnData、OnOrderEvent、Scheduled Events及其他LEAN生命周期方法，使用原生指标、Consolidator、Universe、History、SetWarmUp、Portfolio、OrderTicket、Chart和ObjectStore。选股可在算法内部运行，也可消费正式上游研究输出；准入不运行选股或交易。

普通数据绑定的`request_id`引用实际QueryIR。`kind=targets`直接绑定正式组合目标输入工件，`request_id`为null；其身份由真实上游节点和工件依赖冻结。

### 声明与输入

策略节点同时声明 `execution_backend=lean`、`claim_ceiling=bar_level_research_only` 和完整 `lean_runtime`。一分钟使用 `execution_model=lean_next_completed_close_v1`，日线使用 `lean_next_session_open_v1`，声明频率须与 bars 端口一致。策略声明的 `bundle_id` 必须对应已准入 bundle，输出端口为 `simulation: research.lean-simulation.v4`。

人民币股票使用 `asset_class=cn_stock`、`contract_kind=stock`、`price_scale=2`。ETF 使用 `asset_class=cn_etf`、`contract_kind=etf`、`price_scale=3`。现金金额均按人民币分记账。

ETF 的数量、结算和费用来自冻结的 `cn_fund` 规则。日线与独立开盘来源须在所用 Catalog 中声明并准入。

人民币期货使用`asset_class=cn_future`、真实合约与逐合约价格尺度，按完整历史会话处理夜盘。一个账户内多合约共享资金，同合约保留多空与今昨四桶。期货不使用现货snapshot。独立结算、规则、换月和风险合同见[中国期货执行](#lean-futures)。

输入为正式 `bars` 及可选 `signals`。历史规则来自冻结 `minute_scope`，各信号批保留核心可见时间，只交付消费时点之前的最新完整批次。现货的公司行动输入见[分红与送转](#分红与送转)。日线通过同一 data bundle 中的 `bars_request_id` 与 `open_request_id` 绑定同证券、同日期的完整 OHLCV 和独立 `session_open`。

### 统一可见性

订阅、History、预热、Universe和证券初始化共享已冻结来源及消费者时钟。完整日线按Catalog的next_session_open在下一交易日开盘可见；ResearchTradeBar保留原始ObservationTime和ObservationEndTime，EndTime表示可见时刻。原生History索引使用可见时刻，不能据原始报告期提前读取数据。

财报、公告和业务数据使用ResearchData，BindingId标识来源，Fields仅包含声明公开列。多来源订阅使用`binding_id:完整证券代码`区分同证券同频率数据。Universe读取相同可见服务，动态候选退出不删除真实持仓和已登记权益。独立研究时钟在冻结日历窗口推进，空证券池也继续处理账户与权益。

Python 直连查询见[Python 策略直读日级研究数据](#python-策略直读日级研究数据)。

现货算法调用 `NativeMarketLifecycle.AccountView(True)` 时，`unsettled_registration_codes` 列出已有正登记数量、现金尚未支付或股份尚未解锁的证券。算法可在调整分钟订阅时保留这些证券，覆盖卖清原股后仍有待交付权益的日期。

Python Universe 回调可从 `research_pipeline.lean_data` 导入 `read_fields`，一次读取同一来源、同一可见时点的全部业务字段。调用 `records, available_at = read_fields(rows, binding_id)` 后，按传入顺序读取字典列表。可见时间为带 `Asia/Shanghai` 时区的 Python `datetime`，保留微秒。空批次返回 `([], None)`。

需要对多行使用同一字段布局时，可调用 `groups, available_at = read_field_groups(rows, binding_id)`。每组包含字段名元组和对应的行值数组列表，行内值按字段名位置对应。分组沿用传入顺序，同一字段布局可以在多个分组中出现。可见时间和空批次规则与 `read_fields` 相同。

独立开盘来源只提供当时已知的Open，不包含当日尚未知的高、低、收和成交量。预读和缓存不改变消费者时间。AUDIT来源不能进入特征、信号或交易。

### Python 策略直读日级研究数据

将直接 DuckDB 来源声明为 `kind="pit"`，绑定研究端口、请求、业务列和已准入的日期规则。运行端从实际输入引用在 `strategy-input.json` 写入 `pit_sources` 来源描述。策略初始化时读取该描述并调用 `ReadOnlyPIT(self, sources)`。同一查询器使用一个只读数据库连接，`read(binding_id, start=..., end=...)` 返回 Arrow 表。日期参数可省略，可用于缩小声明区间。查询器在算法时钟和冻结日历范围内返回声明证券、过滤条件、顺序与数值类型。

直读适用于单日期可见的原始事实。开盘状态在当日开盘可见，收盘行情在下一交易日开盘可见，公告在公告日后首个交易日开盘可见，业务生效日期按当地零时处理。复杂修订和区间来源使用原有事件接口。策略在结束回调及异常清理时调用 `close()`。

原生分钟订阅、History 与交易共用 LEAN 进程内的 ParquetSharp 读取器。清单绑定实际文件、行组、研究证券和可见区间。研究域可以大于交易域，账户按交易域和实际会话消费行情。每次运行的 `lean/parquet-read.json` 记录各月物理读取次数、读取行数、逐日交易域行数和发给订阅的行数。

现货一分钟在 LEAN 内按交易日读取冻结计划的 `rules.parquet` 和 `parameters.parquet`，按规则实际可见时点处理日内修订，并保留最近已可见规则用于跨日估费。分钟行情覆盖与规则消费共同校验。`parquet-read.json` 同时记录规则读取次数和耗时。公司行动仍以除权日 09:30 已可见的前收参考价估值，策略通过已有声明明确请求所需规则类型。

日线、事件和 Universe 在引擎进程内按已准入的数据引用读取。订阅保留发布和修订过程，逐行以公告与修订中较晚的时点为可见边界。History 按消费时点选择当时的版本。组合目标在第一次订阅时读取并按证券索引，后续订阅共享索引。算法可使用 `ReadOnlyPIT` 在当前引擎时钟直接读取已声明的 DuckDB 字段。

`ReadOnlyPIT` 在同一只读连接上共享声明的证券范围。对可按单一可见日期裁剪的来源，连续短查询复用有界 Arrow 日期块，策略只能取得在当前引擎时钟和冻结范围内已可见的记录。宽区间或无法安全分块的查询按原范围读取。引擎日志的 `PIT read statistics` 按来源记录实际查询次数与耗时。

日期升序的 DuckDB 日频证券池订阅可在一次只读查询里取多个完整截面。对已限制证券范围、且主键能确定每个证券每日最多一条的来源，按证券数、估算行宽及已准入的行数、字节和内存额度选择窗口，每次最多 128 个日期。数据继续分 Arrow 批读取，按原来的行序、交易日历和可见时点交付。逐证券 History 沿用自己的读取范围。

正式 Qlib targets 按证券交付 `weight_ppb` 和 `batch_id`。完整批次覆盖全部声明证券，空组合各权重为零，算法收齐完整批次再下单。

<a id="结果与恢复"></a>
<a id="正式结果与恢复"></a>

### 执行与恢复

节点结果的 `preparation.stage_seconds` 记录 `runtime_verify`、`prepare`、`native_data_prepare`、`runtime_lock_write`、`execute` 的秒数。`preparation.daily_input_timings` 记录逐日输入耗时。

安装和源码同步成功后，安装根的 `rp-integration/runtime-audit.json` 保存引擎源码记录和完整文件 SHA-256。正式计划及 Result 的运行环境锁记录该审计身份、行为版本及启动路径。缓存采用上游 LEAN 提交、适配器行为版本、.NET 和 Python 依赖版本，以及配置和市场元数据的有效内容身份。

运行和恢复默认核对安装审计身份和关键文件内容，并检查 Launcher 入口目录新增的执行文件。关键文件包括引擎和插件、基础运行库、Python 包版本元数据、配置模板和主要市场元数据。独立运行及恢复会重新核验。同一次运行内，Windows 目录通知确认安装未变化时可以复用检查。关键文件或安装合同发生变化后，按当前安装重新准入。

研究使用安装目录内的自定义市场元数据时，沿用已发布的引擎和依赖身份，并单独计算项目元数据文件的 SHA-256。缓存按自定义市场元数据的有效内容区分，严格审计覆盖引擎、依赖及本次实际采用的元数据。

需要检查全部依赖的实际内容时，用 `doctor --lean-home <安装目录>` 复验安装凭证，或在运行命令上加 `--strict-audit` 复验冻结计划的安装锁。严格审计还会枚举全部依赖，逐文件验证 SHA-256，并检查完整依赖集合。

原生算法使用已安装的中国券商、成交和费用模型。这些模型在证券初始化或加入证券集合时检查并冻结，模型修改会在原位被拒绝。现货完整交易规则按实际消费的证券构建，行情仍检查当日历史规则覆盖。

冻结自定义交易时段和证券属性时，安装凭证同时绑定文件内容与解析后的业务身份。普通运行核对文件内容、关键二进制及该凭证；严格审计重新解析元数据并检查完整安装。跨进程加载计划时先核对冻结文件，只在严格模式重新计算完整查询和算子图的语义摘要。

Supervisor 直接启动 LEAN。Windows 在引擎开始执行前绑定 CPU 和 Job Object，宿主退出时回收全部后代。资源监督按秒采样。整个进程树受声明的内存、临时空间、CPU、累计时间、初始化initialize_seconds及单时间步time_step_seconds额度约束。

引擎退出码、正常完成状态和正式输出均满足后，节点才提交工件。

成功节点沿用现有 checkpoint 恢复合同。中断或失败的 LEAN 节点从该节点重新执行，先前成功的独立数据或研究节点可按原身份复用。算法内选股随该LEAN节点重新执行。修改引擎安装或桥接实现后须重新准入，不能继续使用旧成功检查点。

LEAN 的 Python 执行实现集中在 `research_pipeline.runtime.lean` 子包。更新 Python 执行实现后，用当前 Python 包重新准入。已有 C# 插件继续通过原入口加载。

<a id="minute_simulation"></a>

<a id="financial_simulation"></a>

<a id="spot_account"></a>

<a id="lean-执行"></a>
<a id="账户和金融规则"></a>
<a id="公司行动与持仓生命周期"></a>

## 现货委托、账户与公司行动

### 行情与规则

分钟策略声明 `interval_minutes=1`。行须原始未复权、已完成且质量通过。日线信号使用下一交易日已可见开盘价，一分钟使用后续完成分钟 Close 加声明滑点，成交仍受当根容量或参与率限制。规则按证券、交易日和实际使用时点选版，必需规则缺失、不支持或冲突时拒绝。历史市价许可、保护价、数量、资金、T+1 与停牌规则也适用于无涨跌幅阶段。规则与价格边界见[分钟规则](minute-rules-and-operators.md)。

`research_cost_assumption` 必须完整覆盖研究窗口并明确费用、滑点的币种、单位、数值与适用区间。它作为研究成本假设与交易规则、公司行动分别记录。

### 订单与中国市场模型

| 范围 | 当前金融模型 |
| --- | --- |
| 股票、ETF一分钟 | Market、Limit、MarketOnOpen；原生撤单和受规则检查的改单 |
| 股票、ETF日线 | 已可见日线决策后的Market开盘执行 |
| 人民币期货 | Market、Limit，DAY、IOC；显式open、close、close_today、close_yesterday |
| 股票数量与资金 | 历史申报格点、T+1；ETF按历史T+0或T+1；费用、保护价、涨跌停、滑点和容量 |
| 期货账户 | 真实Future、多空与今昨四桶、共享保证金、真实成交腿及独立结算 |

Order、MarketOrder、SetHoldings以及Framework执行模型生成的订单均经过中国Brokerage、Fill、Fee和BuyingPower模型。Ticket更新重新检查历史规则；期货改单要求先撤单再提交。ChinaOrderProperties支持人民币ProtectionPrice和含费BudgetCny；ChinaFutureOrderProperties须明确开平、期限及真实交易日截止时刻。

股票、ETF一分钟的普通市价单与限价单只在常规交易时段接受申报和改单，改单使用请求发生时的市场时钟。午休及收盘边界（例如北京时间 11:30 和 15:00）提交时，经纪模型直接拒绝，并保留原委托类型。需要盘前提交开盘单时，显式调用 MarketOnOpenOrder。

金融状态由引擎生命周期推进，不要求用户回调调用父类来更新T+1、费用或权益。公司行动在真实登记、除权、到账及可卖时点处理。应收股份不提供现金购买力或可卖量；真实持仓与应收同证券只占一个持仓名额。登记后卖出原股不取消权益。

项目算子可在 OperatorSpec 声明 JSON 参数 `strategy_worker_projection`，组包时用 `{"parameters": ["参数名"]}` 指定交给算法的项目参数。历史规则版本由引擎按当前决策时钟解析。现货算法可用 `NativeMarketLifecycle.QuantityForBudget(symbol, budgetCny)` 按当前可见报价和适用的历史数量、费用规则计算含费预算内的申报数量。

现货和期货算法可在正式执行期间查询已准入证券的订单规则。现货视图提供报价格点、人民币涨跌停价、市价保护要求、停牌、交收和四组申报数量规则。无涨跌幅限制时上下界为空。缺少当时适用规则或参考价尚不可见时，调用会报错。期货视图提供当前会话的交易日、报价格点、价格范围、保证金和费用。夜盘交易日按冻结会话解析，缺少会话或规则时调用会报错。

```python
from QuantWitness.Lean.Research import NativeMarketLifecycle

spot = NativeMarketLifecycle.CurrentSpotOrderRules(stock_symbol)
buy_step = spot.MarketBuy.Step
upper_limit = spot.UpperLimit

future = NativeMarketLifecycle.CurrentFutureOrderRules(future_symbol)
trading_date = future.TradingDate
tick = future.Rule.Tick
```

```csharp
using QuantWitness.Lean.Research;

var spot = NativeMarketLifecycle.CurrentSpotOrderRules(stockSymbol);
var buyStep = spot.MarketBuy.Step;
var upperLimit = spot.UpperLimit;

var future = NativeMarketLifecycle.CurrentFutureOrderRules(futureSymbol);
var tradingDate = future.TradingDate;
var tick = future.Rule.Tick;
```

确认退市生效后的剩余股份按零估值，保留数量和时点，不产生卖出现金；已登记现金权益继续交付。普通停牌和缺价不触发归零。

### 账户状态

股票和 ETF 均从声明的期初现金和空仓开始。只读账户区分现金、持仓、可卖数量、活动订单和已登记权益，金额买单未消费的预占从可用现金扣除。股票报价精度为 2，ETF 为 3，现金以人民币分记账。成交、费用和持仓以原生事件为准。

`slippage_bps` 用于按基点调整模拟成交价。`ChinaOrderProperties.ProtectionPrice` 是每股人民币限价，买价不得超过它，卖价不得低于它。现货策略在正式执行时可用当前可见的历史规则计算保护价。

```python
from QuantConnect.Orders import TimeInForce
from QuantWitness.Lean.China import ChinaOrderProperties
from QuantWitness.Lean.Research import NativeMarketLifecycle

properties = ChinaOrderProperties()
properties.TimeInForce = TimeInForce.Day
properties.ProtectionPrice = NativeMarketLifecycle.MarketProtectionPrice(symbol, True)
self.market_order(symbol, 100, asynchronous=True, order_properties=properties)
```

`MarketProtectionPrice(symbol, isBuy, mode="price_limits", cageBps=200)` 的默认模式在有界交易日返回买单涨停价或卖单跌停价，所选价格不符合历史格点时会报错。无界且强制保护时，按当前可见报价计算价格笼子。`cage` 始终计算价格笼子，默认宽度为 200 基点，买向上对齐、卖向下对齐历史价格格点，再裁剪至上下限内的有效格点。`required_only` 只在历史规则要求保护价时返回价格。用到价格笼子时，报价必须为正，`cageBps` 须大于 0 且小于 10000。

含费金额买单零成交且购买力不足时拒单。已有成交后，若剩余预算或现金不足最小申报量，引擎在当前时间步末发出原生撤单，并保留成交和费用。金额限价买单按自身限价及配置滑点估算可负担数量。DAY 到期撤单在订单及跟踪日志记录最后一次有效撮合拦截原因。

### 分红与送转

公司行动按时点推进公告可见、登记、除权、现金与股份到账及可卖。股票 `finance.STK_XR_XD` 使用供应商当前保存的历史行动，实施公告后首个真实交易日 09:15 可见，`addTime/modTime` 为维护时间。请求含 `note`，明确不向原股东分配的转增不产生持仓权益。ETF 按实际消费时点选择可见版本，保留原公告和修订；无法在生效后还原原版本或修订跨窗口更改生效日时拒绝。

现金红利按登记持仓确认，到账进入现金。整数股份到账前保留权益，到账后进入持仓，上市可卖前锁定。登记后卖出原股不取消权益。登记量使用登记时已可见的版本，之后的修订不反写历史登记。窗口开始前已除权的事件不产生初始应收。窗口前登记、窗口内除权的事件按空仓以零初始登记量处理。窗口内登记但窗口后除权的事件保留登记依赖，仅实际消费除权阶段时要求前收参考价。

现金红利按登记日持仓确认权益，付款后进入现金。整数送转分别按股份到账和可卖时点处理。应收红利、待到账和锁定股份使用当时可见价格估值。登记后卖出、跨日到账、费用和购买力使用手算对照验收。

普通送转允许真实到账日在登记日、早于除权日。原始到账日期保留，经济交付日取除权日与实际到账日较晚者，除权前不增加股份估值。登记日按收盘持仓确认权益；日频桥接把登记日到账映射到15:00，其余到账日映射到09:30，这是日频执行边界假设。新增股份按真实上市日开放卖出，不再作为当天买入重复锁定一天。

公司行动快照算子 `data.minute.adjustment_snapshot` 通过 `trading_calendar_request_id` 读取已准入的 `cn_market.trading_sessions` 请求。请求包含 `fld_cn_trade_day`，覆盖最早相关公告至研究窗口结束，保留完整交易日。版本选择、复权因子和金融权益都使用该日历，以实施公告后的首个交易日 09:15 为公告时钟。日历工件引用计入快照身份。未绑定日历的声明只接受能够由日线日期直接确认的情况，即公告次日就是交易日。

原始股票一分钟策略可将 `corporate_actions` 端口直接绑定到 `data.columnar.materialize`，并在算子参数 `stock_corporate_actions` 中声明 `action_request_id` 和 `calendar_request_id`。两个请求来自同一列式工件。行动使用覆盖完整冻结股票及执行窗口的 `cn_corporate_action.events`，日历使用覆盖相关公告至执行窗口末的 `cn_market.trading_sessions` 并投影 `fld_cn_trade_day`。两个请求均需按日期限定范围并保留完整事实，禁止过滤和限行。需要在期末保留窗口内已登记、窗口后除权的权益时，公司行动请求须包含这些除权日。该入口与 `snapshot` 端口互斥。

`stock_corporate_actions` 可声明同一权益合同的 `financial_missing_date_policy` 和 `financial_entitlement_exclusions`，实际假设进入正式结果。LEAN 从冻结逐日规则读取除权日 09:30 已可见的最高修订版前收，逐日表缺少对应记录时查询冻结通用规则。账户按正式公司行动推进登记、应收、到账及可卖，初始空仓的历史登记数量为零。复权研究可独立声明其输入。

先运行独立金融包生成市场规则的项目，可在策略包中使用 `data.minute.adjustment_snapshot_import@1.0.0`。导入节点声明 `published_snapshot` 来源凭证和其中的 `request_ids`，交付具有原工件身份的 `snapshot`。导入依据正式快照表追溯计算节点、合并节点和实际输入。源运行须成功发布快照表，并保留原计划、运行记录、实际依赖工件和已发布快照。目标计划须保留对应准入请求、研究时钟、种子和主只读数据库版本。无关研究请求继续走自己的只读数据路径，无需交给金融计算节点。策略仍按逐证券适用范围和市场规则核对复权及公司行动身份。项目组包可用 `research_pipeline.application.published_adjustment_snapshot.load_published_adjustment_snapshot` 生成来源凭证。

股票分钟研究可在该节点声明 `stock_open_state_request_id`，绑定完整交易日历及已准入的 `cn_equity.session_open_state` v2。开盘请求选择 `fld_equity_open_state_date`、`fld_equity_open_state_code`、`fld_equity_open_state_factor`、`fld_equity_open_state_pre_close`，覆盖各证券的股票分钟窗口。原日线请求继续提供窗口前的已完成日种子与历史收盘价。开盘原始因子从上海时间 09:30 生效，缺少开盘因子、窗口中间缺交易日或重复行时拒绝。共同尾部无行情时，快照覆盖截止到下一交易日开盘，后续时点无法消费该因子。上市首日使用当日原始因子，允许前收为空，适用起点最早为 09:30。停牌日使用当日开盘观测。

该股票快照的 `factor_source` 为 `stock_session_open`。复权段序列保留供应商因子精度，因子变更与纳入的公司行动分开记录。段中的除权参考价取原始开盘前收。成交使用原始行情，现金与股份权益按实际公司行动处理，申报及成交保护价使用已绑定的当日交易规则。开盘请求使用供应商当前历史版本，结果限研究观察。省略该参数时，股票和 ETF 仍可使用前日因子及当时可见公司行动构造快照。该参数仅适用于股票。

股票快照算子`data.minute.adjustment_snapshot`的`financial_missing_date_policy`默认为`error`，非零权益缺日期时拒绝。研究包可显式声明`omit_event`：派息日为空时不生成现金分红事件。红股或转增的到账日、股份上市日任一为空时，不生成对应送转权益事件。

现金、红股、转增分别处理，其他日期完整的权益继续执行。空金额和比例仍按零处理，非空但无效的日期与缺失来源继续拒绝。该参数不适用于ETF。

`omit_event`只改变账户金融权益，除权和PIT复权仍使用原始非零分配信息。参数随计划冻结并改变节点配置身份，正式Result的`limitations`记录忽略空日期权益的假设。收益和持仓不包含被忽略的分配，历史Result与检查点保持原身份。

也可显式声明`financial_missing_date_policy=sellable_date_receivable`：普通送转的实际到账日为空、登记日与除权日及真实上市日完整时，保留空源日期，除权后计入应收股份，上市日从应收一次结转为持仓。应收按当时可见价格估值，不提供现金购买力或可卖量；结转同时扣除应收，不重复增加净值。原股卖清不取消已登记权益。事件的`share_settlement_policy`记录该模型，数量事件的`pay_date`表示经济交付日，不是补填的源到账日；Result的`limitations`保存该假设。

登记股数为零的事件保留登记证据，零股份权益直接按零估值，无需订阅该证券。已有正股份应收仍按当时可见价格计价。

股票调整快照可显式声明 `financial_entitlement_exclusions`，按证据处理个别账户权益分量。列表每项记录字符串 `action_id`、`instrument_id`、`announcement_date`、`record_date`、`ex_date`、原每十股分配比例字符串 `source_ratio_per_ten`、原记录备注 `source_note`（可为空）、证据引用 `evidence_ref` 和决策 `disposition`（`omit_unresolved` 或 `verified_zero`）。`component` 可取 `cash`、`stock` 或 `transfer`。原日期对象 `source_dates` 在现金分量含 `cash_arrival_date`，在红股分量含 `stock_arrival_date` 和 `listing_date`，在转增分量含 `transfer_arrival_date` 和 `listing_date`。日期值可为空，且须与原记录对应日期一致。

决策随节点参数冻结，并按原事件身份、比例和源字段核对。来源补齐日期、修改比例或备注时，已有决策须重新核对。决策只影响指定的账户权益分量，同一记录中其他分量与原始除权复权继续执行各自规则。Result 限制列出事件、分量、决策及证据引用。

该模型不补齐缺失上市日、现金到账日或重整中原股东实际分配比例。未结转权益遇到下一次权益登记时，缺少受益资格依据则拒绝。普通送转出现零碎股份且没有真实分配依据时拒绝，不能下取整。策略通过`account.share_receivables`读取逐证券权益。

### 退市与尾部观察

现货策略参数 `lifecycle` 按代码绑定 `delisted_date`（最后存续日）、带时区 `available_at` 和 `source_ref`。从最后存续日次日起，在退市事实已经可见时停止交易，保留剩余数量并采用 `delisted_zero` 研究估值。已有登记现金权益继续到账。普通停牌、缺价、退出候选、会话缺失或请求末日不构成退市事实。归零不形成卖出成交或现金收入。

全部证券在请求终点前退市时，账户观察至请求终点，仅推进已可见的生命周期和权益。终点观察不增加交易会话、不调用策略。结果保留实际估值时点和原逐日账户。退市板块交易及清算收入未模型化。未退市证券缺少必要估值来源时报告证券、日期和缺失项。

### 设计依据

- LEAN把Universe Selection放在算法执行中。证券退出候选后，已有持仓或未完成订单仍需要数据订阅。见[证券池](https://www.quantconnect.com/docs/v2/writing-algorithms/universes/key-concepts)。
- Qlib由策略按交易步生成交易决定，再交给执行组件。见[组合策略接口](https://qlib.readthedocs.io/en/latest/component/strategy.html)。
- Backtrader按时间交付行情，推进订单和账户，再调用策略，选股或信号不是配置准入。见[Cerebro执行流程](https://www.backtrader.com/docu/cerebro/)。
- 退市后的登记与转让有独立安排，不能把摘牌等同于股份消失。见[关于退市公司进入退市板块挂牌转让的实施办法](https://www.sse.com.cn/lawandrules/sselawsrules2025/stocks/mainipo/c/c_20250516_10779154.shtml)。
- 非活跃市场资产需要有依据的估值方法。最近成交价不能无条件代表当前公允价值。见[证券投资基金估值业务指导意见](https://www.csrc.gov.cn/csrc/c101896/c1039133/content.shtml)。

<a id="lean-futures"></a>

## 期货会话、结算与风险

### 输入与可见时间

策略声明使用`research-lean-native-strategy-v1`、`asset_class=cn_future`，证券使用真实合约代码、人民币和`contract_kind=future`。历史日历及规则通过包内`minute_scope`冻结。合约必须有明确品种代码、交易所、上市与最后交易日、主动退出截止、乘数、价格尺度和tick。不以连续代码作为成交证券。

每个合约按自己的完整会话解析`trading_date`。夜盘、午夜、午休和节假日前后的会话均由冻结日历确定，不能把自然日当作交易日。行情按交易日交接，跨自然日读取相邻必要分区。会话与规则预读不改变策略可见时间。

会话所属交易日必须位于上市日至最后交易日的闭区间内。上市日的前一自然日夜盘按所属交易日判断。不同合约可以有不同的会话日期集合。日线与独立结算只读取当天实际有会话或结算事实的合约。

日线绑定`bars_request_id`与`open_request_id`，完整OHLCV按下一会话开盘可见，执行只使用独立 Open。一分钟使用后续完成 bar，不绑定现货公司行动快照。

结算可使用冻结规则中的逐日事实，或通过`settlement_request_id`读取正式列式输入。一分钟的独立结算来源使用`futures: data.columnar-bundle.v1`端口，日线与行情共用bars列式来源。

结算价保留所属交易日和实际可见时间。供应商记录缺少逐条发布时间时，采用当前研究可见性假设。假设为`next_session_open_after_1700`：在该交易日17:00之后的下一实际会话开盘消费。

AG常规会话为当晚21:00，IF为下一交易日09:30。节假日由日历决定。末日延长只结算观察时钟，不开放新交易。

该口径是明确的研究可见性假设，来源声明须保留。

保证金、手续费、涨跌停及平仓桶顺序同时按生效区间与可见时间选版。费用分别声明开仓、平仓、平今的每手分金额和名义金额ppm。NULL不能自动视为零费用。

结算派生的参考价与涨跌停不能早于依赖结算的可见时间。规则缺项、错期或尚不可见时拒绝该合约窗口。

输入准备通过规则解析器的合约、规则类型及生效日索引收集盘中变更点，保留日内可见版本。会话与结算交付键在运行内一次按日建立索引。每日只读取对应分组。

结算交付区间从当天账户最早会话起点开始，到下一交易日最早会话起点结束，左闭右开。末日保留未来只结算尾段，各合约实际结算可见时间保持不变。

### 持仓与账户

原生LEAN Future和CashBook保存唯一生产状态，C#规则插件管理long/short × today/yesterday四桶。近月净仓为零仍可同时有多空持仓、浮盈亏和保证金。数量以手计，名义金额为手数×价格×合约乘数。

| 字段 | 口径 |
| --- | --- |
| cash | 已结算余额，包含费用、平仓盈亏和已发布逐日结算 |
| unrealized_pnl | 各方向与今昨桶相对结算基价的未结算盈亏 |
| equity | cash + unrealized_pnl |
| margin | 各合约、多空方向分别累计的持仓保证金 |
| frozen_funds | 活动开仓订单冻结的保证金和费用 |
| available_funds | equity − margin − frozen_funds |

正负浮盈均进入本研究购买力。不提供锁仓或跨合约组合保证金优惠。价格保持合约精度，现金转换按人民币分处理。

正式结算将浮盈亏划入现金并更新基价，随后平仓只确认新基价之后的盈亏。今昨迁移发生在交易日边界，午夜不迁移。

### 委托与风险

期货仅接受显式手数和撤单意图，支持`market/limit`与`DAY/IOC`。买开增加多仓，卖开增加空仓。卖平减少多仓，买平减少空仓。

`position_effect`为`open`、`close`、`close_today`或`close_yesterday`。普通close按冻结的`close_priority`拆腿，每腿使用对应费用。超平拒绝，反手需要明确的平仓和开仓。

提交时冻结开仓资金或可平桶。部分成交仅消费实际份额，撤销、拒绝和过期释放剩余预占。市价开仓按当时可见涨停价估计最大冻结资金。多合约按固定事件顺序竞争共享余额。

`funds_policy=reject`在开仓资金不足时拒单。`resize`将开仓缩为能够覆盖保证金与费用的最大整数手，结果同时记录请求和提交手数。市价单的`protection_price`按合约tick验证。买入成交不高于保护价，卖出成交不低于保护价，未满足时保留真实未成交状态并遵守DAY/IOC期限。

一分钟成交使用后续完成bar的Close加声明滑点，并满足tick、涨跌停、限价及参与率。同合约订单共享当根容量。限价不满足候选价则不成交。

日线使用下一合格会话的独立Open，采用明确的无即时容量约束研究假设，不读取当天H/L/C/V。IOC在首次合格机会后取消余量，DAY在所属交易日结束过期。

可用资金为负时取消策略活动订单、等待释放并暂停策略交易。风险减仓按每手释放保证金降序、合约、方向和昨仓优先执行，数量计入平仓费用。风险订单通过真实后续合格行情成交。

无量或涨跌停不伪造成交。日线开盘前已可见结算和规则可以触发随后开盘的风险订单，开盘后触发的订单等下一次开盘。风险状态跨DAY过期保留，缺口解除并撤销剩余风险单后才在后续决策恢复策略。

风险减仓使用当前可见行情判断成交机会。如果已有风险单受阻，系统检查其他持仓是否可减。阻挡原因包括涨跌停和零容量。若其他持仓可减，系统先撤销受阻单。等待剩余平仓预占释放后，系统按固定顺序提交下一项。部分成交后按实际剩余风险缺口计算数量，不把未成交平仓量视为已释放保证金。

日线尚无当前开盘行情时，已知结算或规则仍可触发待执行风险单。尚无行情不视为零容量。实际成交继续遵守开盘前后资格和DAY过期规则。

### 换月与到期

可选`roll_plans`保存`plan_id`、`old_instrument_id`、`new_instrument_id`、`direction`、正整数`quantity`、`available_at`、`start_at`、`end_at`。同规格合约按1:1手数迁移，计划仅在可见且进入窗口后执行。开始退出后取消旧合约增仓，旧合约只减仓。

新腿可下数量为`max(0, 实际累计平旧 − 实际累计开新 − 活动新腿未成交预占)`，并受总手数和共享资金限制。旧腿部分成交、资金不足或无量允许留下真实敞口偏离。动态主力选择应使用此前已完成行情形成当时可见映射。不能默认当天供应商主力在开盘前已知。

主动退出截止是明确研究参数，与交易所或经纪商强平时刻区分。截止前通过合格行情平仓。截止仍有仓则失败。末尾要求订单终结、必要结算齐全、权益和可用资金非负、风险缺口解除，才可发布成功Result。

期货范围受已准入的合约、日期、会话和规则共同限定。账户从空仓开始，跨日仓位由本次运行产生。真实行情加研究保证金或费用假设只能支持相应研究观察。当前不模拟实物交割、期权、实盘、Tick、盘口队列、多币种或组合保证金优惠。

<a id="lean-futures-results"></a>

<a id="lean-native-results"></a>

## 结果与金融计算

<a id="lean-正式输出"></a>

### 正式表与归档

`research.lean-simulation.v4` 的八张执行表使用业务列式 Parquet。空表保留列定义，交易日为日期，事件时间带 UTC 时区，金额和价格使用十进制定点数，明细及估值保留有类型的嵌套列。

| `lean/` 下的表 | Schema ID | 内容 |
| --- | --- | --- |
| orders | `research.lean.orders.v4` | 原生订单与订单事件，保留订单ID、状态、实际时间和数量 |
| intents | `research.lean.intents.v4` | 显式策略意图和关联订单，无意图时为空 |
| daily | `research.lean.daily.v4` | 每个交易日的实际账户快照、估值时间与已结算范围 |
| trace | `research.lean.trace.v4` | 原生订单请求及响应、订单事件和算法生命周期 |
| fills | `research.lean.fills.v4` | 实际成交腿、今昨桶、费用、已实现盈亏和规则引用 |
| positions | `research.lean.positions.v4` | 多空方向×今昨桶的持仓快照 |
| account_events | `research.lean.account_events.v4` | 实际账户变化、原因、所属交易日和可见时间 |
| lifecycle | `research.lean.lifecycle.v4` | 资金预占与释放、结算、风险、换月及订单/合约/计划引用 |

八张表来自同一策略节点的 `simulation` 端口。现货 fills 保存实际逐笔成交，positions 保存账户事件发生时的持仓，daily 保存每日执行终点的账户快照。现货指标沿用 orders 中非零 quantity 的 Filled/PartiallyFilled 事件。发布时 Python 顺序读取每份引擎流水一次，写 Parquet 的同时计算指标。

现货 lifecycle 保存已确认退市后的零估值记录。account_events 可保存 terminal 尾部账户观察，不保证为空。开盘涨幅前两名2025-10-01至2026-09-30正式Result保存23条退市lifecycle记录，均为零持仓数量，account_events为0条。这两个数量是该Result的事实，不是所有现货运行的固定表形状。

指标表为 `research.lean.metrics.v2`，路径 `lean/metrics`，指标引用为 `project.lean.{指标名}@2.0.0`。指标表保持显式列 `metric_ref/value/unit/sample_start/sample_end/sample_size/status/definition_json`。指标定义和实际生产端口随计划冻结。

trace 保留请求时间、请求状态和响应变化，包括预交易拒绝、终态后改单和撤单、无效订单号以及重复撤单。是否被拒绝以 `response_is_error` 为准。费用与成交次数来自实际成交，订单按原生 OrderId 去重。

公司行动登记数量为零且对账户无影响时，该阶段不进入正式 lifecycle。有登记权益的登记、除权、应收、到账及可卖阶段均保留。零登记后发生的除权如果影响当时持仓估值、股份应收估值或开放委托，同样保留。

正式表可用 SQL 选择、过滤及汇总。现货日终持仓按 `instrument_id` 关联同一行的 `valuation_marks`，每只证券的估值来源只保存一次。分钟与日线都使用这组结果列。文件路径可从正式 Result 的 `result.json` 中按表的 `files` 取得。

费用按分保存。持仓成本、浮盈亏和账户权益等计算结果根据整列的实际整数位和小数位以 Decimal128 无损保存。若同一列同时含有大额和极小尾数，所需总位数超过 38 位，该列使用 Decimal256。DuckDB 1.5.5 将这种宽列映射为 DOUBLE，精确对账时用 PyArrow 读取该列。其余列继续使用自身的类型。

```sql
SELECT trading_date, instrument_id, sum(quantity) AS quantity_sum, sum(fee) AS fees
FROM read_parquet('tables/lean_fills/*.parquet')
GROUP BY trading_date, instrument_id
ORDER BY trading_date, instrument_id;
```

上例按证券汇总表中原始成交数量。期货的 `quantity` 是正整数手，净方向需要结合 `direction`、`position_effect` 及成交腿判断。

正式Result同时封存`lean/native-output/`下的LEAN结果、图表、运行配置和日志，以及`lean/storage/`中的ObjectStore、`lean/strategy-source/`中的算法源码。`lean/native-support.json`列出实际封存入口。原生算法终态写入`algorithm-state.json`，内容为算法身份与终态信息；持久算法数据使用实际ObjectStore，不构造另一套Python策略状态。

支持文件包括 `lean/account.json`、`lean/algorithm-state.json`、`lean/runtime-lock.json`、`lean/strategy-input.json`，以及引擎终态和 Launcher 摘要。迁移、归档和清理时，正式 Result 与计划、实际输入工件、行情来源、规则、公司行动和信号引用一并保留。

### 估值与收益

日线按最新可见价格估值。有当日可见 Open 时用 Open，缺失时用已知历史价格，除权沿用公司行动口径。账户保留 `equity_semantics`、`valuation_at` 与各证券的 `valuation_marks`。日线指标采用 `daily_latest_visible_mark`。分钟完整收盘和盘中终点分别为 `session_close_mark` 与 `execution_window_mark`，指标频率为 `daily_execution_window`。应收、待到账及锁定权益用当时可见价格估值。指标记录盘中首尾日期的比较限制。

### 账户和成交字段

期货 daily 包含 `account_id`、`asset_class=cn_future`、`date`、`trading_date`、`cash`、`unrealized_pnl`、`equity`、`margin`、`frozen_funds`、`available_funds`、`valuation_at`、`settled_through` 和 `equity_semantics`。其中 C 为现金，U 为浮盈亏，E=C+U 为账户权益，M 为保证金。F 为活动委托冻结资金，A=E−M−F 为可用资金。

当前期货 daily 与终态账户使用 `equity_semantics=latest_visible_mark_not_session_close`。估值使用当时已可见的行情或结算事件。字段不能解读为同交易日收盘价净值。

fills 保存 `account_id/order_id/fill_id/leg_id/instrument_id/direction/bucket/position_effect/quantity/price/price_scale/multiplier/fee/realized_pnl/rule_reference/at/trading_date/event_sequence`。quantity 是正整数手。买卖与开平方向由 direction、position_effect 表达。

price 是报价数值，price_scale 保存价格精度，不能把 price 再按尺度除一次。名义成交额为 `quantity × price × multiplier`。

同一笔原生成交可拆成多个今昨仓腿：费用与名义金额按各腿相加。成交次数按唯一 fill_id 计，leg_id 必须唯一。订单数按原生订单ID计，不能从净持仓变化推算费用或成交数量。夜盘成交按显式 trading_date 归属，不按 at 的自然日截断。

account_events 保存本页的六个账户值和 `reason/available_at/trading_date/event_sequence`。positions 按 `instrument_id/direction/bucket/event_sequence` 保存当次真实持仓，direction 为 long/short，bucket 为 today/yesterday。净仓为零不抵消双向保证金。lifecycle 保留 kind、实际时间及 detail 中的订单、合约和计划引用。

现货 orders 的 quantity 是本次事件的带方向成交增量，price、fee 分别是实际成交价格和该次费用。同一 order_id 可有多次成交，随后以 Invalid 或 Canceled 结束余量。汇总同时依据累计非零成交和最终原因分类。分类包含 6 类：

- 部分成交后剩余含费预算不足。
- 完全未成交且预算不足。
- 历史规则拒单。
- 其他无效终止。
- 撤销。
- 到期撤销。

原生终态不撤销此前成交，不应把所有 Invalid 统称非法单。

### 期末结算观察与收益归属

daily、account_events 和 `lean/account.json` 保存真实发生时点，不改写历史资金。末交易日的结算可在下一实际会话才可见。这个仅结算观察尾段不增加收益样本交易日，也不开放策略和新成交。

研究消费者从末交易日的 settlement/terminal 账户事件或正式终态账户提取最终 E，构造研究权益投影：

- research_equity：研究收益使用的权益，末日包含观察尾段最终 E。
- research_valuation_at：该研究权益的真实估值时刻，可晚于收益归属日。
- research_margin、research_frozen_funds、research_available_funds、research_settled_through：同一研究估值时点的资金与已结算范围投影。

投影只供指标和报告消费，不改原始 equity、cash、available_funds、valuation_at 或 settled_through，不向策略交付。终态账户必须仍归属末交易日。终态文件与 terminal 事件权益冲突时拒绝消费。

现货的退市尾部观察使用独立terminal时钟。只推进已可见的生命周期和公司行动，不开放策略、新委托或成交。研究投影承接正式终态账户的research_equity、research_cash、research_valuation_at与估值来源，原daily不改写。

分钟尾部消费截止遵守end_at排他、as_of包含端点。日线日期范围的结束日包含当日。指标和报告使用同一研究权益及同时点现金，保留实际估值时间，观察尾段不增加交易日数。

例如，期初100000元，首日原日终E=100098，次日原日终E=100097，下一会话结算后E=100117。两日研究收益序列使用100098、100117，累计收益为0.117%。原次日现金100107、可用资金99990及其15:00时点保持原值，研究权益实际估值时间保存为次日09:30。

### 指标口径

收益、回撤、波动与夏普基于 E，包含首日收益。年化按252个交易日，夏普无风险利率为0，收益平坦时记0。期末观察不增加交易日数。

权益归零后，无外部注资的零权益日继续计入样本。存在保证金或冻结资金占用的零权益期货状态不能形成有效资金占比。

| 指标 | 期货口径 |
| --- | --- |
| fee_total | fills 的实际成交腿费用之和 |
| gross_traded_notional | 各成交腿正手数×价格×乘数之和 |
| fill_count | 唯一fill_id数量，多腿拆分不重复计次 |
| filled_order_count | 有实际成交腿的唯一order_id数量 |
| order_count | orders与成交腿所关联的唯一原生订单ID数量 |
| turnover_mean | 按trading_date汇总的双边名义成交额÷2÷当日期初研究权益，再求日均 |
| margin_utilization_mean | 日均M/E，使用对应研究估值时点的保证金与权益 |
| capital_utilization_mean | 日均(M+F)/E，包含委托资金冻结 |

现货沿用原生 orders 的实际成交事件，成交额为绝对成交数量×价格，capital_utilization_mean 继续表示日均非现金权益占比。现货没有期货保证金使用率指标。期货现有14项共同指标加保证金使用率，共15项。现货14项。

回撤以包含期初资金的运行峰值计算。成交费用已计入账户权益，报告不重复扣除。指标定义、单位、样本范围及交易假设随 Result 留存。

### 正式报告

HTML报告展示净值、回撤、成交和费用。现货报告还包含「执行摩擦与委托终态诊断」，按原生订单事件区分完全成交、金额单已有成交后尾款不足、部分成交撤单、零成交撤单、拒单和其他状态。未完全成交原因按引擎消息归类，没有消息的订单单独计数。分笔成交比例以有成交订单为分母，持仓活跃日按非现金权益占比高于 1% 计算，平均仓位利用率只统计这些日期。

单一 LEAN 仿真 Result 可以直接生成 HTML。默认预算为 200 万行和 512 MiB，可用正整数 `--max-rows`、`--memory-mb` 覆盖。

```powershell
python -m research_pipeline report --result '<Result目录>' --output '<新报告.html>' --format html
```

包含多组仿真表或模型研究输出时，用 `--request` 显式指定 Result ID、表与预算。显式请求与两个预算参数互斥。模型 HTML 报告还须指定评价范围。

```json
{
  "contract_version": "lean-research-report-v2",
  "result_id": "<正式Result ID>",
  "tables": {"daily": "lean_daily", "orders": "lean_orders", "intents": "lean_intents", "trace": "lean_trace", "fills": "lean_fills", "positions": "lean_positions", "account_events": "lean_account_events", "lifecycle": "lean_lifecycle", "metrics": "lean_metrics"},
  "budget": {"max_rows": 100000, "memory_bytes": 268435456}
}
```

```powershell
python -m research_pipeline report --result '<Result目录>' `
  --result-store '<Result存储根>' --format html --request '<报告请求JSON>' `
  --output '<报告HTML>' --summary
```

`integrations/lean/accept.py` 按实际 Result 中的 schema 匹配九张表。报告按业务列读取 Parquet，内存预算计算实际投影的 Arrow 批次和终态账户文件大小。现货账户事件按 `reason = 'terminal'` 下推，只读取尾部估值所需记录。期货读取按顺序发生的账户事件，核对结算和终态。公开 ETF、期货和 Qlib 组合示例的指标引用为 `@2.0.0`。

期货报告同时展示保证金、可用资金、收益归属、实际估值时间、四桶持仓、成交腿、结算、风险、换月及账户事件。报告读取正式 Result，不重跑撮合或结算。

现货收益归因使用正式 orders、daily.positions、终态 account 和公司行动快照。计算公式为：

```text
净收益 = 卖出金额 - 买入金额 + 持仓市值变化 + 现金分红到账
       + 应收及待到账股份权益变化 - 显式费用
```
逐日、月度与证券贡献按同一恒等式汇总，尾部账户实际估值时间单独保存。扣显式费用前的贡献仍含实际成交价格中的滑点，不能称为无滑点收益。拒单与撤销只报告事实数量，不推算反事实机会损失。

<a id="当前限制"></a>

### 已知限制

- 当前执行精度为 `bar_level_research_only`。适用范围为已准入的人民币股票、ETF 或期货，正式端到端真实引擎接入仍在验收。编译、组包和内存模型测试是不同层面的证据。
- Stop、StopLimit、TrailingStop、未声明的有效期、混合资产账户、信用和融券、live 或 QMT 不在当前支持范围。个人红利税、非整数股份分配及其他公司行动类型需要独立合同。
- LEAN 节点失败后整体重新执行。成功节点按冻结身份恢复。正式 Result 只读，报告失败时接续报告即可。仅含通用到期消息的历史 Result 按到期撤单归类。
