# 分钟研究范围、市场规则与算子

- [项目证券、日期与冻结来源](#minute-project-scope)
- [市场规则和价格边界](#minute_market_rules)
- [随包参考范围及来源证据](#minute_reference_scope)
- [分钟算子、特征和标签](#minute_operators)

研究声明及术语见[文档导航](index.md)。归档和直接输入使用相同的 Catalog 与 PIT 准入。

<a id="minute-project-scope"></a>

## 项目证券、日期与冻结来源

<a id="自有证券与日期"></a>
<a id="项目a股范围"></a>
<a id="使用顺序"></a>
<a id="开始前"></a>

### 来源与覆盖

发布制品身份和项目请求覆盖分别校验。随包 v1 规则、日历及发布锚点保持严格校验。项目使用显式 v2 合同，继续绑定已发布能力身份。能力身份说明框架支持的协议，项目来源材料说明本次证券和历史区间。

项目股票和 ETF 可为证券的明确覆盖区间声明空 `trading_dates`。应以当时可见的证据证明区间内无交易会话，例如证券尚未上市。空列表与生效范围、可见时点、时段模板、证券及来源证据一起保存并参与日历身份计算。准入逐日核对政策覆盖和可见版本，空日期范围不会生成会话，也不需要逐日成交规则。缺失证券政策、日期覆盖中断或政策在消费时点尚不可见仍会拒绝。已发布 v1 日历和项目期货政策要求交易日期非空。

| 对象 | 合同版本 | 项目要求 |
| --- | --- | --- |
| 日历 bundle | `minute-project-session-bundle-v2` | 完整政策版本、能力绑定及来源证据 |
| 日历政策 | `minute-project-session-policy-v2` | 证券分类、有效期、交易日、时段、available_at及前序版本身份 |
| 规则 bundle | `minute-project-rule-bundle-v2` | 完整证券分类、来源、历史规则版本及能力绑定 |

请求覆盖检查直接读取已选日历版本的时段边界，同日相同模板复用已解析时段。不为覆盖检查构造完整交易会话。策略调度仍逐证券核对共同交易时段，并按每个交易日的真实时段检查定时事件。

每个日历版本须有能力清单之外的来源证据。同证券政策版本连续绑定前序版本，证券分类保持一致。各证券、规则的修订从1连续保留。

请求可使用来源的一部分，原始bundle和完整修订链保留在计划及持久输入中。消费者引用同一来源，不裁剪成最后一版。

规则 bundle 中唯一的 repository_snapshot 来源，其 locator 以 `#<完整日历bundle_hash>` 结尾，绑定同一份日历。金融快照继续使用已有内容身份机制。

### 项目声明

项目把完整日历和规则写入包内命名输入，节点只声明 `minute_scope` 小引用。输入固定保存在 `minute-scopes/<name>/`，包含 manifest 和 Parquet 文件。完整历史记录保留，重复时段和规则参数共用模板。引用含输入名和现有日历、规则身份，不接受任意外部路径。

新进程加载冻结计划时，先核对计划和实现，再按批读取规则表并重新核对完整规则与日历身份。规则表按固定列顺序还原，重复参数字段共用编码片段。只有表结构、历史版本及来源绑定均核对通过后，才交付分钟范围及扫描计划。替换规则参数或日历内容会触发拒绝。

```python
from research_pipeline.domain.minute_scope_input import write_minute_scope_input

def attach_scope(package_root, spec, calendar, rules):
    reference = write_minute_scope_input(
        package_root, name="market", calendar=calendar, rules=rules,
    )
    for node in spec["graph"]["nodes"]:
        if node["operator_id"] == "research.bars.minute_resample":
            node["parameters"]["minute_scope"] = reference
        elif "strategy_declaration" in node["parameters"]:
            node["parameters"]["minute_scope"] = reference
            node["parameters"]["rule_bundle_hash"] = rules.bundle_hash
```

calendar、rules是已构建的 SessionPolicyBundle 和 MinuteRuleSnapshotBundle。项目策略节点同样声明 minute_scope。多个行情分支按各自请求范围检查。同名输入必须绑定同一完整来源。

同次包加载中每个命名输入读取一次，准入直接消费已加载对象。计划封存输入文件。运行加载计划时恢复对象，节点之间传小引用。

Workspace 初始化和参数变体复制完整输入。正式结果保留输入版本及持久位置，生产消费者按当时可见时间选择规则并执行金融计算。

准入先检查声明结构、查询窗口、因果接线和结果合同，再检查完整规则覆盖。覆盖检查按证券和规则类型建立有效日期索引，直接定位当天候选版本。规则类型集合只整理一次。索引保留完整修订流，日内新可见版本、有效区间冲突和不支持状态仍按消费时点判断。

QueryIR继续显式声明证券、带时区的分钟起止范围、raw行情及预算。日历的policy_id须与Catalog中的资产族session policy引用一致。仿真只依据其bars输入分支定位请求，不把公司行动等辅助分支的查询当成行情范围。

修改项目声明后仍执行 `package lint → package admit → run → report`。Catalog Lock、来源绑定、漂移证明、完成bar与PIT门禁仍适用。输入快照也走同一门禁。

### 历史可见性

- 日历覆盖请求涉及的自然日期。交易日列表明确交易与非交易日。每个交易会话选用当日最早时段开始前已可见的版本。当日公布的后续修订不改写已经开始的会话。
- 制度、上市状态、ST、停牌和费用按有效区间、可见时间选择。规则区间内的修订可见边界也纳入覆盖检查，不能跳过中途缺失或不支持的版本。
- 有涨跌停的交易日，前收盘价、涨跌停值及其有效区间须逐日声明，前收盘价在消费时点已经可见。长期适用的制度参数可使用较长有效区间。无涨跌幅限制阶段沿用既有unbounded合同，不伪造价格上下界。
- 复权和公司行动须声明来源身份。运行时继续核对目标实际消费的PIT复权快照、公司行动载荷和规则绑定。填写摘要不能替代实际事实，空列表不能单独证明无公司行动。

新分钟范围将低频制度规则和现货逐日参考分别保存为 Parquet。普通交易日每只证券一行，前收、涨跌停、ST、停牌和交易状态使用独立列。各组独立记录可见时间与修订，日内有新增版本时增加该证券日的记录。

使用 `write_minute_scope_input(..., coverage_requests=[...])` 时，每个覆盖请求声明 `instruments`、`start_at` 和 `end_at`。发布时完成覆盖核验，把覆盖范围和 Parquet 文件内容绑定到声明的 `rule_coverage_digest`。后续同范围准入核对冻结输入后沿用该证明。范围变化需要重新检查。

一分钟行情归一化、复权和LEAN执行均消费同一冻结日历。分钟源批在65536行内合并处理，每行仍按所属历史交易时段检查。输出保持声明的批大小和紧凑缓冲区，interval_minutes固定为1。

冻结计划清单绑定已准入的分钟范围文件。普通运行核对各 Parquet 文件摘要，并按算子需要解码日历与规则。启用 `--strict-audit` 或运行 `doctor --run-root` 时，还会完整复验规则版本、日历来源和语义身份。缺少文件摘要的旧分钟计划需要重新准入，可以继续使用原研究包。

正式计划保留完整日历。生产消费者核对交易日、会话、时段和DAY到期，开发用例覆盖跨日、临停和规则版本边界。

### 已知限制

现行项目 v2 面向参考窗口之外的 A 股研究。ETF、指数和期货按各自已发布的来源及覆盖合同准入。这里的声明能力不附带新增全市场历史数据，也不会采集或写库。金融规则的覆盖在准入时完成，仿真复用冻结范围证明，逐笔判定仍使用实际消费时点。

<a id="minute_market_rules"></a>

## 市场规则和价格边界

<a id="处理规则"></a>

### 合同与身份

当前机器真相位于 `src/research_pipeline/domain/rule_snapshots/minute_reference_rules.v6.json`，由 `MinuteRuleSnapshotBundle` 严格读取。规则 ID 中的 `cn_fund` / `cn_futures` 是稳定外部标识，规则载荷内的资产类别统一使用 `cn_etf` / `cn_future`。bundle 固定包含：

- `capability_binding`：绑定 `domain.minute.market_rule_snapshots` 与当前平台分钟能力 manifest。
- `instruments`：标的、资产类别、交易所、可交易角色和范围元数据摘要。
- `sources`：来源类型、定位符、发布日期和声明上限。
- `rules`：规则 ID、标的、revision、有效期、可见时点、来源、参数或稳定拒绝原因。
- `bundle_hash`：规则值、有效期、可见期、来源、标的分类任一变化都会改变发布摘要。

Python新建`MinuteRuleSnapshotBundle`时可省略`bundle_hash`，构造器在完整内容校验后一次生成身份。读取JSON或列式工件必须提供原身份并核对。修改已有对象时保留的原身份也必须匹配当前内容。

大范围股票或 ETF 的规则可通过 `write_columnar_minute_scope_input` 发布。按证券和交易日排序的 Arrow 批次记录生命周期、参考价与涨跌停、停牌三组逐日规则，低频区间规则和共享参数另存。三组可以各自声明来源、可见时点和修订。同一证券同一交易日有多条修订时依次保留，按实际消费时点选择可见版本。

发布时一次验证声明的证券、时段、修订流和价格边界。普通单版本逐日数据按列检查，有盘中修订或重叠区间时按证券复用时点解析。新输入的 `rules_hash` 由规则元数据、日历身份及实际 Parquet 文件摘要共同确定。计划冻结原文件，准入可以复用同口径下的已验证覆盖。变更文件或覆盖声明后需要重新准入。历史 Result 保持只读。


列式加载在本次调用内共享重复的规则身份文本、来源元组和不可变标量参数键值对。避免年度规则把相同内容展开为数百万份对象。共享保留布尔、整数、浮点及正负零的区别。嵌套列表和对象独立加载，完整规则身份与PIT检查继续执行。

`MinuteRuleResolver`按证券、规则和有效日期取候选，排除尚不可见的修订，在同一有效区间选择已可见的最高revision。可见区间冲突、缺失、不支持或没有当时可见版本均拒绝，不使用默认值。

逐日参考规则用 Arrow 批次检查。来源可在交付行情的过程中追加公司规则和参数。写入器按证券检查版本、来源和交易日覆盖，压缩写盘时对实际字节计算摘要；延迟交付的规则按输入结束时的完整版本集核对。发布后以只读文件交接列式载荷。

### 现货价格参考与独立上下比例

现货`price_limit_mode`为`bounded`、`unbounded`或`suspended`。有界模式支持两种互斥声明：

- 前收对称简写：`reference_previous_close_units`与`price_limit_ratio_ppm`。上下比例相同，比例为正整数且小于1000000。
- 显式声明：`reference_price_kind`、`reference_price_units`、`price_limit_up_ratio_ppm`与`price_limit_down_ratio_ppm`四项必须完整。参考类型为`previous_close`或`issue_price`；上涨比例为正整数，下跌比例为正整数且小于1000000。1000000 ppm等于100%。

两种声明不能混用，包括值为空的字段。`issue_price`仅用于具有明确`stock_board`和`listing_phase=ipo`的股票，不能用于ETF或普通交易阶段。实际板块、阶段及停牌事实按同一时点的独立规则选择，不由价格声明覆盖。

两种有界声明均提供`high_limit_units`、`low_limit_units`、`price_scale`、带时区的`reference_price_available_at`和`price_limit_rounding=half_up_to_quote_unit`。上下限分别以参考价乘以`1+上涨比例`、`1-下跌比例`，四舍五入到整数报价单位；实际使用时参考价必须已可见。有界及停牌价格规则逐交易日覆盖。

例如发行价32.21元、上涨44%、下跌36%的价格规则参数为：

```json
{
  "price_limit_mode": "bounded",
  "price_scale": 2,
  "reference_price_kind": "issue_price",
  "reference_price_units": 3221,
  "price_limit_up_ratio_ppm": 440000,
  "price_limit_down_ratio_ppm": 360000,
  "high_limit_units": 4638,
  "low_limit_units": 2061,
  "reference_price_available_at": "2021-10-22T09:00:00+08:00",
  "price_limit_rounding": "half_up_to_quote_unit"
}
```

上例用于说明数值和字段，实际可见时间与来源由项目提供；生命周期规则还须声明股票板块和IPO阶段。框架不内置44%/36%这一组比例。Python准入与执行共用价格验证，LEAN按相同公式消费冻结参数。公司行动只消费前收参考价，发行价不能作为除权参考价。

`unbounded`不携带固定上下限、对称比例或显式四字段。`suspended`保留真实停牌事实和前收参考，不能携带显式四字段。无界、停牌和有界阶段不能通过虚构极大限价互相替代。

价格规则与共享验证实现进入现有来源和执行身份。规则、实现或安装改变后重新准入，不跨身份复用计划和checkpoint；历史Result保持只读。完整物理市场覆盖要求不变，上市年龄仍由策略判断。

### 下游使用

规则内容身份通过`minute_scope`与`rule_bundle_hash`进入冻结节点参数和恢复身份。实际消费者按声明选择对应历史规则，缺少必要规则时拒绝执行。不能用硬编码默认值绕开resolver。Result通过持久输入与计划引用保留来源关系。

### 夜盘交易日与持仓量对账

仓库期货实数验收工具按可见时间、有效区间和 `Asia/Shanghai` 时区核对交易日归属。
普通时点使用 `[start,end)`，完成分钟使用 `(start,end]`。
交易日归属继续消费 `SessionPolicyRevision` 和 `TradingSession`。
夜盘按冻结会话归属交易日，不能直接使用自然日。

分钟完整性按每个预期结束时点核对，不能只比较总根数。成交量和成交金额对账保留分钟值、日线值、精确差值及零容差。持仓量默认使用 `strict` 政策，差异会阻断验收。

只有显式选择 `diagnostic`，差异才记录为 `open_interest_mismatch`。此时回执使用 `pass_with_diagnostic`，保留精确差值。

回溯整理的规则不能证明历史时点已经可见。
当前供应商查询也不能补造历史发布时间。
缺少历史可见性证明时，限制为 `research_observation`。
这类材料不能据此获得正式夜盘交易准入。

<a id="minute_reference_scope"></a>

<a id="minute_rule_provenance"></a>

## 随包参考范围及来源证据

### 随包材料

`src/research_pipeline/platform/minute_capabilities/minute_capability_manifest.v3.json`描述随包参考标的、资产类型、来源语义、时段和规则要求。会话与规则分别由当前v6 bundle提供。加载器核对发布身份、资产分类、来源及请求范围。数据存在不能代替完整交易规则。

| 资产 | 参考证券 | 数据用途 |
| --- | --- | --- |
| 股票 | 000001、600000、300015、688981、300784 | 一分钟行情与PIT研究输入 |
| ETF | 510300、511010 | 一分钟行情与PIT研究输入 |
| 指数 | 000300 | 非交易benchmark |
| 期货 | AG2406、AG2412、IF2401、T2403 | 一分钟数据研究与会话观察 |

参考来源的日期、会话与必需规则以manifest及bundle为准。随包股票、ETF规则仍有unsupported项，不能据此直接运行任意证券或区间。参考期货规则和数据不构成当前期货策略执行能力。

### 当前参考范围支持矩阵

| 标的 | 已支持 | 明确不支持 |
|---|---|---|
| `000001.XSHE` | 交易单位、已冻结 session | PIT 复权因子、生命周期可见性、逐日涨跌停、停牌、结算、券商费用 |
| `510300.XSHG` | 生命周期/股票型 ETF 类别、交易单位、T+1、逐日前收推导的 10% 价格限制、已冻结 session、显式研究成本模型 | PIT复权快照由专用工件提供。缺少历史可见停牌来源 |
| `000300.XSHG` | benchmark/non-tradable、已冻结 session | 指数成交执行不在范围内 |
| `AG2406.XSGE` | 冻结两日内的实际合约自映射、生命周期、乘数、最小变动价位、交割日、session、逐日 7% 涨跌停、成交额费率手续费、投机/套保保证金和收盘结算 | 连续合约执行、冻结窗口外规则、平今与普通平仓费率不同时的持仓日龄拆分 |

支持结论只达到 `research_observation`，不能外推为全历史、全品种或实时能力。股票分钟已按直接采集 raw 发布为 `pit_allowed`，但这只说明 completed bar 能在当前保存快照上用于历史观察。不证明精确重放供应商当年的保存版本。

ETF 只闭合 2024-01-02—05 的冻结参考窗口：成交仍使用 raw bar，复权快照只供研究特征。费用明确是研究假设，不代表真实券商账户。AG2406 也只闭合 2024-01-03—04 两个交易日，费率和保证金按各自 `available_at` 解析，结算价在 15:01 收盘事件消费。

<a id="ag2406-reference-boundary"></a>
<a id="ag2406参考来源"></a>
<a id="etf-reference-boundary"></a>
<a id="etf参考来源"></a>

### 来源边界

- 深交所 2023 交易规则用于参考深市股票交易单位：[官方 PDF](https://docs.static.szse.cn/www/lawrules/rule/trade/W020230217564423808793.pdf)。
- 上交所 2023 交易规则用于参考沪市 ETF 交易单位：[官方历史规则页](https://www.sse.com.cn/lawandrules/sselawsrules2025/repeal/rules/c/c_20250612_10824490.shtml)。
- 上期所白银期货合约说明用于合约单位、最小变动价位和交割规则：[官方页面](https://www.shfe.com.cn/products/futures/metal/ferrousandpreciousmetal/ag_f/standard_ag_f/202312/t20231205_327323.html)。
- 上期所 2023-09-22 长假安排明确白银恢复 7% 涨跌停、套保 8% 和投机 9%。2023-12-27 元旦安排未调整白银。公告归档与只读日线只用于核对 2024-01-03—04 的规则推导，不把日线结果倒填成盘前来源。
- session 使用仓库内已发布的分钟 session bundle。标的角色与实际合约身份来自平台分钟能力 manifest。
- ETF 生命周期、股票型类别、T+1、四个前收观测及研究费用口径记录在冻结规则bundle的来源中。它是受控本地证据，不伪称交易所正文。每日价格限制由前一交易日 15:00 已完成的前收和 10% 规则按 3 位报价精度推导。同日日线只作事后对账。

ETF 的生命周期、T+1、前收与成本假设，以及 AG2406 费率、保证金、结算和实际合约映射的冻结来源均为本地只读观察。

交易所链接属于 `official_citation`，不能把定位符摘要冒充网页正文。AG2406 费率和保证金另外绑定只读源记录的实际可见时间。同日 16:00 后出现的记录不能倒填此前盘中订单。冻结窗口外仍无规则默认值。

### 当前分钟能力发布

当前能力清单为 revision 3，会话及金融规则 bundle 均为 v6。新增范围只覆盖这些有界窗口。默认金融规则均保留 `unsupported`，研究包仍须显式提供有来源的完整历史规则。

| 标的 | 交易日窗口 | raw 1m 行数 | 会话范围 |
| --- | --- | ---: | --- |
| 511010.XSHG、600000.XSHG、300015.XSHE、688981.XSHG | 2024-01-02—05 | 各960 | 09:30—11:30、13:00—15:00 |
| AG2412.XSGE | 2024-01-03—04 | 1110 | 夜盘及日盘，每交易日555分钟 |
| IF2401.CCFX | 2024-01-03—04 | 480 | 09:30—11:30、13:00—15:00 |
| 300784.XSHE | 2024-06-07 | 240 | 09:30—11:30、13:00—15:00 |
| T2403.CCFX | 2024-01-03—04 | 510 | 09:30—11:30、13:00—15:15 |

会话政策按 Catalog 的资产族 ID 引用，唯一版本链同时包含标的 ID。不同标的可使用同一政策族，禁止串接彼此的前序版本。

原000001、510300、000300、AG2406四个参考窗口保留。IF、T会话分别引用中金所2016年股指期货细则与2020年国债期货细则。本窗口不含国债期货最后交易日，不外推最后交易日的下午时段。证据位于 `release/reference-policy-sources/cffex-if-session-2016.pdf` 和 `cffex-t-session-2020.pdf`。

新研究和当前Catalog绑定当前能力身份，未知发布身份、错误绑定和跨版本拼装均拒绝。当前运行只使用当前合同。已有研究结果和发布来源保留原样。

### 分发边界

公开仓库分发规则合同、有界参考值及官方定位符。供应商原始市场库、导出数据和内部任务记录由使用者自行准备。规则的有效期、可见时间、来源和结论上限一起冻结，超出范围或缺少历史状态时按正式准入拒绝。

<a id="当前完整现货合同"></a>
<a id="公司行动来源与封存"></a>

### 完整现货合同与公司行动

随包股票和 ETF 默认规则仍有缺少历史盘前状态的 `unsupported` 项。完整执行要求冻结数量、价格限制、生命周期、停牌、结算及费用。下一根行情不能证明盘前状态。

股票与 ETF 权益使用完整的 `CorporateAction` v2。股票派息、红股及转增到账分别取 `a_bonus_date`、`dividend_arrival_date`、`a_transfer_arrival_date`，分别保留公告、修订、登记、除权、到账及可卖证据。账户公司行动规则见[现货账户与权益](lean-spot-and-futures.md#spot_account)。

### 股票公司行动与上市首日

股票公告时钟、非零权益日期要求与 ETF 版本边界见[公司行动](lean-spot-and-futures.md#分红与送转)。

上市首日没有前一已完成日因子时，`data.minute.adjustment_snapshot`可声明`initial_listing_evidence`，包含`instrument_id`、`listed_date`、`available_at`与`source_reference`。仅支持股票，上市日等于适用起点的上海日期，证据须不晚于适用起点及当日09:30。上市前公告可直接作为来源。

以当日有效开盘行情作为证据时，可见时点为09:30。初始因子1只是归一化原点。已有前日因子、上市前或当日已有生效公司行动时，不采用该原点。

多股票使用`initial_listing_evidence_by_instrument`，按证券分别核对。

原始分钟只使用当时已完成记录。复权研究另消费可见因子和公司行动快照。raw 准入确认当前保存的已完成分钟，ST、成分、行业、停牌及市场规则仍各按历史可见性处理。`AUDIT`只作观察，不进入Feature、Label、Signal、Statistics或交易执行。

新发布的分钟范围引用包含 `calendar_files_hash`。清单将证券、时段模板和政策 Parquet 的文件摘要与日历元数据绑定，规则来源继续使用 `calendar_hash` 对齐同一份日历。加载冻结来源时先核对清单与文件，再直接恢复政策和共享交易日序列。准入校验请求的覆盖范围，`bars_1m` 沿用已冻结的范围证明。

逐日规则验收按最多 32,768 行的 Arrow 批检查规范日期、来源、修订可见时间和精确涨跌停。随后按证券核对连续版本和请求覆盖。遇到盘中修订或其他需要逐时点选版的记录时，使用同一正式时点解析器。冻结政策的交易日先按字典解码，再按日期序列共享。

<a id="minute_operators"></a>

## 分钟算子、特征和标签

### 受控算子

| 算子 | 输入 | 输出 | 主要边界 |
| --- | --- | --- | --- |
| `research.bars.minute_resample@1.0.0` | 标准 1m bar | 1m bar | 保留来源引用，按历史交易时段规范化一分钟行情 |
| `research.features.intraday@1.0.0` | 完整、质量通过的 bar | 分钟特征 | 仅滞后收益、滚动波动、量比、VWAP/close 偏离 |
| `research.labels.intraday@1.0.0` | 完整、质量通过的 bar | 未来收益标签 | entry、exit、horizon、overlap 明确进入身份 |
| `research.signals.intraday@1.0.0` | 分钟特征 | 离散信号 | 仅大于/小于阈值，不可读取标签 |

本页的算子都在唯一`OperatorDefinition`清单登记。另有`research.targets.intraday@1.0.0`将离散信号转换为数量目标，其工件不提供独立策略撮合入口。行情、特征和标签的 `interval_minutes` 固定为1。

5、15、30、60、120分钟在声明或计划构建时拒绝。窗口、warmup、缺口、跨 session、复权、资产类别和可见性策略仍为声明参数。参数变化会改变计划和节点身份。

`data.minute.adjustment_snapshot` 构造股票或 ETF 的真实复权快照时，每次调用顺序读取一次公司行动来源。选择版本时只读取该可见时点所涉及的证券的完整修订实体，按正式 QueryIR 选择后再按证券和业务谓词筛选。ETF 来源代码可使用六位代码或带交易所后缀的代码。

日线直接使用日频来源，不从分钟聚合。

### 时间与前视边界

特征和信号只能读取 `completed=true`、`quality_status=pass` 且 `available_time <= decision_time` 的行。默认滚动窗口不跨 session。显式允许跨 session 时仍按单一标的稳定排序。缺口只能选择失败或重置窗口，不做插值。

标签的 `available_time` 是退出事件实际可见时间，不是信号决策时间。标签工件使用独立 artifact type，编译器还会遍历依赖图，拒绝任何 `label → feature/signal` 的直接或间接边。`next_bar_open` 从下一根 bar 开盘开始计算，不会误用决策 bar 已经发生的开盘价。

当前集合刻意保持很小。新增 feature 必须同时补齐口径、时间可见性、资产适用范围、确定性测试和参考包需求。不能通过通用表达式绕过白名单。

`minute_line.complete` 保持有界本地 `local_only`。股票和ETF策略使用LEAN，指数仅作非交易benchmark。期货参考包保留一分钟数据研究，人民币期货按[期货执行合同](lean-spot-and-futures.md#lean-futures)准入与执行。历史Result沿用各自冻结范围。

### 项目因果分钟与日级模型交接

已准入的项目Feature可直接消费 `data.minute-bars.1m.v1` 原始分钟工件。观测和可见时间绑定实际分钟dt，核心按冻结窗口交付completed bar并记录实际来源事实。

带冻结ResearchSemantics的正式Feature/Label，如果输出使用完整公共日级行键。且 `observation_session` 为Arrow日期类型，核心会按日级模型工件封装。Feature行键为 `entity_id, observation_session, window_sessions, feature_id`。

Label行键为 `entity_id, observation_session, horizon_sessions`。工件保留键批分区、表身份、causal_plan和semantics_hash，模型通过同一正式loader读取。来源使用raw分钟dt时，也适用该输出合同。

显式 `stateless_session` 的归档读取按冻结文件清单建立观测列与行组时间边界索引。每个键批先按声明分区及真实窗口选择文件，再由8句柄上限的只读缓存打开实际候选。文件路径命名不参与时间判断。

未知行组统计保留读取，最终PIT裁剪、原文件与行组顺序及输出schema不变。会话逐批核对索引来源文件的大小与修改时间，变化时拒绝继续。索引不保存行情行。

普通事件行键保留原有Parquet提交。无ResearchSemantics且不声明daily_time的低层执行不进入日级模型封装。既有daily_time绑定仍要求冻结ResearchSemantics。该封装不改变原始来源、时间裁剪、缺失资格、金融公式或Label成熟规则。


### 仿真行情列投影

`execute_minute_resample(source, plan=..., columns=...)`可声明输出列。省略时输出完整标准列。源行情的顺序、数值、会话与可见范围检查保持，状态计数在投影前完成。

内部只构造请求列及状态计数必需的`bar_status`列，未请求的源字段仍执行数值和质量检查。未请求`session_hash`时，按原日历解析历史政策、交易日期和时段，不构造完整会话及其政策摘要。请求该列时仍生成完整身份。

两条路径共用同一历史选版和唯一时段检查。

仿真规范化入口只请求实际使用的行情列，以65536行为上限交付排序。正式事件仍按可见时点逐帧消费，更大的读取批次不扩大策略可见窗口。


### 冻结日历加载

分钟范围重建保留全部政策版本、证券身份、证据链和历史可见时间。日历 bundle 校验在本次调用内复用相同政策正文的规范字节。逐条加入证券身份，并用完整内容计算原 bundle 摘要。

模板按完整正文区分日期、时段、可见时间文本和证据。序列化仍返回独立容器。

### 标签的经济时间

`label_start`与`label_end`记录起价和终价对应的实际事件：开盘价使用bar_start，收盘价使用bar_end。统计使用这些时点推导重叠窗口、HAC和embargo下限，午休、隔夜与跨会话间隔保留实际经过时间。

已知收盘价作为起点时，经济起点可以等于或早于决策时点。终价须晚于决策和起点。第一条真实未来观测必须严格晚于决策，已知起价不计入未来观测。

标签available_time保留实际退出数据的可见时间。研究标签的起价事件不改变LEAN成交时钟。


### 项目分区的批量质量检查

普通项目分钟分区按有界RecordBatch检查股票类行情。代码与时间的严格排序、重复、缺失、成交量有限非负和完成分钟时段采用数组计算。跨批次保留上一行及当前证券日计数，一分钟输入仍要求每天恰好240根。

完整消费后才形成质量回执，缺失证券日不能因批次边界被跳过。批量处理不扩大来源范围或策略可见时间。

带时区输入先转换为准入来源墙钟。期货继续按冻结日历逐条解析实际交易日和会话。该读取层只处理通用行情质量，不包含项目因子公式。

<a id="策略与结果"></a>

LEAN 使用当时可见的原始行情和历史规则。交易、账户及报告口径见[LEAN 现货与期货手册](lean-spot-and-futures.md)。
