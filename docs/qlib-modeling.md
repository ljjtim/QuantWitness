# Qlib 模型研究与稳健评价

从已准入日频特征和标签开始，按时间滚动训练、选择候选，并在独立的最终留出集上确认。模型、表达式、组合目标和报告各自保留正式输入与结果。

[滚动模型](#walk_forward_model) · [已训练模型导入](#completed-model-input) · [研究系列与留出集](#holdout-series)
[表达式与固定基线](#qlib-expressions) · [模型文件](#qlib-model-results) · [组合风险](#qlib-portfolio-risk)
[模型报告](#qlib-report) · [稳健统计](#robust_research)

<a id="walk_forward_model"></a>

## 模型研究：滚动训练与样本外评价

<a id="walk_forward_model--开始前"></a>
### 开始前

本页面向日频回归研究。先用合成示例理解流程，再接入自己的数据。

- 安装框架的 `ml` 可选依赖。
- 使用序列模型时，安装 `ml-sequence` 可选依赖。
- 准备已准入的特征、标签和交易日历。
- 为最终评价准备长期保留的研究系列目录。

特征是决策时已知的输入。标签是决策后的目标值。样本划分（fold）是一组训练、验证和测试区间。

按时点可见（PIT）表示只使用当时已知的信息。最终留出集（holdout）独立于开发选择。

<a id="walk_forward_model--完成一次研究"></a>
### 完成一次研究

1. 运行[合成模型示例](../examples/qlib_portfolio/README.md)的 `development` 模式。
2. 检查 Result 中的预测、误差和训练范围。
3. 在开发区确定特征、候选和参数。
4. 固定研究系列和最终评价区间。
5. 运行示例的 `model` 模式。
6. 用[模型报告](#qlib-report)查看正式结果。

`development` 适合反复比较。`model` 包含一次性最终评价。
`portfolio` 还需要 LEAN 安装和交易规则。
示例命令从公开源码根目录执行。

模型使用过去的数据训练，再使用之后的数据评价。滚动研究会沿时间推进训练和评价窗口。开发阶段用于比较候选，最终留出样本用于评价已经选定的方案。

这页说明 Qlib 模型、训练处理器、样本划分、候选选择与最终评价怎样接入同一研究流程。

<a id="walk_forward_model--处理规则"></a>
### 处理规则

模型计算采用 Qlib 0.9.7 的 Dataset、Processor 与 Model，模型支持日频、每模型单期限、单标签回归。模型包括：LinearModel 的 OLS/Ridge、LGBModel、XGBModel、DEnsembleModel（样本重加权版本）以及 GRU/LSTM/Transformer/GATs及受控项目序列模型。安装使用 `pip install -e ".[ml]"`。分类、多标签和在线更新不在当前支持范围。

<a id="walk_forward_model--六节点主链"></a>
### 六节点主链

`split-manifest → fit → predict → fold-metrics → selection → locked-holdout`

split 只组织准入样本和角色。fit在每个candidate/fold内依次拟合Qlib Processor和Model。predict 应用冻结处理器，不再次 fit。

validation 用于早停和候选选择，属于开发区。历史 test 候选只使用当时已可见的开发区指标。最终 holdout 在配置冻结后评估，不进入调参或 AI 反馈。

日频项目工件使用 `project-causal-daily-v2`，模型工件使用 `research-qlib-model-v2`。大表统一使用 `parquet-files-v1`。表目录内按相对路径排序，逐文件绑定 SHA256、行数和 Parquet 页脚中的 Arrow schema 摘要。分折分区同时绑定折号和角色。相同数值重新编码会产生不同身份。日频分区在核心附加时间时完成编码，最终汇集直接复制。核心同次提交及经过验收的同运行输入可复用真实文件证明，独立消费重新验收选定文件，投影不减弱文件校验。Label 先按页脚确定所选分区，未请求的留出文件不读取数据页。小型拟合审计表和空学习曲线保留 `audit-records-v1` 记录校验。

切分审计按列构造，各fold共享每个样本已格式化的ISO时间，不累计逐行字典。
三个公共切分入口可接收同一 `frame_budget`，在共享时间、fold列缓冲及拼接排序分配前
检查预算。最终审计保留原字段、空值、稳定排序和manifest身份。

同一 fit worker 会话中，同 fold 的窗口只封存 1 份事实文件。后续成功序列模型的
配置引用该份context、targets与members。复用绑定同一输入、fold和输出根。

换fold、
输出根或worker后独立保存。模型及处理器仍分别封存，Result沿原配置引用收集完整依赖。

原始日线可通过[受控项目扩展](../EXTENSIONS.md#中国股票日频来源)声明 `next_session_open` 时间绑定，使用冻结交易日历生成核心时间事实。模型 Label 时间列必须是带时区的时间戳。扫描边界按列时区表达同一时刻。

真实标签起止与 available_time 参与 purge、拟合和选择。split 先检查 Label row group，读取开发目标而不扫描尚未打开的 holdout 标签。最终 holdout 仍使用 prepared/opened/terminal 一次性账本，打开后的失败不会恢复访问资格。训练范围、验证角色和最终重训声明都进入证据。

<a id="walk_forward_model--滚动窗口与多个预测期限"></a>
### 滚动窗口与多个预测期限

开发切分支持 expanding 和 rolling。前者保持训练起点，随时间增加历史。后者按 `step_sessions` 前移固定名义训练窗。

切分日历按开发样本的 `observation_time` 日期裁切，窗口成员也按真实观察时间分组。`observation_session` 保留模型证券日期索引。前一会话收盘因子可以在下一决策会话使用，两种日期不要求相同。

生产切分按真实观察时间构造成员，purge 继续使用实际决策时点、标签结束与成熟时间。每个候选在每个 fold 单独拟合处理器与模型。实际训练成员还要经过标签结束时间、成熟时间、embargo 和完整序列资格筛选。

名义窗口不保证固定样本数。序列 warmup 可读取窗前已可见的 Feature，不把窗外标签加入拟合。

公开 Qlib 示例用 `--window-mode rolling --train-sessions 20` 声明滚动开发，用 `--horizon-sessions 5` 声明单个五会话目标，也可用 `--horizons 1 5` 一次冻结多份研究。开发模式下每个期限独立生成 ResearchPackage和Result，共享输入来源、候选与窗口配置。组清单只记录各成员结果位置，不合并不同期限的 MSE。

多期限比较使用开发指标，最终确认选择单一期限。同一研究系列的重叠留出日期禁止按期限重复打开。

标签为 `close[t+h] / close[t] - 1`，在 t+h 会话收盘结束，下一会话开盘成熟。不同期限按真实成熟时间分别 purge。冻结设计、开发样本及最终预测的期限必须一致。开发模式只封存留出边界前的输入，不开放最终留出。

滚动选项控制开发 fold。最终赢家仍以全部合格开发历史重训，末尾 validation 窗口用于早停，训练成员继续按实际标签时间 purge。最终重训不缩为最后一个固定训练窗。准备、恢复与候选声明见[公开示例](../examples/qlib_portfolio/README.md#滚动与多期限研究)。

<a id="walk_forward_model--候选声明"></a>
### 候选声明

candidate_jsons 是完整 JSON 字符串列表，每项包含 candidate_id、model、processors、fit。model 使用实际支持的 Qlib class、module_path、kwargs。processors 使用 infer/learn 列表。

fit 是该模型的训练参数。CPU 模型使用单线程，有随机性的模型显式 seed。拟合节点默认声明 10 个进程槽，最终重训节点声明 4 个进程槽。

额度覆盖 Qlib 记录器和依赖辅助进程。线程数与进程槽分别约束。

```json
{"candidate_id":"ridge","model":{"class":"LinearModel","module_path":"qlib.contrib.model.linear","kwargs":{"estimator":"ridge","alpha":0.1,"fit_intercept":true,"include_valid":false}},"processors":{"infer":[{"class":"RobustZScoreNorm","kwargs":{"fields_group":"feature","clip_outlier":true}},{"class":"Fillna","kwargs":{"fields_group":"feature","fill_value":0}}],"learn":[{"class":"DropnaLabel","kwargs":{}}]},"fit":{}}
```

Linear 使用训练期拟合的稳健标准化，再填充 feature 缺失。可另选训练期拟合的 ZScoreNorm，或同一会话横截面的 CSZScoreNorm。二者只处理 infer feature，不改变训练样本资格和标签口径。

LGB/XGB 保留数值与 NaN，不强制缩放。候选默认使用原始收益标签。若另行采用 CSRankNorm(label)，分数为排名分数，原始 actual 仍独立保存供收益评价。

不能以排名分数充当预期收益率。同一搜索的候选必须采用相同的标签口径。选模指标使用 `evaluation_label`，原始收益仍保留为 `actual`。

训练窗配置不能替代实际合格样本选择：purge/不可见记录先剔除，再交 Qlib。infer 不因未来标签未知而删除行。每交易日每证券每 horizon 一行，Qlib datetime 对应 observation_session，instrument 对应 entity_id，真实带时区的可见时间另行保留。

<a id="walk_forward_model--模型文件与恢复"></a>
### 模型文件与恢复

使用现有外部工件存储。models 表保存相对 bundle 路径，bundle 包含 model.pkl、已拟合 Processor 文件与 config.json。不保存 Dataset、Handler 或训练矩阵。

LGB/XGB 的 train/valid 训练曲线保存于配置和 `learning_curves` 表，Linear 与 DEnsemble 的曲线表为空。固定上游 DEnsemble 未导出曲线。DEnsemble 配置另封存子模型数量、特征顺序、权重和实际轮数，恢复预测核对实际模型状态。

FitScope 证明处理器使用的实际训练样本范围，模型可用时点另包含 validation 标签成熟时间。模型和 Processor 使用 Qlib Serializable，加载推理仅应用状态。

要交付模型的 ResultSpec 显式选择 research.qlib-model-inventory.v1 表，ResultAssembler 收集其模型、处理器和配置为 support_files。读取使用 artifact_key/source_path，不能依赖原 run-root 或同名文件的第一个匹配。完整性验证只核对字节，不执行 pickle。模型加载仅面向可信本地工件。

模型阶段使用v2输入输出合同。输入或实现变化后重新准入并新建运行，历史Result及holdout消费记录保持原样。

<a id="walk_forward_model--预测和报告"></a>
### 预测和报告

预测包括 candidate/fold/stage/sample_id、证券、交易日、观察/决策/可见时点、预测值和原始 actual。预测按索引映射，不依赖数组行号。未知或未成熟标签不进入训练。学习标签变换不覆盖原始经济标签。

HTML 报告用请求显式选择表、候选、阶段、fold/horizon 和日期范围，生成 Qlib 分组、IC/Rank IC、自相关。重复证券日期不自动 keep-last。算术累计收益明确标示。

模型诊断没有交易账本，不生成虚构的策略净值或成本结论。无定义 IC 或不足分组样本显示缺失说明，不填零。

<a id="walk_forward_model--模型有效性与交付"></a>
### 模型有效性与交付

训练、预测和候选选择使用正式六节点合同，不能用数据行数代替预测评价。实际消费者检查切分、训练范围、validation选择、逐时点test与一次性holdout。Result保存配置、指标及四阶段账本，报告直接读取。

纯预测研究交付模型、预测和指标，不能据此声称可交易。组合研究接入正式金融节点。LEAN Result 保存实际订单、意图、日终账户、策略轨迹和指标。报告按数据与声明范围解释结论。

最终holdout成功提交后，即使下游节点失败，其访问资格仍已消费。按[严格失败节点复用](runtime-and-resources.md#runtime)恢复时，所有指定节点及上游须在Worker启动前通过原身份与完整性检查。无法复用必须停止，不能回退为再次拟合或打开holdout。

<a id="walk_forward_model--能力范围"></a>
### 能力范围

能力保持local_only。受支持模型、处理器和窗口仍受PIT、开发选择、最终留出及资源合同约束。程序错误不能被当作候选淘汰后静默继续。预测评价不证明策略盈利。

<a id="walk_forward_model--公开开发研究"></a>
### 公开开发研究

[合成ETF起点](../examples/qlib_portfolio/README.md)提供开发区、最终模型和完整组合三种声明。开发区只使用训练与validation结果，研究记录和最终holdout分开。进入参数循环时，输入归档也必须限制在批准的开发截止内。

LightGBM训练记录保留节点内指标和train/valid曲线，不采集整仓Git差异。来源以RP已封存工件为准。训练记录启动或结束失败时恢复原Qlib和MLflow状态，原始训练错误保留供诊断。

<a id="walk_forward_model--double-ensemble-样本重加权"></a>
### Double Ensemble 样本重加权

`qlib.contrib.model.double_ensemble.DEnsembleModel` 使用多个 LightGBM 子模型，按先前子模型的训练损失调整后继样本权重。沿用相同的 DatasetH、训练期处理器、validation 选模、test 预测和最终 holdout 重训入口。

```json
{"candidate_id":"double_ensemble","model":{"class":"DEnsembleModel","module_path":"qlib.contrib.model.double_ensemble","kwargs":{"base_model":"gbm","loss":"mse","num_models":2,"enable_sr":true,"enable_fs":false,"decay":0.9,"bins_sr":10,"epochs":100,"early_stopping_rounds":20}},"processors":{"infer":[],"learn":[{"class":"DropnaLabel","kwargs":{}}]},"fit":{}}
```

要求至少两个子模型、有限正数 decay、显式关闭特征选择。轮数和早停放在构造参数，fit 留空。CPU 单线程和根种子由 RP 注入。

可声明 sub_weights，数量须匹配子模型，非负且首项为正。模型内部每个加权前缀都必须有正权重。训练入口检查声明和范围，开发用例核对保存状态与预测恢复。

开发用例覆盖直接 Qlib 对照、保存恢复和未来标签隔离。用例还覆盖开发区拟合、validation 预测、逐时点 test 选择和一次性 holdout 重训。Double Ensemble不支持特征选择或序列输入。真实数据覆盖按项目声明。


<a id="walk_forward_model--序列模型与完整窗口"></a>
### 序列模型与完整窗口

`research.modeling.sequence` 提供完整窗口，`research.modeling.qlib.fit_bundle/predict_bundle` 已支持显式 `sequence_context` 的 GRU/LSTM/Transformer/GATs及受控项目TS模型文件接口。固定模块为 `qlib.contrib.model.pytorch_gru_ts.GRU`、`qlib.contrib.model.pytorch_lstm_ts.LSTM` 与 `qlib.contrib.model.pytorch_transformer_ts.TransformerModel`，数据集为 `TSDatasetH`。安装使用 `pip install -e ".[ml-sequence]"`，固定Qlib 0.9.7、Torch 2.9.1。

正式 ResearchPackage 支持显式序列声明的 GRU、LSTM、TransformerModel、GATs、ProjectQlibModel 与表格混合候选。split 必须提供 `sequence_step_len>=2`，fit 和 holdout 的序列窗口长度须一致，并绑定同一对应 split。每个序列模型节点至少声明一个序列候选。

缺少或不一致的窗口在编译时拒绝。

`build_sequence_windows` 从原始 Feature 长表和显式末端构建窗口。末端只含 sample_id、证券、观察会话和 decision_time。历史上下文不依赖 Label，不携带 target。

窗口按显式冻结交易日历取同证券的连续会话，包含当前观察会话，严格保持声明的特征顺序。原有表格模型与序列窗口共用日频特征整理函数，观察时间和可见时间必须完整。

返回的 `SequenceWindows` 保存 context、targets、members、exclusions、特征顺序、日历和 step_len。members每行仅记录sample_id、step与context_index。证券、会话、观察时间、可见时间及来源引用保存在共享context中。

上市历史不足记录 `insufficient_history`，缺会话或缺少一列有效 Feature 记录 `missing_feature`，成员在末端 decision_time 后才可见记录 `feature_not_visible`。标签 purge 不删除仍可使用的历史特征。validation 和 holdout 的首个末端可以使用此前已知的历史行。

`qlib_sequence_dataset` 接收完整窗口和明确的末端分段，返回 Qlib `TSDatasetH`。训练只接受不重叠且严格先后的 train/valid，显式标签恰好覆盖这些末端。test 不接收标签，末列为 NaN 占位。

没有标签的历史行保留在上下文中，由过滤列限定哪些行成为样本末端。显式 NaN 特征可以由调用方使用冻结处理器转换。转换结果必须保持上下文索引、特征顺序，实际使用的完整窗口须全部有限。

缺会话不能由填充处理器补造。

`normalize_candidates` 对序列模型固定 `loss=mse`、`metric` 为空或 `loss`、`n_jobs=0`、`step_len>=2` 和 `complete_window`。样本批次为正整数，每日横截面批次由有效证券数决定。d_feat 可省略，由每个时点的特征数注入。

显式给出时必须相符。root_seed 注入模型，CPU侧使用单线程，结束或异常时恢复线程数及 NumPy/Torch 随机状态。

GRU/LSTM/Transformer 的训练期标准化和 Fillna 仅在合格 train 末端拟合，再应用到实际窗口上下文。当前不支持 CSZScoreNorm 特征处理器，因为它需要另行声明每个末端决策时点的可见证券集合。正式序列可使用标签CSRankNorm，原始收益独立保存，MSE评价使用相应evaluation_label。

模型文件封存完整 Qlib model、独立 weights.pt 和处理器。文件还封存 negative_mse 学习曲线。实际使用的无标签历史上下文、末端及成员事实也随模型保存。

路径使用 bundle 内相对位置，迁移目录后可继续预测。

单样本输出形状由实例级 forward hook 保持为一维，Qlib 的训练、早停和预测算法仍使用上游实现。源码副本保持原样。模型恢复核对配置、网络结构、显式权重与 model 文件中的权重，以及批次形状合同。预测只使用冻结 infer 处理器，标签末列全部 NaN，不需要传入真实 target。

`evaluate_locked_holdout` 的底层接口可提供 `development_sequence_context` 和 `holdout_sequence_loader`。最终开发模型先完成拟合，账本 opened 后才调用 holdout 数据与窗口加载器。打开后的加载失败会消费访问资格，再次调用不会重训或重新读取。

序列构建和模型消费检查原始Feature、日历、观察与可见时间、成员、末端资格和声明标签口径。开发用例从固定行情手算窗口与排除原因，预测恢复检查已保存模型和处理器。

Runtime已接通split、fit、validation、metrics、selection和holdout的序列工件。切分接口显式提供`sequence_step_len>=2`，在Feature与Label拼接前确定全部末端的完整窗口资格。所有GRU/LSTM/Transformer候选须使用同一窗口长度，混合表格候选沿用筛选后的相同样本。

缺失与晚可见末端记录到exclusions，历史Feature保留为预热上下文。工件保存context、targets、members、exclusions、日历及窗口声明，并纳入既有工件身份和节点内存预算。

最终holdout在opened之后重新读取已绑定的Feature/Label，按冻结合格末端加载标签，再构造实际预测窗口。最终开发模型仍先完成训练。开发研究的输入归档截止holdout前，图中没有selection和holdout节点，禁止把最终留出评价用于开发。

Result封存序列权重、处理器和窗口文件。训练与预测消费者检查完整窗口、末端、Label可见时间、训练子集及模型配置。开发对照覆盖窗口成员、未来Label扰动和模型恢复。重新预测使用封存模型、处理器与明确输入，不依赖测试运行目录。

公开示例通过 `--sequence-step-len` 生成开发或完整模型研究，ResultSpec包含原始Feature、Label和研究级四张序列表。示例及命令见[Qlib研究起点](../examples/qlib_portfolio/README.md)。序列研究使用当前源码、准入合同和相符依赖环境。平台安装范围见[安装与发布](architecture-and-release.md#release)。

<a id="walk_forward_model--transformer注意力模型"></a>
#### Transformer注意力模型

候选使用`TransformerModel`及固定TS模块。`d_model`为不小于2的偶数，`nhead`为正整数且整除`d_model`。`reg`为有限非负数。

窗口长度为2至1000，与上游位置编码容量一致。其余训练参数遵守统一序列合同。`hidden_size`不适用于该模型。

上游使用完整历史窗口内的自注意力，预测末端只读取决策时点已可见的窗口成员。窗口内的位置互相注意不引入决策时点之后的数据。模型的特征投影、位置编码、注意力头、编码器层、前馈层和优化器状态在加载时核对。

内存预算包含参数副本、固定位置编码和随窗口长度平方增长的注意力工作区。Transformer训练、早停与预测沿用Qlib，单样本输出保持一维。学习曲线继续记录negative_mse。

<a id="walk_forward_model--图注意力与受控项目模型"></a>
### 图注意力与受控项目模型

原生`GATs`使用`qlib.contrib.model.pytorch_gats_ts`。`dataset.batch_contract=daily_cross_section`按同一天的完整合格证券集合组成一批。图节点只依赖 Feature 和窗口资格，不依赖未来标签是否存在。预测可以只返回请求证券，但同日其他合格证券仍参与图。

序列采样索引在交给官方DailyBatchSampler前统一为日期领先，实际取值同步映射到原存储位置。样本模型使用`sample`及正整数`batch_size`。两种批次都完整消费尾批，单证券日保留股票轴。

训练、预测、负MSE早停沿用Qlib算法。

序列运行使用Qlib0.9.7、Torch2.9.1。CUDA运行精确使用Torch2.9.1+cu130，并显式声明`GPU=0`，CPU为`GPU=-1`。请求的GPU不可用时失败，不回退CPU。

模型配置保存设备、CUDA和分配及保留显存峰值。设备和依赖变化后重新准入。

项目模型通过`research_pipeline.extensions.build_project_model_adapter(bundle_path, module, class_name, network_attribute="GAT_model", batch_contract="daily_cross_section")`绑定已有受控项目算子bundle。候选使用固定`ProjectQlibModel`及`research_pipeline.research.modeling.project_model`，`kwargs.adapter`保存builder返回的完整描述，其余kwargs交给冻结源码内的Qlib Model构造函数。项目模块和精确依赖均须属于该bundle，不能通过候选指定未封存源码路径。参数的项目语义由构造函数检查，核心不解释专用网络层数。

模型bundle保存完整项目bundle副本，包含manifest、依赖锁和源码。模型按源码身份建立独立模块命名空间。迁移后从封存副本加载，不需要原开发目录。恢复核对实际网络结构、显式权重、处理器、窗口和项目类型，输入或实现变化不能命中旧checkpoint。

正式序列允许learn标签处理器CSRankNorm。预测分数为`ranking_score`，原始收益仍为`actual`，模型误差使用`evaluation_label`。同一次候选搜索的标签口径必须一致。排名分数不能解释为预期收益，Feature处理器仍仅拟合合格train末端。

<a id="walk_forward_model--输入工作集与资源"></a>
### 输入工作集与资源

split 与 locked holdout 默认声明 16 GiB。Feature 和 opened 后的 Label 完整记录逐批核验，来源和时间字段都参与原摘要。模型必需时间列投影后继续执行可见性门禁，未参与训练的来源字段篡改仍拒绝。

development 标签继续按留出边界隔离，locked holdout 必须先登记 opened 才加载目标。已消费留出不能重新训练。列投影不改变样本、缺失值、处理器、模型、指标或 PIT 规则。

加载工作集和小批测量见[资源预算](runtime-and-resources.md#日频模型输入与序列预算)。

<a id="walk_forward_model--正式表引用式模型事实"></a>
### 正式表引用式模型事实

模型结果保存正式预测、误差、选择、模型文件与必要窗口表。正式引用关联研究设计、配置、输入版本和 holdout 账本。开发与最终研究共用生产合同，不为每轮研究生成额外验证事实副本。金融组合保留正式账本和指标。

序列工件使用 research.model-sequence-context.v2。context为证券会话分配context_index，members保存sample_id、step和context_index。特征、时间与lineage保存在共享context，模型子集保留原编号。

Qlib数据集直接按context_index选择历史上下文，只接受该紧凑成员结构。生产构建检查冻结日历、原始Feature/Label与完整窗口，开发用例按手算检查末端资格。

序列模型使用research.qlib-sequence-model-bundle.v2和research.qlib-sequence-input.v2，表格模型沿用research.qlib-model-bundle.v1。历史文件保持原样。输入或实现变化后重新准入，不跨身份恢复，不重置已消费的holdout。

<a id="walk_forward_model--最终评价的研究系列"></a>
### 最终评价的研究系列

`research.model.locked-holdout` 使用必填 `research_series_json` 冻结系列 ID、持久 Root、研究问题和旧账本根。具体设计身份继续用于本次变体，父研究目的由稳定系列确定。改窗口、候选、seed 或数据版本后，既往最终暴露仍参加闭区间重叠检查。

四阶段账本及 `series.json` 随 Result 封存。系列级文件锁覆盖打开前重读与 `opened` 写入，目标值在记录成功后读取。失败消费和已成功节点复用继续遵守原合同。配置、旧账本登记和恢复操作见[研究系列与最终留出集](#holdout-series)。


<a id="walk_forward_model--候选与-fold-并行"></a>
### 候选与 fold 并行

正式 `run` 或 Workspace 执行使用 `--mode bounded_parallel --workers 2 --resource-memory-bytes 34359738368` 可请求候选与 fold 的并行拟合。32 GiB 总包络为已声明 16 GiB 的 split 节点和 Supervisor 驻留留下空间，实际容量按研究声明配置。`partitioned_batch` 使用分批调度，默认串行保持不变。

内建 fit 声明 2 个 CPU 槽和 10 个节点进程槽。额度覆盖 Windows 虚拟环境的外层计算进程。额度还覆盖 2 个候选进程和文件 Recorder 辅助进程。

候选的内部线程数继续由原模型合同限制。workers 不额外分配内存，跨进程治理还需为共享 Supervisor 留一个槽。冻结搜索清单的 max_parallel 等于声明候选数，串行与并行使用同一候选宇宙上限。

单个候选的多个 fold 可独立并行，不新增候选试验。实际任务并发继续受运行资源约束。

每个 spawn 子进程在本次 worker 会话首次读取时完整核验来源。核验包括封存 split 的元数据、samples 和序列窗口。后续读取复用已核验的只读内存输入和 fold 行索引。每项任务仍核对冻结 split 身份和元数据。来源或身份变化不能命中原输入，新的 worker 或恢复进程重新完整核验。

复用范围只到该 worker 会话结束，不跨进程保存。常驻样本、序列窗口、fold 索引及候选副本一并纳入节点内存预算。每个候选／fold 取得独立训练和 validation 副本。每个候选／fold 分别拟合处理器与模型。拟合使用原参数和根种子，并写入独立 bundle 路径。

Supervisor 按固定候选／fold 顺序汇总拟合记录、范围证书和 trial ledger。预测、选择、最终重训与 holdout 的原口径保持。并行拟合不打开 test/holdout。

父进程驻留、子进程输入副本和运行时开销共同限制实际并发。实际内存、temp 和 deadline 超限会停止并返回失败。失败状态不会作为金融指标，未完成 fit 不发布成功 checkpoint。执行模式和 workers 随原 invocation 保存，恢复须复验同一配置与实现身份。

拟合期间的目录大小按50ms周期采样，与现有资源监控周期一致。内存、进程数和deadline仍在任务等待循环检查。系统在启动前、每批任务完成和全部 worker 退出后强制统计目录。模型正式表归并前后继续检查完整输出大小。

执行摘要记录temp采样次数、周期和观测峰值。temp保持采样约束，不表示能捕获两次采样之间已经删除的瞬时文件。

<a id="walk_forward_model--有界向量feature与显式日期fold"></a>
### 有界向量Feature与显式日期fold

模型输入可使用原有标量Feature，也可把同一证券会话的一组特征保存为`value: list<float64>`。向量名称唯一承载位置是Arrow的value字段metadata：`model_feature_value_names`，内容为固定、非空、无重复的JSON字符串列表。所有文件的名称及顺序必须一致。

长度不符、字段metadata缺失或混合标量/向量分片会拒绝，不猜测列名。展开列使用`名称__w窗口会话数`。窗口会话数包含观察日。

向量是通用值表达，不将整组伪装成单个标量，也不先展开成巨量长表。

系统逐批核对完整来源记录，再按证券归组为宽上下文。临时副本位于节点工作范围内。成功转换后释放临时副本。数值NaN交给冻结的infer处理器。缺少证券会话、缺少声明列或特征不可见仍不具完整序列资格。

Label 允许保留当时合格股票的缺收益行。每日图资格使用候选索引和 Feature。未来收益是否有限不影响图节点资格。拟合及评价只消费有限真实标签，预测表保留完整候选。

split可声明`explicit_folds_json`，格式为`[{"fold_id":"fold1","train":["2006-01-01","2010-12-31"],"validation":["2011-01-01","2011-12-31"],"test":["2012-01-01","2012-12-31"]}]`。日期按观察会话确定，不以252会话近似自然年。训练及验证边界仍按真实标签结束和成熟时间purge。

selection可显式设置`emit_all_test=true`保存每个固定候选的开发test预测，限development范围。逐时点winner仍只由当时可见validation决定，不能据未来test回选历史模型，locked-holdout合同保持独立。

每日横截面候选可通过dataset.graph_layers正整数声明注意力层数的资源形状。它只用于预算估计，不修改模型网络。原生GAT固定1，项目模型准备阶段核对其与实际构造层数一致。

LSTM门数及每日N²×双端hidden工作集共同计入估计。单GPU拟合串行，实际allocated/reserved峰值随模型配置封存。

模型fit、验证predict和开发test选择阶段按冻结fold读取样本，窗口context仅载入当前members实际引用的行。不同时保留全历史samples与prediction_samples。每阶段完整核验原始工件记录身份后，后续fold复用核验结果并按列式条件读取。

同fold候选共用一份已绑定窗口，跨fold释放。模型恢复继续核对完整冻结 calendar。消费 context 的日期和证券决定 Qlib 实际索引规模。

系统不把全历史日历复制成特征稠密立方体。

Split阶段的输入列、逐fold审计缓冲、共享时间字符串及最终审计表共同计入节点内存预算。审计分配和排序前按实际行数检查工作集。跨fold共用的字符串对象只登记一次，临时列缓冲随释放退出预算。拟合样本与完整截面预测样本分别保存，缺失未来标签不改变预测节点资格。

日频样本先在窄元数据上验收唯一性、标签资格和可见时间。系统稳定排序后，按最终位置提取宽特征列。序列窗口先规范化证券与会话键并筛选冻结日历，再建立context索引。全量保留时仅创建独立列结构并共享只读特征值。输入表不被修改，输出行列顺序、dtype及缺失窗口排除口径保持。

Fit入口逐批完整复验正式split审计记录与冻结hash，随后只保留scope签发所需的fold成员和manifest身份。正式审计仍保存在split工件，不在所有候选训练期间常驻内存。

序列拟合准备只在窄证券会话键上选择和排序历史行，宽特征按最终位置提取一次。处理器使用独立输入并保持原字段选择。处理结束后释放拟合及标签临时矩阵，再组装Qlib特征、标签和endpoint filter。预测标签仍为NaN，模型及处理器恢复规则不变。

每个拟合任务重新读取冻结split元数据并核对当前内容。同worker会话验收后复用同一元数据对象，不在候选拟合期间保留重复解析副本。串行主入口与fold reader共用已验收引用。

输入变化仍拒绝。候选按整数行位置生成独立train/valid，不追加同内容副本。

内部候选拟合入口交接源样本及行位置，由fit函数创建并独占宽train/valid副本。调用方不在参数栈保留这些宽表。配置所需样本ID和时间先冻结，数据集构造完成后释放宽输入，再初始化模型并训练。预算检查按有界分段的实际列字节计算，保持原标签和拟合时间口径。

预测和选择按年度消费完整候选样本及其历史窗口，共用入口已读取的split元数据。来源表仍逐批完整验收。年度交接释放上一年样本和窗口的真实引用后再加载下一年，不只减少预算计数。

Qlib handler 接收数据后，表格模型释放拟合处理器和拼接临时矩阵。训练期间只保留 handler 实际消费的数据。模型与处理器的训练字段及保存内容保持不变。

已完成封存模型可通过[显式模型输入](#completed-model-input)接入新研究，来源训练状态与本次执行分开保留。

Fold输入先按Parquet有界批次解码，再应用冻结候选或context索引过滤，保持文件与记录顺序。该路径避免年度读取中整行组筛选的原生工作区累积。空投影保留原schema，完整来源记录验收继续执行。


<a id="walk_forward_model--无成熟标签的预测资格"></a>
### 无成熟标签的预测资格

`research.model.split-manifest`可显式连接`prediction_index`，类型为`research.model-prediction-index.v1`，表名为`prediction_index`。行含`entity_id`、`observation_session`、`observation_time`、`decision_time`、`horizon_sessions`、`eligibility_available_time`、`lineage_hash`。时间带时区，资格和Feature必须在决策时点可用，同一证券、决策会话和horizon唯一。工件的`semantics_hash`须与Feature、Label相同。

预测资格由研究当时可见的资产池产生，不从完整Feature上下文推断。为未来候选保存的历史Feature只用于序列，不能提前成为当前截面节点。显式索引先决定预测键，再连接Feature和真实Label。

Label行缺失或收益为空均保留推理，不能填造未来价格。无完整Feature或完整序列窗口的末端沿现行规则排除。

训练和验证评分仍只使用成熟且有限的标签，跨界purge保持。预测按冻结 fold 的观察日起止选择资格。显式日期范围和滚动日历范围均进入 split 身份。系统不以有限标签的日期极值裁剪资格。测试无有限标签时预测仍发布，评分为空、样本数为零，不登记虚构的零分。预测表的actual、raw_label和evaluation_label为空值，未知标签时间为可空字符串字段中的null而不是`NaT`文本。

开发模式预测索引禁止触及locked holdout决策边界。最终模式将索引按真实决策时点拆成开发和locked两部分，locked资格仅冻结为独立表，不加入开发预测。完整窗口筛选只保留实际合格末端。

正式holdout先登记opened，再在加载回调内读取冻结资格、Feature及真实Label。缺失Label的预测仍保留，评分仅使用成熟finite标签，全部未成熟时指标为null且sample_count为0。显式索引不会代替holdout 访问授权，失败消费不能重置。

输入合同、实现或资格变化需重新准入，旧计划及checkpoint不跨身份复用。

<a id="walk_forward_model--错误处理"></a>
### 错误处理

| 现象 | 处理方式 |
| --- | --- |
| 样本为空或窗口不足 | 检查日历、前置历史、标签成熟时间和 purge 排除记录。 |
| GPU 不可用 | 安装与声明相符的环境，或修改设备声明后重新准入。 |
| 留出区间已消费 | 沿用可复验的成功节点，或选择独立的未来区间。禁止重置账本。 |

<a id="completed-model-input"></a>

## 把已训练模型接入新研究

模型导入用于复用已经完整封存的训练产物。
新研究负责预测和评价，来源训练记录保持原样。

<a id="completed-model-input--开始前"></a>
### 开始前

- 准备可信本地来源运行目录。
- 取得完整 split 和 fit 工件身份。
- 取得来源 fit 和 split 节点标识。
- 保留模型、处理器、权重、源码及窗口文件。

`split` 工件保存样本划分。`fit` 工件保存训练产物。
计算步骤图（DAG）规定节点依赖。
正式结果包（Result）保存本次预测与评价。

<a id="completed-model-input--接入流程"></a>
### 接入流程

1. 在新研究包中声明 `research.model.import`。
2. 填入来源运行、工件身份和节点标识。
3. 将导入输出连接到预测和评价节点。
4. 准入新研究包。
5. 执行研究并检查正式 Result。

算子版本 `1.0.0` 独立于框架版本。
按时点可见（PIT）和最终留出集规则继续生效。

`research.model.import`（1.0.0）接收可信本地研究封存的完整split与fit工件，输出`splits: research.model-split-manifest.v2`和`models: research.model-fits.v2`。新DAG可继续predict、fold-metrics、selection及统计。不需要重复执行Feature、Label、split或fit。

<a id="completed-model-input--声明导入节点"></a>
### 声明导入节点

在新研究包的计算图中声明节点：

```yaml
operator_id: research.model.import
operator_version: 1.0.0
parameters:
  source_run_root: <来源运行目录的绝对路径>
  source_fit_artifact: <完整fit工件身份>
  source_split_artifact: <完整split工件身份>
  source_fit_node_id: model_fit
  source_split_node_id: model_split
```

<a id="completed-model-input--准备和执行规则"></a>
### 准备和执行规则

正式准备读取来源 1 次。准备检查完整封存模型、候选与 fold 集合、配置和依赖。准备还检查训练可见性和来源执行事实。

新计划的节点参数冻结 `source_manifest_json`。声明编译仅校验字段和引用一致性，不在lint阶段扫描模型内容。已有冻结 manifest 在准备时完整复验。

计划读取与恢复只校验冻结声明和引用一致性。执行在复制消费前完整复验来源 1 次。执行仅消费冻结来源，不能替换路径或模型。

<a id="completed-model-input--来源要求"></a>
### 来源要求

来源运行允许保留资源验收失败状态。来源必须存在完成计算且封口的工件。原失败状态、实现、输入、训练边界及资源记录原样保留。

导入不是旧checkpoint成功复用，不补写旧成功状态，也不将当前性能改进追记为来源训练性能。缺少模型、处理器、权重、源码、窗口或来源证明时拒绝导入。

<a id="completed-model-input--输出"></a>
### 输出

Result 将模型索引表绑定导入节点的models端口，使用`research.qlib-model-inventory.v1`收集完整恢复依赖。原模型与split元数据不重写，来源训练与本次预测、评价执行分开记录。最终留出与PIT规则继续沿当前主链验收。


<a id="completed-model-input--错误处理"></a>
### 错误处理

| 现象 | 处理方式 |
| --- | --- |
| 缺少来源文件或证明 | 恢复完整来源运行，重新准入新研究。 |
| 来源身份变化 | 使用冻结来源，或按新来源创建新计划。 |
| 留出评价拒绝 | 检查当前系列账本和实际暴露区间。 |

<a id="holdout-series"></a>

## 研究系列与最终留出集

<a id="holdout-series--开始前"></a>
### 开始前

- 在开发区完成候选、窗口和参数比较。
- 选定长期保留的系列根目录。
- 为同一研究问题固定系列标识和目的。
- 收集这个研究问题已有的留出账本目录。

最终留出集（holdout）用于开发结束后的确认。
系列账本记录已经读取的最终评价日期。
正式结果包（Result）保存本次消费证据。

<a id="holdout-series--声明流程"></a>
### 声明流程

1. 填写 `research_series_json` 的完整声明。
2. 将已有账本写入 `legacy_ledger_roots`。
3. 准入包含最终评价节点的研究包。
4. 执行最终评价。
5. 长期保存系列目录、账本和 Result。

警告：`opened` 状态已经消耗访问资格。
读取或计算失败也不能重置资格。

最终留出集用于一次确认。同一研究问题调整窗口、候选、seed、特征、标签期限或数据版本时，沿用同一个研究系列。系列账本记录已经打开的最终评价区间。新方案与既往区间重叠时，框架在读取目标值前拒绝。

<a id="holdout-series--声明与目录"></a>
### 声明与目录

正式 `research.model.locked-holdout` 节点必须提供 `research_series_json` 字符串，包含完整 JSON 声明：

```json
{
  "series_id": "etf-return-prediction",
  "root": "<系列根目录的绝对路径>",
  "purpose": "确认ETF价格特征对下一会话收益的预测能力",
  "legacy_ledger_roots": []
}
```

`series_id` 使用字母或数字开头的简短目录标识，可包含点、下划线与连字符。`root` 和所有旧账本根使用绝对路径。持久目录为 `root/series_id/`。

`registration.json` 保存完整声明和带时区的实际登记时间。`ledgers/` 保存每次最终评价的 4 阶段消费记录和系列证据。登记时间是系统操作时间，与历史研究的 `fixed_clock` 分别解释。

Root 应放在需要长期保留的项目记录目录中。不同 output/run 共享该 Root 与系列 ID。恢复沿用原计划声明。

已登记的研究问题和旧账本列表不能通过后续调用替换。研究包的 lint/admit 检查声明，运行时登记和打开账本。具体变体仍有独立包、计划、模型及样本身份。

公开 Qlib 示例使用以下参数进入最终评价：

```powershell
python examples/qlib_portfolio/run.py --mode model --output <最终评价输出目录> --research-series-id etf-return-prediction --research-series-root <系列根目录的绝对路径> --research-series-purpose "确认ETF价格特征对下一会话收益的预测能力"
```

开发研究使用 `--mode development`，不打开最终留出账本。多窗口、多候选和多期限比较在开发区完成，选定方案后完成一次最终确认。

<a id="holdout-series--打开与消费"></a>
### 打开与消费

冻结最终评价计划时，框架读取本系列和显式登记旧账本中的已打开区间，将真实暴露写入 `exposed_intervals`。原冻结暴露先随账本持久保存，再发布计划。拟合阶段中断后恢复会复用原计划和原快照。

期间新增的不重叠暴露仅追加到打开证据，不改变原计划身份。实际打开前，在系列级进程锁内重读这些事实、检查与本次留出集的重叠，再原子记录 `opened`。锁释放后才能读取留出集值。

不同变体并发时，共享同一把锁。

重叠按日期闭区间判定，共享一个边界日期也拒绝。既往暴露不因证券子集、数据版本或变体身份变化而清零。完全不重叠的未来区间可以完成下一次确认。

`frozen` 和 `prepared` 未打开数据，不计为暴露，但其原计划与恢复限制继续有效。`opened` 即消耗资格，即使读取前进程退出也不返还。读取或计算失败进入 `consumed_failed`。已有成功节点通过原 checkpoint 恢复或复用，不能重新打开相同留出集。

<a id="holdout-series--旧账本与恢复"></a>
### 旧账本与恢复

已有研究在首次登记时，通过 `legacy_ledger_roots` 列出对应旧账本目录。公开示例可以重复传入 `--research-series-legacy-root`。框架只读核对其计划和状态链，并将所有已打开区间纳入系列。缺失、损坏或声明漂移会阻止最终评价。

历史 Result 和账本内容保持原样。旧账本按显式登记的来源纳入暴露范围。新的正式模型最终评价必须有完整系列声明与证据。旧 checkpoint 不因登记系列而自动获得新实现的恢复许可，已消费节点不能通过新运行再次执行。

Workspace 的原 execution 接续使用原冻结包、计划和系列声明。修改系列参数会改变执行身份，不能在原执行上更换消费边界。系列目录与研究交付物都应长期保存。

<a id="holdout-series--result-与开发验收"></a>
### Result 与开发验收

Result 除 plan/prepared/opened/terminal 外，封存 `holdout-ledger/series.json`。它包含系列声明、登记事实、冻结时和打开前实际观察到的旧账本及其状态链。打开前可新增不重叠暴露。冻结时已存在的打开事实不能丢失，已确认终态不能改变。

系列重叠判断和 opened 前登记在生产读取入口执行。开发用例覆盖同系列变体重叠、并发打开和失败消费。用例还覆盖旧账本缺失和中断恢复。用例检查真实值 loader 是否在登记后才调用。Result 保存本次系列与消费事实，报告直接引用它们。

<a id="holdout-series--已知边界"></a>
### 已知边界

系列约束作用于声明的持久工作区。另建目录、漏列历史账本或把同一问题人为另起名称，不能由本地框架自动识别。原始数据提供给操作者后，框架也无法撤销已经获知的信息。跨证券、期限和数据版本仍按日期隔离，是对最终评价信息复用采取的保守取舍。

<a id="holdout-series--错误处理"></a>
### 错误处理

| 现象 | 处理方式 |
| --- | --- |
| 日期重叠 | 保留既往暴露，改用完全独立的未来区间。 |
| 旧账本缺失或损坏 | 恢复登记过的完整账本。 |
| 系列声明漂移 | 恢复原声明。研究变体继续使用同一系列。 |

<a id="qlib-expressions"></a>

## 用表达式定义因子

<a id="qlib-expressions--开始前"></a>
### 开始前

- 安装框架的 `ml` 可选依赖。
- 将示例表达式模块纳入项目扩展源码。
- 准备已准入的日频矩阵和完整交易日历。
- 明确字段、价格口径、证券池和缺失值政策。

交易会话是交易日历中的一个日频观察单位。
表达式中的 `Ref($close,5)` 读取 5 个会话前的值。
按时点可见（PIT）规则仍约束表达式输入。

<a id="qlib-expressions--计算流程"></a>
### 计算流程

1. 用 `validate_expression` 检查表达式声明。
2. 按 `lookback` 加载输出区间前的历史。
3. 用 `evaluate_expressions` 计算特征。
4. 将表达式和窗口政策写入研究配置。
5. 将特征交给模型或项目分析节点。

返回值保持输入索引和原始行序。
缺失值保留为 `NaN`，后续使用声明的处理器。

不必为每个简单因子手写一套循环。例如 `$close/Ref($close,5)-1` 表示相对五个会话前的收盘价变化。框架复用 Qlib 算子，同时约束回看窗口、缺失值和允许使用的字段。

表达式能计算，不等于已经证明它有效。预测评价与算法测试仍需按研究目标安排。

<a id="qlib-expressions--处理规则"></a>
### 处理规则

`examples/qlib_portfolio/extension/expressions.py` 在已准入的日频矩阵上使用 Qlib 原生算子计算特征。输入为 `datetime/instrument` 双层索引，字段使用普通列，例如价格和成交量。模块不连接数据库、不生成 Qlib `.bin` 文件，也不修改全局 provider 或表达式缓存。

<a id="qlib-expressions--接口"></a>
### 接口

表达式实现属于示例项目的正式算子 bundle，可连同源码复用于其他研究项目。不是框架公共算子。bundle 内从 `expressions` 导入，外部项目应将该模块纳入自己的扩展源码声明。

```python
from expressions import (
    validate_expression, evaluate_expressions, baseline_expressions,
)

spec = validate_expression("$close/Ref($close,5)-1", fields=["close"])
# spec.lookback == 5；前置历史为五个会话。
features = evaluate_expressions(
    frame,
    {"historical_return": "$close/Ref($close,5)-1"},
    fields=["close"],
    min_periods="full",
    sessions=approved_sessions,
    output_start="2024-01-10",
)
```

`validate_expression` 不导入 Qlib 或计算因子。返回值包含 `expression`、依赖 `fields`、历史会话数 `lookback` 和 `operators` 的不可变声明，可用 `to_dict()` 写入研究配置。`evaluate_expressions` 返回同索引、同原始行序的 DataFrame。可选输出区间在计算完前置历史后裁切。

`attrs["qlib_expressions"]` 包含实际窗口政策与每项表达式声明。正式项目应把这些声明纳入现有输入配置，不能依赖 Parquet 自动保存属性。

调用方提供充分前置历史与完整交易日历。显式 `sessions` 中某证券缺失的日期保持缺失，不把此前有行情的日期当成上一交易日。没有传入 `sessions` 时使用输入所有证券的日期并集。

日期并集不能识别全市场同时缺失的一天，因此正式研究应显式传入批准的日历。索引必须是日频日期。上市前和停牌状态的可见性与填补政策由项目声明，模块不做前向或后向填补。

<a id="qlib-expressions--窗口与缺失值"></a>
### 窗口与缺失值

- `min_periods="qlib"` 保留 Qlib 算子的原生缺失值和窗口政策。多数滚动算子使用 `min_periods=1`，但标准差和相关性仍有各自的数学样本要求。
- `min_periods="full"` 为默认值。每个滚动算子都要求窗口内的算子输入完整。相关性要求两列均完整。窗口计数同样由 Qlib Count 计算，未满足时输出 NaN。整个表达式在累计依赖历史不足时保持 NaN。
- `Ref`、`Delta` 是离散位移，不把跳过缺失行作为位移。嵌套窗口累加历史需求，例如 `Mean($close/Ref($close,5)-1,20)` 需要24个前置会话。
- 最终无穷值会返回错误，研究必须明确零分母处理。NaN 保留给既有特征缺失政策或 Qlib 处理器。不会自动填为零。
- 不同输出区间在使用同样充分的输入历史时，交集输出应一致。不能仅加载输出区间再期待正确的滚动历史。

<a id="qlib-expressions--允许的表达式"></a>
### 允许的表达式

使用 `$字段名`、有限数值、算术、单次比较，以及显式允许的 Qlib 算子。支持 Ref、Delta、Mean、Sum、Std、Var、Max、Min、Med、Mad、Rank、Count、Slope、Rsquare、Resi、IdxMax、IdxMin、Skew、Kurt、WMA、Quantile、Corr、Cov、Abs、Sign、Log、If 和对应的算术、比较算子。

窗口必须是有限正整数，默认单窗及累计历史不超过252。未知字段、未知算子、未来 Ref、Ref(0)、扩张窗及 EMA 都会拒绝。EMA 的递归历史并非有限整数窗口，不能用一个有限 `lookback` 冒充。

模块仅生成 Feature，不生成未来标签。标签仍由项目根据实际经济问题、可成交价格和成熟时点声明。

因果表达式不能代替数据准入。当天收盘价构造的特征只能在收盘数据已可得后使用，不能用于当天开盘交易。财报、行业、历史成分、复权与市场规则仍走原有 Catalog/PIT 约束。横截面处理仅针对当时可见的声明证券池。

<a id="qlib-expressions--原生标准特征定义"></a>
### 原生标准特征定义

```python
expressions = baseline_expressions("Alpha158", selected=["MA5", "ROC5"], fields=["close"])
features = evaluate_expressions(frame, expressions, fields=["close"],
                                min_periods="qlib", sessions=approved_sessions)
```

`baseline_expressions` 直接读取 Qlib `Alpha158DL/Alpha360DL.get_feature_config()`，不创建其数据加载器。可读取全部原生定义或显式选择特征名。不静默删除不支持的表达式，不附带默认标签、证券池或处理器。

完整定义需要 open、high、low、close、vwap、volume。要保持原生基线窗口口径，应选择 `min_periods="qlib"`。使用 `full` 是显式的研究变体。

算法验收以实际支持的公式和用例为准，表达式求值不等于全部 Alpha 特征已有真实研究结论。

<a id="qlib-expressions--模型处理器"></a>
### 模型处理器

特征处理器支持`ZScoreNorm`与`CSZScoreNorm`：

- `ZScoreNorm` 使用训练样本拟合均值和总体标准差，预测复用封存状态。拟合起止日由实际训练索引确定，不接受调用方覆盖。
- `CSZScoreNorm` 仅允许 `infer feature`，支持 `method="zscore"` 或 `"robust"`，在每个会话的可见截面内处理。
- `RobustZScoreNorm`、Fillna、DropnaLabel与learn标签CSRankNorm按模型声明使用。

处理器没有改变最终 holdout、标签成熟、候选选择和生产读取规则。固定量价和选定Alpha子集的声明、独立手算与正式入口见[量价与选定Alpha基线](#qlib-factor-baselines)。完整训练与预测说明见 [Qlib 模型研究](#walk_forward_model)。

<a id="qlib-expressions--错误处理"></a>
### 错误处理

| 现象 | 处理方式 |
| --- | --- |
| 未知字段或算子 | 按允许列表修改表达式。 |
| 结果出现无穷值 | 在研究声明中明确零分母政策。 |
| 窗口输出缺失 | 检查前置历史和完整日历中的缺失会话。 |

<a id="qlib-factor-baselines"></a>

## 先用固定特征建立研究基线

<a id="qlib-factor-baselines--开始前"></a>
### 开始前

- 安装框架的 `ml` 可选依赖。
- 准备已准入日线和完整交易日历。
- 按因子集合补齐字段映射和前置历史。
- 使用 Qlib `0.9.7`。

基线是固定的比较起点。
本页的 3 个集合共包含 48 项特征。
按时点可见（PIT）表示特征只使用决策时已知的信息。

<a id="qlib-factor-baselines--使用流程"></a>
### 使用流程

1. 从本页表格选择因子集合。
2. 用 `factor_suite` 取得完整声明。
3. 用 `evaluate_factor_suite` 计算特征。
4. 将声明正文写入研究配置。
5. 按[模型研究](#walk_forward_model)执行开发评价。

使用公开示例时，通过 `--factor-suite` 选择集合。
命令与输入映射见[Qlib 示例](../examples/qlib_portfolio/README.md)。

先比较一组固定、说得清楚的特征，再判断 AI 提案是否有帮助。这里的量价与选定 Alpha 特征用于这种基线比较。“选定子集”不表示全部 Alpha158 或 Alpha360 已完成独立验收。

<a id="qlib-factor-baselines--处理规则"></a>
### 处理规则

公开示例在已准入日线工件上提供三套固定因子声明。生产数值计算调用 Qlib0.9.7 原生算子，开发验收按因子名手算。声明、字段、历史跨度和窗口政策随研究封存，结果进入既有模型六节点和正式 Result。

| 集合 | 项数 | 依赖字段 | 默认窗口政策 | 前置历史 |
| --- | ---: | --- | --- | ---: |
| `volume_price_v1` | 8 | close、volume | full | 最多5会话 |
| `alpha158_selected_v1` | 22 | open、high、low、close、vwap、volume | qlib | 最多5会话 |
| `alpha360_selected_v1` | 18 | open、high、low、close、vwap、volume | qlib | 最多5会话 |

<a id="qlib-factor-baselines--调用与封存"></a>
### 调用与封存

模块位于 `examples/qlib_portfolio/extension/`，因子计算只接收 DataFrame 和显式交易日历。输入索引为 datetime/instrument，日线字段含义、价格口径、成交量单位和证券池由原 Catalog/PIT 准入固定。

```python
from factor_baselines import factor_suite, evaluate_factor_suite

suite = factor_suite("alpha158_selected_v1")
features = evaluate_factor_suite(
    admitted_frame, suite, sessions=approved_sessions,
    output_start="2024-01-10", output_end="2024-04-30",
)
```

`factor_suite` 返回 `qlib-factor-suite-v1` 映射。映射包含集合名、基线、Qlib 版本、窗口政策、依赖字段和最大前置历史。每项特征还包含 formula、fields、lookback、operators 和 window_sessions。调用方把声明正文写入研究配置。DataFrame.attrs 只方便本地诊断，不能替代正式封存。数值计算核对实际安装版本为0.9.7。

每项 `lookback` 是观察日之前需要加载的会话数量，`window_sessions=lookback+1` 是包含观察日的输入跨度。正式 Feature 行使用原因子名与该 window_sessions，模型列为 `feature_id__w{window_sessions}`。Alpha360 的 CLOSE0 只需当前收盘，CLOSE5 需要当前及五会话前的收盘。位移依据声明日历，缺失会话保留缺失。

<a id="qlib-factor-baselines--量价公式"></a>
### 量价公式

| 因子 | 公式及含义 |
| --- | --- |
| volume_ratio5 | 当前成交量 / 五会话平均成交量，分母加1e-12 |
| volume_change1 | 当前成交量 / 前一会话成交量 - 1，分母加1e-12 |
| volume_dispersion5 | 五会话成交量样本标准差 / 平均成交量，分母加1e-12 |
| price_volume_correlation5 | 五会话收盘价与 log(volume+1) 的相关性 |
| volume_weighted_return5 | 五会话价格收益率的成交量加权均值，权重和加1e-12 |
| up_volume_share5 | 五会话上涨价格变化乘成交量的和 / 全部绝对价格变化乘成交量的和，分母加1e-12 |
| down_volume_share5 | 五会话下跌价格变化乘成交量的和 / 全部绝对价格变化乘成交量的和，分母加1e-12 |
| volume_change_balance5 | 五会话成交量变化之和 / 绝对成交量变化之和，分母加1e-12 |

滚动量价特征包括观察日。价格收益和量的变化还需前一会话。因此，依赖变化的 5 会话因子需要 6 根输入日线。成交量允许为零，不能为负。价格必须为正。

输入缺失保留缺失，无穷值拒绝。分母的1e-12保留公式中明确声明的零量政策，不能替代缺失处理。

<a id="qlib-factor-baselines--选定alpha集合"></a>
### 选定Alpha集合

Alpha158 子集直接读取 `Alpha158DL.get_feature_config()` 中这些原生定义：

- K线9项：KMID、KLEN、KMID2、KUP、KUP2、KLOW、KLOW2、KSFT、KSFT2。
- 当日相对价格4项：OPEN0、HIGH0、LOW0、VWAP0。
- 五会话9项：ROC5、MA5、STD5、MAX5、MIN5、RSV5、CORR5、VMA5、VSTD5。

Alpha360 子集直接读取 `Alpha360DL.get_feature_config()` 中 CLOSE、OPEN、HIGH、LOW、VWAP、VOLUME 的0、1、5会话位移，共18项。价格字段均除以观察日收盘价。成交量字段除以观察日成交量加1e-12。Alpha158 的 ROC5 是五会话前收盘 / 当前收盘，不能把它解释为常见的当前 / 历史 - 1。

`min_periods="qlib"` 保留原生部分窗口政策，滚动标准差使用样本标准差。相关性需要至少两组有效配对。按Qlib0.9.7口径，两列各自的窗口样本标准差不超过2e-5时输出缺失。

`full` 为显式的完整窗口变体，每个滚动输入必须有五个有效会话，累计前置历史不足也保持缺失。原生部分窗口不会改变 Ref 位移或缺失会话。

<a id="qlib-factor-baselines--时间与算法验收"></a>
### 时间与算法验收

当天完整日线只有在收盘数据已可见后才能成为特征。本例在下一会话09:30决定，观察时间取前一会话收盘，可见时间按 next_session_open 准入确定。模型样本继承前一会话15:00观察时间，样本会话仍是下一会话的决定日。

模型切分使用观察时间所属会话分组，purge依据真实决定时间、标签终点与可见时间。开发测试按冻结日历手算成员和角色。不能用当日收盘量价生成当日开盘决策。

财报、成分、行业、复权和市场规则继续遵守历史可见性合同。

`factor_baseline_oracle.py` 只使用标准库。`validate_factor_suite` 核对固定集合、原生公式、依赖、窗口和版本。`independent_factor_values(suite, history)` 对按同证券、同日历排列的截至观察日行情逐项手算，返回浮点数或None。

缺失会话应在 history 中保留对应的空字段行，不能压缩历史。开发用例使用固定行情、声明和预期 Feature。用例核对数值、缺失状态、固定键全集和时间。独立参考不调用生产求值器。数值核对对price_volume_correlation5及同定义CORR5使用绝对1e-8容差。

其余因子保持相对1e-10、绝对1e-12。原生滚动相关性存在消减误差。低波动价格与成交量数值大的窗口会出现这种误差。合成正式数据的最大绝对差为 2.04e-9。独立中心化手算保留8 位小数精度，1e-6扰动仍拒绝。

缺失状态、平坦阈值和时间事实使用原合同。

已有 RobustZScoreNorm/Fillna 和横截面处理器足够消费这些因子。训练统计仅在合格训练期拟合，预测复用封存状态。选定集合不附带标签、证券池或新的处理器拟合范围。

<a id="qlib-factor-baselines--已知边界"></a>
### 已知边界

独立手算覆盖这48项固定定义，Alpha158的22项与Alpha360的18项是选定子集。通用表达式模块可读取更多原生定义，完整Alpha158/360的独立金融验收不属于这份交付。

特征数值检查与未来扰动不能代替输入PIT准入、正式Result发布和最终holdout规则。量价与 Alpha 子集的正式研究流程按公开示例的同一准入、运行、报告和恢复流程验收。没有真实市场收益结论。

<a id="qlib-factor-baselines--错误处理"></a>
### 错误处理

| 现象 | 处理方式 |
| --- | --- |
| Qlib 版本不符 | 使用声明要求的 Qlib 0.9.7。 |
| 字段不全 | 补齐集合所需字段的 Catalog 和输入映射。 |
| 特征出现缺失 | 检查会话缺口、前置历史和窗口政策。 |

<a id="qlib-model-results"></a>

## 保存模型，让预测可以重现

<a id="qlib-model-results--开始前"></a>
### 开始前

- 完成受支持 Qlib 模型的训练。
- 在 `ResultSpec` 中选择模型索引表。
- 保留与模型相符的依赖环境。
- 只加载可信本地模型。

模型索引表说明每个模型保存在哪里。
处理器保存训练期学到的标准化和缺失值规则。
正式结果包（Result）同时保存表和支持文件。

<a id="qlib-model-results--读取顺序"></a>
### 读取顺序

1. 用 `ResultStore.open_snapshot` 打开正式结果包。
2. 读取模型索引表。
3. 按 `artifact_key` 和 `source_path` 读取支持文件。
4. 准备与封存顺序一致的特征输入。
5. 用 `predict_bundle` 执行显式预测。

字节校验只检查内容。显式预测才加载模型和处理器。
模型索引表未进入 `ResultSpec` 时，模型仍在原运行工件中。如果运行目录包含 `research.semantics.json` 与 `research.identity.json`，封存 `research.qlib-model-inventory.v1` 时还会同时在 Result 顶层写入 `model-provenance.json`（纳入 `ResultBundle.control_files`），并将对应 `split`/`fit` 工件根下的 `artifact-metadata.json` 一并写入 `support/<artifact_key>/artifact-metadata.json`。

训练结束后，光保存一个指标不够。还需要模型文件、数据处理器、特征顺序和训练配置。它们一起决定恢复后是否还能产生相同预测。下面说明模型随结果包交付和检查的方式。

<a id="qlib-model-results--从已发布-result-正式导入模型"></a>
### 从已发布 Result 正式导入模型

后续研究如需通过 `research.model.import` 复用已训练模型，可直接使用自包含的 `source_result_directory`（可选 `source_result_store`，默认为 Result 目录上三级 ResultStore 根）：

- `source_result_directory` 与旧版 `source_run_root`、`source_fit_artifact`、`source_split_artifact`、`source_fit_node_id`、`source_split_node_id` 五项运行目录字段严格互斥。
- 准备与运行阶段先按 Result 校验 `model-provenance.json`、正式表以及 `support/` 支持文件（含 `artifact-metadata.json`），核验通过后直接从已发布 Result 还原 `splits` 与 `models` 工件，即使原 `run_root` 已归档删除也可完整复现并预测。
- 本合同生效前发布的旧版历史 Result 未封存 `model-provenance.json` 或 `artifact-metadata.json`；`research.model.import` 会明确拒绝并提示：若只需对历史 Result 做离线预测，请继续使用 `ResultStore.open_snapshot` 与 `predict_bundle`，如需正式图导入则须按当前版本重新运行并发布 Result。

<a id="qlib-model-results--处理规则"></a>
### 处理规则

序列 split 在同次执行中只构建 1 次完整基础 Feature context。窗口资格计算使用局部副本。标签连接复用基础表。原有历史范围、PIT 和来源校验继续生效。

同次 fit 按 fold 调度候选，同一进程最多保留一个 fold 的已验证序列窗口绑定。候选处理器与模型仍分别训练，跨 fold、worker 或运行重新绑定。validation 预测也只在当前 fold 复用绑定。缓存的四张表纳入节点预算，切换 fold 后释放，正式输出仍按冻结候选与 fold 顺序归并。

序列读取按当前样本批或每日横截面批向量化取窗。读取复用 Qlib 底层索引与填补政策。系统不展开全历史稠密窗口。

样本顺序、重复索引、尾批及权重保持原生含义。训练、预测和早停仍使用上游模型实现。

评价逐列检查特征类型和无穷值，只物化标签矩阵并按封存顺序执行 learn 处理器。PIT、样本身份、标签有限值与返回顺序沿用原合同。fold 成员通过同次样本索引定位，索引及查找引擎在消费期间持续计入预算。并行 fit 在容量计算和启动 worker 前释放父进程的闲置数据。释放范围包括完整样本、序列窗口和位置表。子进程仍独立验证冻结输入。

ResultSpec 选中 `research.qlib-model-inventory.v1` 模型索引表时，Result 同时封存成功模型的配置、模型文件和处理器状态。模型索引表来自 fit 或 holdout 输出。每份 Result 的 schema_id 保持唯一。

索引表成功行使用 `status=fitted`，并声明 `config_path` 与 `model_path`。配置中的 `model_path` 必须与索引表一致，`processor_files` 按 `infer`、`learn` 列出处理器相对路径。所有路径相对该模型工件根目录。

只封存清单明确引用且已经提交的文件，失败候选不交付模型。未在 ResultSpec 中选择模型索引表时，模型文件留在运行工件中。

模型和处理器使用现有 ResultSupportFile，位于 `support/<artifact_key>/<source_path>`。其摘要沿用 ExternalArtifactStore 的提交记录，不另建模型存储。Result 发布后可独立校验模型字节，不需要原运行目录，也不会反序列化或执行模型。

读取模型文件时，从模型索引表的 ResultTableManifest 取得 `artifact_key`，再调用 `ResultStore.read_support_bytes(bundle, artifact_key=..., source_path=...)`。多个工件可能使用相同文件名，不能仅按文件名选择首项。模型加载与预测仍须使用受支持的 Qlib 模型及相符环境。

显式恢复预测前，用 `ResultStore.open_snapshot` 校验 Result。读取模型索引表后，以 `Result目录/support/<模型表artifact_key>` 作为模型根目录，将索引表对应行交给 `research.modeling.qlib.predict_bundle`。配置路径仍相对这一根目录，不需要改写配置或复制回原运行目录。推理输入只提供特征。已封存的处理器加载后不重新拟合。


<a id="qlib-model-results--模型证据与序列窗口"></a>
### 模型证据与序列窗口

研究设计、模型配置、预测、误差和窗口由正式表及ResultSupportFile关联。最终评价的plan、prepared、opened、terminal与series.json随Result保存。JSON不复制完整序列表。

序列 bundle 和输入使用 `research.qlib-sequence-model-bundle.v2`、`research.qlib-sequence-input.v2`。共享 context 以 `context_index:int64` 定位证券会话，members 只保存 `sample_id/step/context_index`。模型子集保留研究级编号。生产窗口构建检查原始特征、时点、成员、末端资格及 raw 标签，开发用例覆盖缺失与边界。

模型加载使用相符环境和当前工件合同。历史Result和封存模型文件保持原样。输入或实现变化后重新准入，原有holdout消费记录继续有效。完整合同见[模型研究](#walk_forward_model--正式表引用式模型事实)。

<a id="qlib-model-results--外部研究回测统计"></a>
### 外部研究回测统计

项目可以在正式Result保存Qlib等开源引擎产生的研究回测统计。使用项目专属artifact/schema，明确engine及版本、信号时点、成交假设、费用、样本期和计算实现。claim限于research_observation。

此类输出不使用LEAN simulation.v2执行表类型，也不声明通过LEAN资金、T+1、权益或成交规则验收。报告以“外部研究回测统计”展示，模型分数不直接解释为预期收益。

项目算法和原文参数仍在项目bundle内，第三方实现及许可、实际配置和结果引用随研究保存。已有模型、留出账本和结果发布规则不因增加外部统计而改变。实际交易研究继续使用LEAN正式路径。

显式预测资格的测试输出可包含未成熟Label：prediction仍为有限模型输出，actual、raw_label、evaluation_label为null，未知Label时间为null。IC、损失及分组统计只对finite实际标签计算，不能为评分删除同日其他预测或改变GAT图节点。交易消费者可使用全部合格预测。

整个测试fold无成熟标签时，test指标为null且sample_count=0，不作为零分登记。资格输入与fold边界见[滚动模型](#walk_forward_model--无成熟标签的预测资格)。

<a id="qlib-model-results--错误处理"></a>
### 错误处理

| 现象 | 处理方式 |
| --- | --- |
| 模型索引表缺失 | 检查 ResultSpec 是否选择模型索引表。 |
| 支持文件缺失或校验失败 | 恢复完整正式结果包。 |
| 恢复预测环境不符 | 使用封存配置要求的依赖和设备。 |

<a id="qlib-portfolio-risk"></a>

## 把预测变成有约束的持仓目标

<a id="qlib-portfolio-risk--开始前"></a>
### 开始前

- 准备决策时可见的历史收益和证券顺序。
- 准备实际持仓、基准和风险输入。
- 声明风险方法、窗口、约束及失败政策。
- 按[风险组合示例](../examples/qlib_risk/README.md)安装依赖和 LEAN。

目标权重是希望持有的比例。实际持仓取决于真实成交。
协方差描述收益之间的共同变化。
求解器在声明约束内计算目标权重。

<a id="qlib-portfolio-risk--使用流程"></a>
### 使用流程

1. 选择普通组合、增强指数或 `TopkDropout` 方法。
2. 固定历史窗口和决策可见时间。
3. 在研究包中声明项目扩展和优化参数。
4. 执行研究包。
5. 检查风险诊断表和目标权重。
6. 检查 LEAN 的实际成交与账户结果。

正式结果包（Result）分别保留目标和实际成交。
求解失败时，按冻结政策记录失败、放宽或保留持仓。

预测给出排序或分数，组合构建决定每只证券配多少。这里复用 Qlib 的风险估计和优化组件，在声明的约束内计算目标。成交、费用与账户变化继续交给正式仿真。

求解成功不是策略盈利证明。求解失败、数据不足或约束不可满足，应体现在结果与诊断中。

<a id="qlib-portfolio-risk--处理规则"></a>
### 处理规则

组合风险使用[项目扩展](../examples/qlib_risk/extension/README.md)进入正式ResearchPackage。风险估计、目标优化、LEAN日频执行及报告各保留自己的输入和输出。

<a id="qlib-portfolio-risk--数据与金融口径"></a>
### 数据与金融口径

协方差采用Qlib 0.9.7的RiskModel和ShrinkCovEstimator。经验协方差先去均值，再以会话数N为分母。固定收缩alpha=0.1、常方差目标。

收益单位为小数，不乘100、不年化。每个历史收益及其成熟时点必须在决策时可见，完整窗口必须覆盖固定证券集合。

普通优化支持逆波动、最小方差、风险平价和均值方差。只做多并满仓。均值方差区分预期收益与标准化分数，缩放选择进入配置。

双边换手为sum(abs(w-w0))，与实际成交换手分别报告。逆波动不支持换手约束。

增强指数优化超额收益减去风险惩罚，使用因子暴露、因子协方差和残差方差。基准偏离、因子偏离、强制持有、强制卖出和换手预算进入约束。强制卖出覆盖同证券的强制持有，沿用固定Qlib方程。

TopkDropout使用bottom/top筛选和实际持有会话数。保留持仓维持实际权重，新买证券均分可用资金乘risk_degree，剩余作为现金。持有期限可能阻止计划卖出。交易限制由LEAN及冻结的中国市场规则处理。

<a id="qlib-portfolio-risk--求解状态与最终目标"></a>
### 求解状态与最终目标

SciPy与CVXPY返回的实际状态分别保存。默认只接受原约束成功且最终残差在容差内的目标。显式允许换手放宽时，每次尝试单独记录放宽项。

失败保留原持仓仍记录对当前约束的残差。返回权重等于原持仓不能作为回退判据。

增强指数先按epsilon截断小权重，再归一化，随后复核长仓、满仓、换手、基准和因子暴露约束。后处理越界产生postprocessing_rejected。目标不能进入执行。全相同分数的缩放与逆波动零波动输入明确拒绝。

风险方法、估计器及窗口进入冻结设计，模型拟合与最终holdout绑定同一设计。Result保存risk_inputs、risk_optimization_results、risk_optimization_attempts、risk_constraint_residuals及targets/benchmarks，包括证券、可见时点、求解器版本、状态、目标、约束和回退。开发测试手算风险矩阵、目标值及约束。系统通过正式组合目标端口交付冻结目标。LEAN 在下一会话开盘消费目标。Result 保存实际订单、意图、日终账户、策略轨迹和费用指标。

<a id="qlib-portfolio-risk--验收与范围"></a>
### 验收与范围

[公开示例](../examples/qlib_risk/README.md)用合成Parquet和初始全现金状态完成单次调仓。四种普通组合有直接Qlib对照与手算。增强指数覆盖原问题可行、强制卖出冲突、显式放宽、求解错误、原持仓正好最优、截断后越界。

执行范围覆盖六种方法，目标与实际成交分别保留。停牌等执行限制由LEAN处理。

动态多次持仓反馈、真实基准和真实风险因子快照需要在研究包中另行声明。组合数值和目标可行性不证明策略盈利。项目扩展不申请公共算子晋级。

<a id="qlib-portfolio-risk--错误处理"></a>
### 错误处理

| 现象 | 处理方式 |
| --- | --- |
| 原约束不可满足 | 查看求解状态、尝试记录和约束残差。 |
| 后处理目标越界 | 检查 `postprocessing_rejected`，停止向执行端交付目标。 |
| 目标与实际持仓不同 | 对照 LEAN 订单、成交、现金和市场限制。 |

<a id="qlib-report"></a>

## 读懂模型与策略报告

<a id="qlib-report--开始前"></a>
### 开始前

- 准备已经发布的正式结果包（Result）。
- 取得结果标识和实际表标识。
- 安装模型图形所需的 `ml` 可选依赖。
- 选择尚不存在的报告输出路径。

模型报告使用预测表。交易报告使用同一仿真工件的正式表。
报告请求是 YAML 文件，用于选择表、窗口和图形。

<a id="qlib-report--生成报告"></a>
### 生成报告

1. 按本页示例创建请求文件。
2. 将请求中的标识改为 Result 的实际标识。
3. 设置日期窗口和读取预算。
4. 运行 `report` 命令。
5. 用浏览器打开输出的 HTML 文件。

命令中的尖括号内容是待替换参数。
报告只读取 Result，不重新训练或执行交易。

模型预测准不准，与按这个预测交易能不能得到预期结果，是两个不同问题。模型报告看预测与样本外评价。组合报告看净值、回撤、仓位、交易和费用。两类图表都从正式 Result读取数据。

<a id="qlib-report--处理规则"></a>
### 处理规则

HTML 报告从已封存 Result 的预测表或正式组合表生成。请求绑定实际 Result ID、表和窗口。报告不提高声明结论级别。读取只有列投影和有界批次，不访问数据库或重新训练模型。

```powershell
python -m research_pipeline report --result <Result目录> --result-store <ResultStore根目录> --format html --request <报告请求.yaml> --output <报告.html>
```

携带研究包的报告使用同一入口：`report --package <研究包目录>` 加上上述报告参数。`markdown` 与 `json` 继续生成正式指标摘要，不接受图形 request。

<a id="qlib-report--模型请求"></a>
### 模型请求

```yaml
contract_version: qlib-research-report-v1
result_id: <实际 Result ID>
table_id: <实际预测表 table_id>
selection:
  candidate_id: ridge
  stage: validation
  fold_id: fold-1
  horizon_sessions: 1
window:
  start: '2020-01-01'
  end: '2020-03-31'
columns:
  instrument: entity_id
  datetime: observation_session
  score: prediction
  label: actual
method:
  graphs: [group_return, pred_ic, pred_autocorr]
  groups: 5
  ic_methods: [IC, Rank IC]
  lag: 1
  reverse: false
budget:
  max_rows: 100000
  memory_bytes: 268435456
```

选择范围同时约束候选、阶段、fold 和预测周期。单个报告不能混入其他候选或周期。`stage: test` 配合 `fold_id: '*'` 只用于 selection 已产生的唯一滚动输出。重复证券日期仍返回错误，并列出来源，不采用最后一条覆盖。

预测表使用统一模型 v2 字段，其中 `observation_session` 必须是 Arrow date32，`score_semantics` 明确 `raw_return_prediction` 或 `ranking_score`。`actual` 始终是原始未排名标签。报告使用 instrument/datetime MultiIndex。排名分数不计算原始收益 MSE。

<a id="qlib-report--图形方法"></a>
### 图形方法

- 分组收益使用 Qlib 的截面排序、每组 floor(n/N) 和算术累计方法。余数样本不进入分组，实际数量随报告列出。这是诊断曲线，不是复利资金净值。
- IC/Rank IC 分别使用 Pearson 和 Spearman。Qlib 接口显式接收 `methods=(IC, Rank IC)`。
- 预测自相关按证券对分数平移 lag 个观察值，计算截面排名相关。
- 样本不足、常量分数、常量标签导致的未定义统计保留为缺失，并显示对应会话数。常量 IC 或单日结果仍可展示有效统计，省略无法拟合的分布图。
- HTML 显示样本数、缺失数、MSE（仅原始收益预测）、平均 IC/Rank IC、Result 引用、声明限制与指标摘要。

结果表按需要的列分批读取。筛选后先检查行数和内存预算，再转换 pandas。预算保留 Arrow、pandas 和图形计算的工作空间。超限要求缩小窗口或增大预算，不自动抽样。

<a id="qlib-report--文件与依赖"></a>
### 文件与依赖

输出是单个 HTML，内嵌 Plotly 脚本一次，可以离线打开。采用排他原子写入，已有路径不覆盖，也不写回封存 Result。模型图使用 Qlib、Plotly、statsmodels、matplotlib。由项目的 ML 可选依赖提供。

<a id="qlib-report--组合与策略请求"></a>
### 组合与策略请求

Qlib组合和项目策略统一使用LEAN结果报告。请求通过同一 `report --format html --request` 入口绑定8 张执行表和 `metrics` 指标表。9 张表必须来自同一 simulation 工件。

```yaml
contract_version: lean-research-report-v2
result_id: <实际 Result ID>
tables:
  daily: <实际 daily table_id>
  orders: <实际 orders table_id>
  intents: <实际 intents table_id>
  trace: <实际 trace table_id>
  fills: <实际 fills table_id>
  positions: <实际 positions table_id>
  account_events: <实际 account_events table_id>
  lifecycle: <实际 lifecycle table_id>
  metrics: <实际 metrics table_id>
budget:
  max_rows: 100000
  memory_bytes: 268435456
```

表ID以实际Result为准。9 张表合计共享行数和内存预算。超过预算时停止，不自动抽样。报告从已封存表读取结果，不连接数据库、不执行交易或重新训练。

HTML展示收益与回撤、资金使用、双边成交额、费用、逐日账户和订单明细。正式指标保留实际单位、样本区间和计算状态。成交费用已计入账户权益，不重复扣除。报告使用实际初始权益和逐日权益展示净值。

LEAN日线与一分钟的执行时点、资金及交易规则见[LEAN执行](lean-spot-and-futures.md#lean-execution)。报告输出为单个可离线打开的HTML，已有文件不覆盖。

<a id="qlib-report--已知限制"></a>
### 已知限制

报告展示正式指标和声明限制。生成图形不代表预测有效或可交易收益。报告不补造没有封存的基准、超额收益或假设成本曲线。框架只读取当前合同的Result和报告请求。

<a id="qlib-report--错误处理"></a>
### 错误处理

| 现象 | 处理方式 |
| --- | --- |
| 行数或内存超限 | 缩小请求窗口，或显式增加报告预算。 |
| 证券日期重复 | 检查候选、阶段、fold 和期限选择。 |
| 输出文件已存在 | 改用新的输出文件名。 |
| 统计值缺失 | 检查样本量、常量分数和常量标签。 |

<a id="robust_research"></a>

## 稳健研究与统计

<a id="robust_research--开始前"></a>
### 开始前

- 明确研究问题、主估计量和比较基准。
- 固定候选全集、样本区间和随机协议。
- 准备已准入的特征和标签工件。
- 将统计方法及指标定义写入研究包。

稳健统计用于描述估计误差和选择偏差。
按时点可见（PIT）规则约束输入信息。
最终留出集（holdout）独立于开发选择。

<a id="robust_research--设计与读取流程"></a>
### 设计与读取流程

1. 声明样本切分和标签重叠政策。
2. 声明预处理的拟合范围。
3. 固定统计方法、检验方向和校正规则。
4. 执行正式研究包。
5. 读取 Result 的指标和统计工件。
6. 按实际样本、退化状态和限制解释结论。

通用统计函数不会自动组成完整项目流程。
项目扩展负责具体因子、分组和事件研究算法。

`research_pipeline.research` 提供项目无关的分钟研究原语、样本外验证、搜索治理和稳健统计。它只消费数据平面工件，不连接数据库，也不发布正式因子库。完整因子研究方法由项目扩展维护。

<a id="robust_research--统计名称"></a>
### 统计名称

| 名称 | 用途 |
| --- | --- |
| HAC（异方差与自相关稳健误差） | 估计存在异方差和时间相关时的误差 |
| SPA（优越预测能力检验） | 检验候选相对基准的预测能力 |
| purge（清除跨界标签） | 删除跨越样本边界的标签 |
| embargo（隔离区间） | 在样本边界保留隔离会话 |
| BY（Benjamini–Yekutieli 校正） | 控制依赖检验中的错误发现率 |

<a id="robust_research--能力"></a>
### 能力

- 统计：HAC、重叠标签修正与多重检验校正。
- 验证：purge/embargo K-Fold、walk-forward、fit 审计、唯一候选或完整候选族 holdout，以及完整试验账本。

模型使用六节点 Runtime，保留候选拟合和 holdout 内层状态机。结果结论沿用声明事实。

IC、分组收益和公告市场模型这类完整研究方法留在项目。ResearchPackage、Operator bundle 和 metric_definitions 冻结算法、表、单位及指标定义。开发验收用手算与确定性样本。项目分析遵守生产 PIT、标签隔离、最终留出与 Result 合同。

<a id="robust_research--研究语义与项目分析"></a>
### 研究语义与项目分析

公共 `ResearchSemantics v1` 由 FeatureSetArtifact、LabelArtifact、EstimandSpec 和
HypothesisSpec 组成。Feature 每行包含决策时点和来源实际可见时间。Label 每行包含决策时点、第一条真实观测、最后一条真实观测与可见时间。

第一条观测必须严格晚于决策时点。项目扩展只返回键和值，时间事实由框架根据已准入数据附加。

IC、分组收益和公告市场模型这类完整研究方法不在公共 Operator 或 Metric 注册表。
项目在 ResearchPackage、Operator bundle 与 `metric_definitions` 中冻结算法、表结构和指标定义。实现验收使用确定性样本、手算和必要的差分测试。项目准入前不能把
历史参考样本的结论当成当前公共能力。项目分析遵守 PIT、标签隔离和正式 Result 合同。


<a id="robust_research--失败关闭"></a>
### 失败关闭

系统拒绝标签泄漏、未来发布和最终修订冒充历史修订。系统也拒绝缺 PIT 暴露、test/holdout 选参和未冻结搜索空间。缺失试验和非法预处理同样导致拒绝。holdout 只有唯一候选确认和完整候选族确认两种模式。后者必须在打开前同时冻结候选全集、BY 这类校正规则、alpha、方向、主估计量和随机协议。

无值预检失败不消耗，`opened` 后失败仍消耗，完整候选族随后永久退役。未参与预声明选择规则的区间统一叫 `diagnostic`。容量指标只是研究代理，不是成交能力承诺。

真实统计输出使用版本化 `MetricDefinition`。定义绑定输入 Artifact 类型、输出 schema、单位和频率。定义还绑定年化、无风险利率、缺失值、方向和实现字节摘要。

项目使用多候选统计时，声明必须固定主估计量、候选全集和比较基准。声明还必须固定 HAC 或聚类政策、校正规则和随机协议。正式指标来自实际生产表。通用统计函数不会自动组成完整项目流程。

矩阵算法的开发用例应同时覆盖普通矩阵、宽矩阵、全零首行和线性依赖。普通矩阵按列满秩
设计。宽矩阵的目标秩为 `min(列数, 非零有效行数)`。实际统计结果保存样本范围、
退化状态及所用处理政策，不能把缺失结果填成正常指标。

正式因子库写入仍必须使用 `factor_calc.publish`，并在写库前取得用户确认。

<a id="robust_research--分钟统计-profile"></a>
### 分钟统计 profile

分钟研究使用 `MinuteStatisticsProfile v1`，输入是带 `decision_at_ns / entry_at_ns / exit_at_ns`、候选 ID、观察 ID 和收益的原始标签工件。框架按真实 entry/exit 重叠数推导 HAC lag 下限，并以最长标签跨度推导 embargo 下限。ResearchPackage 可以选择更保守的值，但不能降低下限。train、validation、test 边界在读取测试结果前锁定，跨边界标签和 embargo 区间只会被 purge，不会被挪到相邻集合。

trial universe须非空、唯一并稳定排序，固定时钟、候选、指标、方向、alpha和依赖假设共同形成清单身份。每个候选test集至少30个有效观察，研究包只能提高下限。失败和退化候选保留终态，不能删除后重新计算显著性。支持Holm与Benjamini–Yekutieli校正。

当前`research.statistics.minute` Runtime adapter只接受单候选、单标的有序标签来源。底层profile的数据结构不能当作主DAG已经支持多候选来源的证明。统计工件保存观察、split分配、推断、校正、profile与trial身份。

HAC或embargo低于重叠下限、样本不足或统计退化时拒绝或记录失败。结论上限为`historical_intraday_research_observation`，不表示实时可用、可交易或生产绩效。

<a id="robust_research--错误处理"></a>
### 错误处理

| 现象 | 处理方式 |
| --- | --- |
| 样本不足或统计退化 | 保存失败或退化状态，检查声明与实际样本。 |
| HAC 或 embargo 低于下限 | 按真实标签重叠提高声明值。 |
| 试验记录缺失 | 恢复完整候选全集及终态记录。 |
