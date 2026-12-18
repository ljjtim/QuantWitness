# 运行、恢复与资源

已准入的 DAG 按冻结依赖执行。通过运行事件、已提交 checkpoint 与 Result 确认执行和交付状态。

## 导航

- [执行、检查点与恢复](#runtime)
- [进度、产物与回收](#runtime-progress)
- [预算、资源池和分钟调度](#project_resource_budgets)
- [实现身份、开发验收与测量](#implementation-identity-scope)

[术语表](index.md#常用名称)。

<a id="runtime"></a>

## 运行、中断与恢复

运行阶段调度计算，提交已验收工件并按记录恢复。

### 使用顺序

固定准入计划、来源、算子 bundle、预算、clock 和 seed，用 `run` 创建运行目录。中断后先 `inspect`，再按建议选择 `resume`、`retry-node` 或 `rerun-from`。报告直接消费已发布 Result。命令中的尖括号表示待替换值。

### 处理规则

Runtime 只执行已经准入的 typed operator DAG。调用方不能传入 callable、动态模块或另一套 action dispatcher。

正式主 DAG 默认 `--mode deterministic_serial --workers 1`。`run`、`workspace run/execute` 可显式声明 `bounded_parallel` 或 `partitioned_batch`。workers 默认仍为 1，限制主 DAG 在途节点数，也作为单个模型节点的候选并发上限，不提高资源总量。

恢复使用原 invocation 的 mode/workers、计划和 checkpoint，不改写执行配置。已有Result由报告、分析、比较和导出直接消费。

- `bounded_parallel`：依赖满足的内建节点依照稳定顺序进入有界执行，空出的额度用于后续 ready 节点。
- `partitioned_batch`：当前批次完成并提交后再派下一批，输出仍按节点身份交接。
- 项目节点保持独占，复用现有项目 Worker 和分区恢复。
- 选择、最终训练、holdout 以及其他非纯节点保持独占，不能借并行绕过系列锁和单次消费。

内建节点使用独立 spawn 进程计算。Supervisor 是唯一事件写者和 checkpoint 发布者。工件完整验证及 external 提交通过绑定 run/attempt 的临时通道回到 Supervisor。同一运行继续复用首次验证结果，验证会话不跨进程序列化。

实际并发受总 CPU、内存、scratch 和进程槽共同限制，节点声明预算不能相加超卖。并行模式启用共享资源治理时，先为整次运行取得总容量租约，再向节点分配子租约。同一资源池内其他运行按原排队规则等待可用容量。

该方式保留明确总包络，暂不跨运行细分空闲节点额度。进程总容量计共享 Supervisor 加活动节点专属进程树，POSIX 另计一个共享 resource_tracker。显式资源治理的 process-slots 至少容纳 Supervisor 与最大的单节点专属树。

没有共享治理时，上限由 workers 和计划内进程树声明派生。每个内建节点只采样自己的子进程树及暂存，避免把其他节点计入本节点。首个失败后停止补交，收齐在途任务并保留已成功 checkpoint，恢复仍复验原身份。

模型 fit 在节点额度内对 candidate×fold 使用 spawn 池，训练输入、处理器、模型和随机状态由各进程隔离。CPU、进程槽、父进程驻留和每个子进程的输入副本共同限制实际并发。资源不足时降低调度并发或明确拒绝，不修改候选、数据或 seed。

拟合结果和 trial ledger 按原 candidate/fold 顺序汇总。资源计数和 worker PID 属于运行诊断，不进入模型研究指标。

项目Worker在导入扩展入口前通过安装元数据核对dependency_lock，缺包或实际版本不符即拒绝。静态bundle构建不要求安装依赖，也不自动安装。依赖校验不拦截运行时动态导入。

项目扩展在可信本地代码前提下使用独立 worker。框架保留正式输入输出路径、内容完整性、超时和进程树清理。不用全局文件/导入 monkeypatch 或 audit hook 伪装安全沙箱。正常临时文件和替换操作可用。

staging 外任意副作用由可信代码负责。受控 junction 和 hardlink 不因链接形态拒绝，正式路径仍按解析后的真实位置校验。

ExternalArtifact提交时，staging内部的链接项会先复制为普通内容，再原子移动，避免绝对junction因目录改名失效。hardlink保持原有内容校验，不重复复制。越出工件根或形成目录循环仍拒绝。

随机发布事务令牌只用于 staging 与原子提交，不参与内容身份。相同正式文件、schema、行数、名称和类型在不同目录、进程或调度方式下生成相同 ArtifactRef。耗时、RSS、scratch 和进程数属于运行资源观测，不写入正式数据工件，也不改变下游节点、checkpoint 或 Result 身份。

Windows 可能暂时拒绝同盘目录发布，或发生共享冲突。项目算子 bundle 和 ExternalArtifact 对这类错误最多重试 5 次。总等待时间为 0.31 秒。每次仍使用原子重命名。

目标已经存在、源目录消失或其他错误立即失败，持续占用则保留原异常。该处理不改变工件内容身份、恢复校验或已封存结果。

### checkpoint 发布与资源验收

节点输出先计算内容摘要，再把输出和 manifest 写入 staging 并同步落盘。正常模式核对暂存输出大小及当前节点身份。严格审计模式在发布前回读 manifest 和输出，重新验证内容摘要。两种模式都在恢复、命中已有 checkpoint 或跨运行复用时完整验证磁盘内容。启用资源治理时，验收采样同时统计本次工作目录与 checkpoint 暂存目录，不计入其他 attempt。资源与剩余时间验收通过后才写入 `COMMITTED` 并原子发布正式目录。

验收前中断或被拒绝时，暂存内容不能恢复为成功。发布后尚未记录成功事件的中断，仍可按正式身份复验后接续。

当前计划合同为`research-cli-operator-graph-plan-v11`，缓存兼容身份为`research-cache-compatibility-v2`，checkpoint合同为`research-runtime-checkpoint-v5`，发布前完成资源验收和正式交接。恢复、跨运行复用及rerun导入只接受当前合同。输入、实现或配置变化后重新准入。已消费的holdout资格不会因新运行恢复。

分钟并行任务按 worker 数分配节点临时空间，实际验收还受对应租约额度约束。在途任务不超过 worker 数。发现失败后停止补交、取消未开始任务，等待运行项退出并保留成功 checkpoint，见[分钟分区预算与调度](#minute-resource-budget)。已发布 Result 的 Workspace 接续从正式结果补齐完成索引，见[执行接续](getting-started.md#workspace-continuation)。

### 不可变身份

运行构建身份覆盖 DAG 协调、节点尝试、项目算子和检查点对账的源码。运行或恢复时按当前构建核对身份，已发布的 Result 可继续读取。

依赖 distribution 使用 v2 规范内容记录身份。记录排除安装标记。记录还排除已声明入口在解释器 scripts 目录中的环境路径包装器。

完整定义见[发布说明](architecture-and-release.md#依赖分发身份)。同一内容记录在不同安装路径下不会改变依赖身份。数值模式仍绑定声明的数值后端，严格字节模式仍绑定全部依赖与构建制品。

旧 v1 摘要不会自动转换为 v2。恢复或复用时，已绑定依赖的身份不一致必须按现行门禁拒绝。需要重新准入并新建运行，不能编辑旧 checkpoint 或把旧摘要标成 v2。已封存 Result 按其原有内容身份继续只读消费，不因当前依赖锁升级而重写。

研究运行身份绑定：plan、package、Catalog/PIT、数据 revision、core 与项目实现、clock、seed、mode 和父子 run lineage。机器容量、worker 数和可选跨进程治理只写入调用及运行记录。恢复时必须与首次调用一致，但不改变研究身份。

节点实现身份按共同变化的算子族绑定源码：Runtime适配器位于`runtime/adapters/`，数据物化执行及合同位于`application/grid_data.py`与`grid_data_contract.py`。`OperatorDefinition` 显式列出实现文件和共享语义依赖。`runtime_adapter_ref.dependency_modules` 参与摘要，运行前也按同一清单复核。

某族修改只改变该族和真实依赖它的定义，共享模块修改则使全部消费者失效。同族不按单函数进一步拆分，不自动推断调用图。

数值兼容模式（`numerical`）不把整包构建摘要当成节点缓存身份。严格字节模式（`byte_exact`）仍要求整个构建一致。因此新构建可能要求严格字节节点重算。但其产物内容相同不会仅因上游 execution ID 改变而使下游数值节点失效。

实际内容变化才沿输入引用传播。registry 改变后仍须重新准入。节点兼容不等于旧计划可以直接恢复，也不会自动搜索磁盘上的 checkpoint。

当前计划使用 `node-local-v5` 节点局部身份。缓存继续绑定节点实际使用的请求、输入工件和配置。框架版本、策略源码和审计模式如何影响复用见[实现身份](#implementation-identity-scope)。

固定时钟、seed 和环境兼容事实也参与绑定。任意层级的显式 request_id、request_ids 及其带前缀字段在参数冻结时收集，包含策略参数。构建配置身份不再重复展开和扫描大规则。

无关指标、ResultSpec、研究语义或兄弟请求不使该节点失效。`plan-global-v1`、`node-local-v2` 和 `node-local-v3` 不再提供身份计算或恢复入口。受影响研究须重新准入并新建 run，历史 Result 保持只读。

`run --reuse-run-root <完成态run>` 可重复提供，按命令顺序尝试显式来源。来源必须在现行节点身份下 Runtime 成功且 Result finalize 成功。普通用法只机会式复用 `pure/cacheable` 节点。

命中时 Runtime 重新验证 checkpoint、typed 输出、ExternalArtifact 文件、schema、行数和 marker，以普通字节复制到目标 run，再记录来源 run 和 checkpoint manifest。没有同身份候选时正常执行。发现同身份候选损坏时失败关闭。

一次 checkpoint 导入中的源 ExternalArtifact 解码与复制共享临时验证会话，同一源内容只完整复验一次。新一次导入重新建立会话。目标复制内容仍重新验收，原运行或前一次调用的验证不会成为本次信任依据。rerun-from 的本次父工件导入也使用独立会话。

需要保证昂贵节点绝不回退执行时，可重复提供 `--require-reused-node <节点>`。这是调用方明确选择的严格复用：指定节点及其必要上游可以不是 `pure/cacheable`。但必须在任何 Worker 启动前全部通过节点局部身份、输入 ArtifactRef、implementation digest、operator definition digest、cache profile、checkpoint、typed 输出和 ExternalArtifact 内容复验。

任一节点不可复用就拒绝整个 run。裸 ResultStore、硬链接、可写目录引用、全盘扫描和常驻缓存服务都不属于该功能。

`run --reuse-failed-run-root <失败run>` 用于修正 ResultSpec 等不改变计算 DAG 的计划后继续执行。未指定必需复用节点时，来源必须是失败终态，新旧 DAG、节点身份环境、clock 和 seed 必须完全一致。Runtime 只导入事件状态为成功的 checkpoint，并重新验证 checkpoint 内容、typed 输出和 ExternalArtifact。

首个未成功节点及其下游在新 run 中重新执行。该参数不能与 `--reuse-run-root` 或 `rerun-from` 混用，也不会放宽普通跨运行缓存的 `pure/cacheable` 合同。

失败来源也可配合重复的 `--require-reused-node <节点>` 使用。此时允许修改其余 DAG，但指定节点及其全部上游必须在原事件链中成功。且局部节点合同、当前输入、实现、definition、cache profile、clock、seed、checkpoint、typed 输出和 ExternalArtifact 全部通过预检。环境兼容性仍使用各节点原有画像，`byte_exact` 不降级。

全部指定节点导入后才进入 Runtime。缺少任何一个即拒绝整次运行，不回退执行。目标 `recovery-plan.json` 记录原 run、每个来源 checkpoint 和目标 run，来源记录保持只读。

`resume` 与 `retry-node` 从冻结 invocation 恢复同一来源和强制节点列表，并重新完成复验。

LEAN日线和一分钟节点将正式执行表、指标及必要输入引用交给Result。配置、实现、输入与输出合同参与恢复身份，checkpoint不能跨身份复用。Result发布后保持只读，报告失败不重新执行金融节点。

LEAN HTML 报告继续绑定并正式验证八张执行表及指标表。读取预算用于实际展示的数据。未参与图表和明细的 intents、trace 不物化列数据、不解码 JSON，也不在报告内存中保留。收益、成交、资金、四桶持仓与账户事件的展示内容保持原口径。

### 执行记录

节点事件的 `running` 到 `succeeded` 包含节点执行、checkpoint 发布及成功状态交接，不能视为纯算子耗时。整次 run 墙钟扣除节点时间与结果组装后，只得到剩余差额。归因须结合进程创建、存活记录和事件时间戳，不能把差额直接命名为调度阶段。

- invocation：恢复所需的显式输入和计划内 bundle 闭包。
- event log：run、node、attempt 和 checkpoint 状态。
- checkpoint：节点执行身份、输入、实现、环境、clock、seed 和 typed 多端口输出。
- external artifacts：原子提交的大工件。
- completion metadata：ResultAssembler 需要的运行摘要和正式输出引用。
- result finalize projection：只供 `inspect` 区分 `pending/succeeded/failed`。成功时绑定已发布 Result，失败时保留脱敏错误和真实发布状态。它是诊断投影，正式消费者读取 Result。

资源超限诊断在 `failure_context` 保留原 `code=resource_exceeded` 和 `exceeded`。每个超额维度包含整数 `actual`、`limit`，维度限于 `memory_bytes`、`temp_bytes`、`process_slots`、`wall_milliseconds`。字节数、进程数与毫秒各使用字段原单位。该上下文随错误摘要保存，不改变预算、重试资格或 checkpoint 身份。

完整事件链属于具体执行的审计记录，保留在 run-root。ResultAssembler 在发布 Result 前重放事件并核对 run、node 终态和链头。不可变 Result 只保存稳定终态摘要和正式输出身份，不复制受排队、租约取得和 attempt 时序影响的链头。相同 plan、clock、seed、实现、输入和正式输出在串行或受控并行调度下生成相同 Result 身份。

### 事件增量会话

一次 Runtime 执行持有事件库的排他写者锁。进入会话时完整读取日志，验证事件内容、hash chain、run 身份及状态转换。然后建立仅驻留内存的投影、command_id 和节点事件索引。

后续追加只处理新事件，幂等命令直接返回原事件。相同 command_id 的不同 run、载荷或关联对象仍拒绝。

写者复用同一个追加句柄，每条新事件 flush 后更新内存状态。正常模式在 checkpoint 提交、运行进入终态及写者退出时 fsync。严格审计模式逐条 fsync，并同步 checkpoint 的内容、清单和提交标记。正常模式下 checkpoint 关闭文件后原子发布，断电可能丢失最近的日志尾部或尚未同步的 checkpoint 文件。恢复与检查重放正式日志并验证事件链，发现截断时停止。恢复使用 checkpoint 前重新验证内容和身份。留出区间的消费记录独立落盘，失败或中断不会重置已打开区间。

日志始终是公开读取、恢复和 inspect 的依据。写入失败后丢弃内存状态，下一次操作从日志重建。截断日志明确拒绝。

写者会话退出时释放锁和索引。新命令、新进程、恢复及只读 inspect 都重新验证日志，不继承旧会话的信任。

公开事件和状态快照与内部缓存隔离。Runtime 用节点索引查询当前节点的尝试及提交事件，避免为一个节点反复扫描全部历史。普通追加不复制、排序或序列化全部历史 command_id。公开 replay 返回隔离的完整状态和命令集合。

### 数据引用与节点交接

每个数据生产节点把 `research-data-bundle-v1` 写进自己的 ExternalArtifact `result.json`。普通
列式来源和raw分钟月分区引用都按`request_id`使用同一合同。普通数据节点依照`persist_inputs`选择直接来源或非分钟快照，
分钟 scan 只提交 Parquet 分区引用，不复制 raw 行。下游只从 typed 入边读取，ResultAssembler
再从本次 Runtime 输出索引复验并合并全部数据 bundle，不读取 `handoff` 或节点阶段旁路。

同一次 `run` 调用由 Runtime Supervisor 持有唯一的工件验证会话。DatasetArtifact、
PartitionedDataset 和 ExternalArtifact 首次绑定时完成内容、footer、manifest 与目录闭包检查，
随后普通算子复用冻结的 manifest 和文件列表。列裁剪、分区 key、路径 containment、请求和
时态身份仍在每次消费时检查。

项目 Worker 只收到绑定本次 `run_id/attempt_id` 的临时输入描述，
不重新计算输入内容摘要。该描述不会进入 checkpoint、Result 或磁盘信任链。

验证会话只活在一次 `RuntimeExecutionService.execute` 调用中。`resume` 启动的新进程、
`rerun-from` child 和任何新 run 都会重新完整验证。不存在跨 run 的验证缓存或新 proof 文件。

普通列式 data 节点包含多个独立 request 时，每个成功的 `materialize_dataset_plan` 会把
`request_id + admitted plan hash + DatasetArtifactRef + 数据库只读指纹` 原子写入 run 内的
节点恢复索引。后续 request 失败后，`retry-node` 或中断后的 `resume` 会逐项比较当前 plan 并用
新的 run 内验证会话复验引用。只有相同且完整的 request 会跳过 provider。

变化或损坏只淘汰
对应项。恢复索引当前为`data-request-partial-index-v2`。恢复只接受当前身份及完整内容复验通过的请求。

全部完成后仍只提交一个正式 data ExternalArtifact/checkpoint，恢复索引不会被复制进去。

`rerun-from` 会先验证父 run、checkpoint 和 ExternalArtifact，再把目标节点之前的正式工件导入
child ExternalArtifactStore。目标节点及后继只消费这些导入工件。不会复制父 `artifact` 或
`handoff` 目录，也不会为证明父目录未变而再次扫描整棵目录。

内容漂移由已有 commit/checkpoint
验证直接拒绝。rerun 后代继续使用最初运行的持久 holdout 账本位置。已经打开、失败消耗或退役的
holdout 不会因为 child 输出目录变化而重新获得读取资格。

根锚点作为 invocation 的不可变字段逐代
继承并核对。父 invocation 缺失、血缘循环或任一层锚点冲突时，在 Runtime 节点启动前拒绝。

### 规则、权益与金融事实交接

LEAN节点从已准入计划和包内`minute_scope`取得完整规则与日历，从正式`snapshot`取得公司行动。运行核对冻结来源绑定，再按实际使用时点选择可见版本。修改规则、行情或权益输入后重新准入。

股票和ETF分别使用`price_scale=2`、`price_scale=3`，现金统一以人民币分记账。公司行动按登记持仓及生效、付款、股份到账和可卖时点处理。simulation端口交付orders、intents、daily、trace与metrics，必要账户、策略状态、安装锁与策略输入随Result保存。行情、规则和公司行动保留持久输入与计划引用。

### 恢复选择

checkpoint 的内容、manifest 和 `COMMITTED` 标记都在同盘 staging 写入并持久化后，
才整体原子发布到正式目录。staging 或没有提交标记的未成功节点残留可以重算。
已提交内容损坏、或成功节点丢失提交标记时拒绝恢复。

`created`、`planned` 中断可通过 `resume` 按现有事件补齐启动，不重复创建 attempt。
恢复前核对 owner 的 PID 和进程创建时间：活跃 owner 返回等待建议，不能接管或把其
attempt 标记为 lost。进程退出或显式释放 owner 后才可恢复。心跳覆盖整个 Runtime 调用，
节点间不会释放 owner。

`rerun-from` 与失败 run 复用只复制成功且通过当前身份和内容复验的节点。失败、未开始的节点及其下游进入重算范围。指定节点及其下游仍强制重算。

独立成功分支可复用，独立未开始分支正常执行。成功节点的 checkpoint 复验失败时明确拒绝。

完成元数据保留 `node_completion_metadata[node_id]` 原始命名空间。聚合的工件摘要、证明摘要和计数使用 `node_id/字段名`。不同参数的同类节点不会互相覆盖。

输出端口仍保存在 `outputs[node_id][port]`。元数据和完整收尾记录准备成功后才提交 run 成功事件。

研究复现使用原ResearchPackage、冻结输入、clock、seed与实现重新执行。输出按业务键和声明精度比较。

| 情况 | 命令 | 行为 |
| --- | --- | --- |
| 同身份进程中断 | `resume` | 复用已验证 checkpoint，继续当前 run |
| retry policy 允许的节点失败 | `retry-node` | 同身份增加 attempt，不改变输入 |
| 终态 run 需要从节点重算 | `rerun-from` | 创建新 child run，父 run 不变 |
| package、数据、实现、clock 或 seed 变化 | 重新 admit + `run` | 新计划、新 run，不复用旧身份 |

```powershell
python -m research_pipeline inspect --run-root <run目录> --json
python -m research_pipeline resume --run-root <run目录> --json
python -m research_pipeline retry-node --run-root <run目录> --node <node-id> --json
python -m research_pipeline rerun-from --run-root <父run目录> --output-run-root <子run目录> --node <node-id> --json
```

`inspect` 不改事件、attempt、checkpoint、ResultStore 或共享资源治理文件。`inspect` 从现有事件投影节点阶段。阶段包括 `waiting_for_dependencies/ready/waiting_for_resources/executing/checkpointing/finalizing`。

返回值包含每个节点的开始时间、阶段时间、时长和心跳。返回值还包含进程健康、资源申请/预留及 `attempts_used/max_attempts/attempts_remaining`。最后 1 条脱敏错误和 checkpoint 复验结果也随回执返回。

复验使用同一恢复身份。共享治理存在时还会只读列出各 run 的 FIFO 请求和活跃租约。

它只给一个
`recommended_action`。可执行建议同时提供 PowerShell 字符串和 argv。只有错误码在节点
retry policy 中且仍有余额时才建议 `retry-node`。

同类故障耗尽后才建议 `rerun-from`，
非重试错误返回 package/算子修正路径，身份漂移也不会被当成可重试故障。

`run --json` 失败时会读取刚写入的同一份 diagnostic 事件，在首屏返回 `failed_node`、
`root_error`、`run_root` 和可复制的 `inspect` 命令。框架不会为此创建平行 traceback 或
第二套日志。

### 项目算子

项目薄声明可选登记：

```yaml
parameter_preflight:
  module: operator
  function: preflight
  parameters: [submit_time, sell_cutoff]
```

`preflight(context)` 使用与正式 Worker 相同的 `ProjectOperatorContext` 冻结规则：对象是只读
`Mapping`，列表是 `tuple`。它在 package 编译阶段由独立短进程执行，不接收输入工件、输出
目录或数据库路径，必须返回 `None`。这用于提前发现项目代码把只读映射误写成可变 `dict`、
列表形状假设错误或参数组合无法解释。

它不执行正式算法，也不替代 Operator 参数 schema。`parameters` 可选，显式列出预检需要的已声明参数。只向预检进程交付这些值，未提供的可选参数仍保持默认。

省略该字段时交付全部参数。正式 Worker 仍接收完整参数，投影声明随 bundle 身份封存。没有登记钩子的 bundle 不启动预检。

运行准入直接加载并验证不可变计划的 registry、DAG、clock/seed、PIT as-of 和
ExecutionEstimate/QueryIR 对齐，不要求额外的 admission proof 文件。来源正文继续逐文件
校验，返回实际来源事实，不对小型验证摘要再套一层 hash。

项目入口 ABI 是同步 `run(context, inputs, output_root)`。`context` 是不可变的
`ProjectOperatorContext`，`inputs` 是 Supervisor 已复验、再由当前 attempt 临时描述约束的文件输入或受控分钟分区流。入口只能在 Worker 提供的
`output_root` 下写工件，并返回 `ProjectArtifactCommit` 字典或列表。commit 必须逐端口闭合
`artifact_type/relative_path/content_hash/schema_hash/byte_size`，额外文件、漏端口、类型或字节漂移
都会由 Worker 拒绝。

项目 Worker 失败时保留稳定错误码，同时返回脱敏、限长的根异常类型和消息，不持久化完整
traceback。非分钟表输入的列投影错误会列出缺失列和已验证 schema 的可用列。未知文件会列出
当前提交清单中的相对路径。

节点提交后，系统立即核对 ResultSpec 所选输出的 Parquet 前缀。路径不匹配时，节点直接失败。系统不会等整张 DAG 完成后才返回 Result finalize 错误。

项目算子可以从普通列式输入或显式绑定的 `data.minute-bars.1m.v1` 扫描输入读取正式 request
准入事实。日期型 `as_of` 同时投影为按固定时钟时区解释的次日零时排他
`as_of_cutoff`，带时区时间则保留原绝对时点。分钟路径由 Supervisor 将已验证工件中的
request、plan hash、source revision 和来源
快照与当前 admitted plan 对齐后，只向 Worker 投影元数据。

它不交付分钟文件，也不改变已有
`data.minute-bars.v1` 分区读取合同。只有节点参数声明的 request 可见，Worker 必须完整读取并
返回 metadata-only 消费轨迹，Supervisor 再核对来源身份和 schema。

admit 把已验证 bundle 和实现摘要写入计划闭包。run、resume、retry-node 和 rerun-from 从计划重建同一 registry。bundle 缺失、内容变化或源码漂移都会失败。

非分钟多文件输入使用有界 `ProjectTableInput`，输出/state 以 staging 描述流式提交。`ProjectOutputRoot.write_batches/write_state` 每批限制 32 MiB，表格固定 8,192 行 row group。目录工件默认保留输出端口前缀。

若公共工件合同要求文件位于 ExternalArtifact 根目录，使用根级发布声明。扩展在 `commit_directory` 中声明 `publish_at_artifact_root=True`，Worker 与 Supervisor 仍逐文件核对闭合和内容。根级 `manifest.json` 和 `COMMITTED` 由 ExternalArtifact 核心保留，项目输出不能以任何大小写形式占用。

正式 Feature/Label 通过 `causal_plan` 冻结源列、逻辑月份、键和窗口。核心每批最多调度 8,192 键，并记录实际交付。核心合并 inherited state lineage 后，ExternalArtifact 核心附加时间。

正式路径最低 256 MiB，保持每批8,192键的既有调用边界。independent只声明无继承状态，不代表横截面运算可以任意拆并。扩展没有源路径，不自报时间事实。

越界读取、继承状态超窗、缺键、伪造时间或输出超出核心合并预算都会失败。完整声明及当前支持范围见 `../EXTENSIONS.md`。

### 资源治理

普通单次运行默认总容量为 16 GiB 内存、4 个 CPU 槽 和 64 GiB scratch 上限。scratch 只是临时文件硬上限，不会提前占用磁盘。OperatorDefinition 的 `resource_profile` 必须显式声明 memory、CPU、scratch、进程槽和节点 wall-time。

声明是节点执行包络，也是共享准入的 reservation。Runtime 不再把整次 CLI 容量替换成每个节点的申请。总容量只负责拒绝无法承载的声明和协调多个运行。

数据节点的 memory 是一次 provider 调用可使用的进程树支持包络。不是 QueryIR 输出上限，也不是把字符串和引用长度相加得到的“Runtime 总硬上界”。admit 将其编译为 DuckDB、batch/writer 与进程余量。当前支持下限为 256 MiB，低于下限在对象统计和扫描前失败。

provider 用本次有效预算设置 DuckDB memory/temp、Arrow batch 与 CPU。串行路径仅在显式 resource governor 存在时创建 ResourceUsageSampler。观测当前 Runtime 进程、attempt 开始后新建的后代进程以及 scratch 峰值并交给治理记录。并行路径始终采样各节点的专属进程树与暂存，超限即停止该节点。

采样开始前已经存在的控制台宿主等 Runtime 后代不属于当前节点，不能污染节点 RSS 和进程数。默认串行 run 不启动无人消费的采样线程。代表查询探针用于测试回归。

完整矩阵消费者先用 Parquet footer 下界做数据页前拒绝，再由运行时预算核对实际 Arrow/pandas 保留量。

串行路径的 `process_slots` 覆盖 Supervisor、Worker 及其受支持的子进程树。并行路径将共享 Supervisor 与节点专属树分开计入总量。内建算子默认声明 1 个槽，spawn 计算至少预留当前解释器所需启动槽。

项目算子必须在薄声明中显式填写。单机串行默认 6 个进程槽，支持通过 `--resource-process-slots` 设置总容量。运行容量必须容纳 DAG 中最大的单节点声明。并行模式显式设置总进程容量时，还须计入共享 Supervisor 及 POSIX tracker 的槽。

CPU 和进程槽分别准入，不再用进程数推高 CPU 申请。

节点在排队时记录为 `waiting_for_resources`，取得租约并真正开始执行后才进入 `running`。事件同时记录申请向量、排队时间、取得租约时间和等待毫秒数，`inspect` 可以区分等待中断与执行中断。

普通 run 也会在 run-root 原子维护 `runtime-liveness.json`。该文件记录当前 run/node/attempt、
等待资源、执行、checkpoint 或 finalize 阶段、进程身份、最近心跳和预留资源。它用于诊断和活跃 owner 接管判定，
不进入事件 hash chain、checkpoint、Result、恢复身份或跨运行复用身份。

`starting` 覆盖计划加载和节点启动前阶段，准入完成前 `run_id` 可为 `null`。同一 owner 持续覆盖 Runtime 和 Result finalize，到本次调用返回或抛错才写入 `stopped`。同进程内重入和跨进程接管均须等待当前调用释放。

进程存活由 PID 与进程创建时间共同判定。没有算子提供的真实总量时 `progress` 固定为 `null`，框架不按耗时猜百分比。

`wall_seconds` 覆盖整个节点 attempt，不包含排队时间。Runtime 在取得资源后建立统一截止时间。逐分区 Worker 和 causal 键批只获得剩余秒数，不能为每次调用重新获得完整时限。项目 Worker 超时会被终止并清理进程树。

串行内建同步 adapter 在返回边界核对截止时间。并行内建节点在截止时间到达时终止专属进程树。

默认路径不创建跨命令状态或租约。只有调用方显式提供共享 resource state dir 时，多个独立 CLI 才申请跨进程 FIFO 额度。串行运行按节点声明申请，并行运行先申请整次 run 的总容量，再分配节点子租约。

各维度之和未超过总容量时可以同时执行，超过任一维度时后到请求等待。等待超过显式 timeout 后拒绝，不改变金融语义。启用共享治理时，发布前的最终资源采样计入 checkpoint 暂存文件。

系统再核对 Supervisor 与本 attempt 子进程的合计用量。用量包括 RSS、scratch、进程数和耗时。

通过后才记录 checkpoint 成功事件。超出预算或租约时记录失败，
撤销本 attempt 刚发布的 checkpoint，避免恢复复用未通过资源门禁的输出。资源测量不可用时记录 `measurement_unavailable` 并阻断提交。

需要清理失控 Worker 时仍保留进程树终止，无法递归观察时报告 `direct_process_only` 残留风险。节点实际测量保存在本次运行的 checkpoint 事件中。共享状态使用 `research-resource-governor-v4`，保存活动额度与结束租约历史。

升级后必须使用新的仓库外 state dir，旧状态不自动迁移。项目声明必须包含`process_slots`，并经build、lint、admit进入新run。

活动租约与已结束租约、观测历史分开保存，心跳只读写活动状态。历史日志先持久化，再由活动状态原子提交有效前缀。中断后仍以原提交位置恢复。

项目 Supervisor 接管采样后，同一 Worker 出生身份在 50 毫秒周期内共用真实进程读数。通信门禁、scope 交接、批次验收和节点峰值使用同一读数。更换批次磁盘范围不重置进程周期。首次观测、新PID或出生身份变化及实际进程退出仍立即实测，节点最终退出强制刷新。

磁盘按各自范围和周期计量，批次和最终验收独立强制刷新，不因复用进程读数而跳过。共享读数和峰值由同一可重入锁保护，scope退出后恢复后台采样。测量失败及超限继续阻止成功。

状态文件、版本和恢复说明见[资源历史](#resource-history)。

### Result 边界

Runtime succeeded 表示计算完成。ResultAssembler 按 ResultSpec 选择已提交输出、指标、输入与实现，原子发布正式 Result。inspect.finalize.status 单独记录 pending/succeeded/failed。

结果已发布时建议 report --result，报告失败不重跑研究。节点成功但组装未发布时原 resume 只重试组装。

项目指标由 spec/research.yaml 的 metric_definitions 提供。计划只组合当前 MetricContract 选择的定义，明确单位、频率、观察时点和聚合。正式报告直接消费指标表，算法正确性在开发用例中验收。

项目算子默认只在同一 run 恢复。显式 reuse_scope: cross_run 还须满足确定性或固定 seed、artifact_write_scope: output_only 和完整 bundle 身份，正式输出不能依赖 project/run/node/attempt 等易变 ID。

内建节点资源档位来自实际 OperatorDefinition，项目预算与运行总容量由调用方声明。资源不足拒绝，不自动提高额度。具体见[资源预算](#project_resource_budgets)。

### 分区工件跨运行复制

恢复导入外部工件时保留已封存文件的修改时间与内容。分钟分区身份包含`mtime_ns`，导入后仍按原分区身份复验，不重写分区引用或放宽漂移检查。原工件保持只读，ArtifactRef不因复制改变。

#### 因果事实列式传输

Worker 核心按冻结键批收集实际交付轨迹。共用时点先按标量检查一次，再将时间与键直接构造成 Arrow 表。每批使用 `causal-facts-v2` 交接，Parquet 保存有类型的键、时间和来源引用，JSON 仅描述相对路径、行数、键列、lineage 和共享来源清单。Feature 同批共用一份有序、唯一且非空的来源列表。接收端直接恢复 Arrow 表，按唯一复合键核对全量闭合并按项目原行序挂载，保留日期类型、纳秒和字段元数据。Feature 复验可见性，Label 复验未来观测和成熟顺序，carry 状态还要复验继承来源和允许窗口。

非分钟Parquet按观测列的行组最小／最大月份跳过确定不相交的数据。缺少统计、存在空时间或非日期时间列时保留原读取。原始来源身份仍完整核验，实际交付仍受冻结月份、窗口和可见时间约束。

新编解码模块属于Worker adapter身份。新研究重新准入，历史Result只读，不能跨实现身份恢复旧checkpoint。性能测量同时报告真实数值等价、分段耗时、传输大小及完整运行验收。不以压缩率替代完整链路成功。

### 紧凑因果键声明

`causal_plan.work_items`支持两种互斥键表示：原有`key_rows`，或`key_axes`与`key_order`。`key_axes`按`key_columns`顺序给出每列的非空唯一值轴。`key_order`给出从外层到内层的循环列索引。

每列值仍只能是有限JSON标量，产品键与其他工作项的键禁止重复。时间窗口、来源分区和工作项排序规则保持不变。

例如`key_columns=[entity_id,observation_session,window_sessions,feature_id]`时，`key_axes=[股票列表,[信号日期],[1],因子列表]`及`key_order=[3,0,1,2]`表示按因子、再按股票遍历。运行时仅展开当前至多8,192个键，扩展看到的每批`key_rows`和原表示相同。冻结计划保留轴表示，新旧表示具有不同计划身份。不能拿新身份接续旧checkpoint，历史Result保持只读。

#### 因果 Worker 会话与组装恢复

因果项目节点可显式声明 `worker_lifecycle="stateless_session"`，在一个节点 attempt 内串行复用 Worker。仅适用于非分钟输入且不依赖隐式模块状态的算子。分钟输入显式请求此模式时在启动前拒绝。

每批仍建立独立上下文和时间事实，保持 8,192 键边界，跨批状态必须由原合同显式传递。会话固定节点、实现、输入和来源身份，固定输入核验在初始化时执行。批次失败、超时或节点结束关闭整个进程树。

未声明的算子继续每批独立进程，未知值拒绝。

会话首批完整交接并校验静态参数、来源、实现与时钟。随后批次只传当前工作项、剩余预算、显式状态及继承来源事实。调度器与Worker共享各自进程内已经校验的深度不可变参数，仍逐批校验窗口、键与预算。静态声明或来源身份变化拒绝继续。

普通可变输入须重新冻结比较，不能仅凭对象地址复用。该优化不改变项目参数或输入可见范围。

全部节点成功但 Result 组装失败且尚未发布时，公开 `resume --run-root` 可仅重试组装。恢复先核对原计划、当前实现、DAG、时钟、seed、审计身份和全部成功 checkpoint。任何不符都拒绝，不回退节点执行。

每次组装尝试追加事件，保留原终态。已发布 Result 不重开。

### 成功节点的载荷释放

释放对象包括本次 attempt 的请求数据副本和普通／分区 Worker 输出。全部端口和状态必须完成正式交接。资源验收、checkpoint 发布、Worker 退出及 attempt 与 node 成功也必须完成。

系统满足这些条件后，才按登记逐文件释放。源文件必须有已复验的正式 external 替代位置。

失败、部分完成、保护标记和未登记对象继续保留。释放报告记录实际删除的文件数与逻辑字节，回收失败不改变已成功研究状态。

目录载荷释放使用同一次遍历检查后代保护标记和源文件集合。逐文件复用源文件大小读数，正式替代工件复验、路径归属和大小核对继续执行。

恢复使用正式 checkpoint 和 external，不为补清理重新执行节点。Result 保留正式输出和持久输入引用。同一进程发布 Result 直接接收运行写者的终态与内存事件投影，独立组装从正式事件日志重放并校验同一状态机。两条路径均核对 DAG 节点集合、运行身份和链尾摘要。成功因果键批按独立交接记录释放工作副本。失败批、未交接状态和历史未登记目录继续保留。目录类别、保护规则和只读 GC 预览见 [产物生命周期](#artifact-lifecycle)。

项目策略节点显式声明`execution_backend=lean`、冻结策略bundle和安装锁，经策略声明及范围准入进入LEAN。成功节点复验并复用正式工件。未完成LEAN节点整体重跑。恢复身份覆盖策略协议、bundle、引擎、插件、环境、输入和结果合同，详见[策略事件协议](lean-spot-and-futures.md#strategy-protocol)。

普通数据观察逐请求生成行数和样本范围。默认直接来源不预扫描完整查询，不生成`data.row_count`观察表。多请求包以ResultSpec选择主指标请求，正样本由实际指标消费者检查。辅助请求可按声明为空，不把多个请求相加成一个样本量。

大型研究包优先使用PyYAML原生安全解析器，环境没有原生扩展时使用同库的Python安全解析器。两者均只读取声明数据。规则和交易日历按证券建立索引。来源身份只在解析器创建时读取一次，历史版本和PIT选择条件保持一致。

运行入口从已完成完整性复验的计划对象构造节点参数，不再次读取整份计划JSON。策略身份计算和节点参数内容保持一致，节点及总资源限额不变。

`rerun-from`失败时，CLI诊断与inspect建议引用新建的子运行，父运行的历史诊断保持在原目录。

分钟规范化仅保留当前证券的当前交易会话，连续分钟复用开盘前已选定的政策及其会话身份。跨证券、跨会话或时段外记录重新执行日历解析，历史修订可见性规则不变。

分钟停牌检查从既有证券规则索引读取完整版本流。系统仍检查分钟内每个状态变更时点和实际撮合时点。不扫描其他证券规则，也不按当前最新状态覆盖历史状态。

DAY订单日终到期处理在同次调用中复用日历索引和冻结范围摘要。每只证券仍独立选择当日可见的日历版本，并检查共同会话终点。跨交易日重新选择版本，不沿用前一日会话。

资源监督复用目录枚举取得的文件信息，按目录归入各个声明范围。重叠根只扫描一次。每次采样重新枚举，文件增长与删除会反映在本轮读数中。采样频率、结束测量、进程树、内存、临时空间、超时门禁及测量失败处理保持。

### 节点准备与执行诊断

LEAN宿主监管完整进程树，并独立检查节点累计时长和单次策略回调限时。内存、临时空间或进程超额时终止并清理已观察后代。未正常完成的引擎不提交成功工件。

LEAN结果摘要记录输入准备、引擎执行和结果写出耗时。完整流程还包含准入、正式提交、Result封存及报告。

同一编译流程中，不可变节点只计算一次内容身份。图身份使用节点引用（`immutable-node-content-v1`），计划身份使用已验证图引用（`validated-recipe-ref-v1`）。发布文件保留完整参数，独立加载仍从原文重建节点与图，再核对计划身份。

变更参数会改变身份。旧身份计划须重新准入，不能用于新实现恢复。

### 非分钟因果输入准备

因果Worker按来源时区提取年月并裁剪已允许的月份，不把逐行日期转换成月份字符串。日频Arrow日期列先按批次提取唯一日期，再按冻结日历和时间规则计算观测与可见时点。交付掩码按原行位置展开，保留所有证券行、重复日期和原次序。实际交付日期、来源分区、核心时间事实及窗口门禁保持原合同，不跨运行保存准备结果。

日频时间转换按不可变日期内容复用交易日历和后续交易日映射，进程内最多保留8组。日期内容变化重新构建，逐批日期格式、时区、交易日归属及可见时点判断继续执行。

分钟流在完整消费时完成来源身份和状态计数，输出manifest按实际访问构造并在本次流内复用。未完整消费、提前关闭或读取失败的流不提供manifest。仅消费行情批次的调用不计算未使用的计划与语义摘要。

普通Worker的进程树每次只枚举一次候选后代。再逐父子边核对当前父进程出生时间及子进程不早于父进程，排除旧父PID复用链。已观测且出生身份相符的存活孤儿继续计量。Windows策略Worker的进程采样查询本会话Job成员，计入Supervisor、启动进程、Worker及已观测的存活后代。

启动绑定前沿用进程树扫描。采样查询句柄即时关闭，Worker持有的Job继续负责退出时清理后代，内存、进程数和临时空间额度保持。

共享资源池的父子心跳与公开状态读取在同进程内按状态目录串行。再取得跨进程锁，两层等待均有时限。子租约续约同时更新仍存活祖先的心跳。本进程父租约维护已经失败时，子租约不能代为恢复。

续约失败立即记录脱敏首因，节点资源交接与并行监督轮询传播故障。并停止失效租约下的计算进程树。串行计算在已有资源检查交接点停止。不支持中断的同步调用需返回后才能交接故障。

失败诊断保留首因类别与消息，失败后的资源观测或释放错误单独记录。租约过期时间仍为原配置，默认30秒。

DAG计算进程的后代归属、RSS和进程数共用同一真实快照。Supervisor与后台在采样完成后的50毫秒内复用读数。后台不为已有周期读数重复争锁或枚举全机。

首次绑定、绑定PID或出生身份改变，以及根进程退出时立即测量。已观测且仍存活的孤儿继续计入节点。

临时空间按独立的一秒周期计量，新增目录范围、external提交及节点最终退出强制刷新。最终退出也强制刷新进程读数。资源峰值与越界拒绝规则保持一致。

正式模型生产节点的成功checkpoint绑定实际工件。本次运行完整验收文件后，可复用生产时计算的表逻辑声明。绑定时核对元数据身份、表文件集合、Parquet页脚行数及分区声明。显式模型导入仅向split交接经验证的内建生产证明，模型小表继续普通验收。

恢复与跨运行复用重新检查来源。裸目录或没有正式生产证明的工件仍首次完整验收记录。并行Worker沿Supervisor描述通道取得本次来源的声明副本，不携带可变验证会话。

消费时继续核对来源文件和表声明变化，不重新构造整张宽表的Python标量。全表、列投影、批次回调与分区流式消费者共用同一只读事实查询。没有证明时沿原单遍记录验收，不额外预扫。

读取继续检查实际行数、分区顺序及fold角色，按角色筛选时不读取未请求的最终留出分区。

`run --no-node-timeout`取消主DAG节点累计运行时长限制，有效预算以`wall_seconds=0`记录，调用参数随运行冻结，恢复沿用原设置。算子声明预算保持原值。内存、临时空间、进程额度、资源租约等待与单次策略回调限时继续生效。

`--reuse-failed-run-root` 配合显式 `--require-reused-node` 也支持已中断的非终态来源。来源必须具有绑定该run的有效存活记录，原owner与事件写者均已退出。导入前后核对来源身份和事件链稳定。

框架只读来源，不补写失败状态。指定成功节点及其祖先继续按当前实现、输入、PIT和checkpoint完整验收。活动运行或缺少身份记录时拒绝。

<a id="runtime-progress"></a>

## 查看真实运行进度

### 查看流程

1. 运行本页的 `inspect` 命令。
2. 读取 `liveness.progress.stage` 和 `status`。
3. 对照节点计数与工作批计数。
4. 用状态表判断继续等待或检查诊断。

进程心跳表示进程仍响应。
完成计数表示系统已经确认一项工作完成。

```powershell
python -m research_pipeline inspect --run-root <运行目录> --json
```

`liveness.progress` 来自运行目录中的 `runtime-liveness.json`。节点自己的 `liveness` 也带同一观察投影。该文件记录进程存活、阶段和实际完成量。计划、checkpoint、Result、金融身份及恢复资格继续使用原有正式证据。

| 字段 | 含义 |
| --- | --- |
| `stage` | 当前观察阶段：`causal_batches` 为执行因果批，`causal_assembly` 为批完成后的输出组装；其他阶段沿用 Runtime 阶段 |
| `dag.completed / total` | 已通过原有门禁并成功提交或复用的节点数 / 冻结 DAG 节点总数 |
| `work.completed / total` | 已完成 Worker 返回、核心事实检查和输出封口的因果批数 / 按同窗规则及每批最多 8192 键计算的批总数 |
| `last_progress_at` | 对应计数最近一次增加的 UTC 时间；进度顶层为 DAG 和当前批的最近有效进展时间，尚无完成事件时为空 |
| `throughput_per_second` | 本次计数观察开始以来，每秒确认完成的单位数，包含等待和处理耗时 |
| `eta_seconds` | 当前因果批阶段的剩余秒数经验区间；至少两个有效批耗时样本后提供，使用最近最多八次样本的最小和最大单位耗时 |
| `status` | 当前可计量工作进度的观察状态，与进程 `health` 分开 |

心跳刷新 `heartbeat_at`，不增加计数，也不更新 `last_progress_at`。新节点清空上一节点的工作批计数，保留 DAG 计数。恢复时从原有成功 checkpoint 的校验与对账结果重新建立 DAG 计数，不从观察文件恢复执行状态。

### 状态含义

- `advancing`：当前因果批已有确认完成事件，距离最近进展尚未达到停滞阈值。
- `stalled`：进程仍在执行，但距离最近确认完成已超过 60 秒和近期最长单位耗时3 倍中的最大值。它表示计数暂未前进，不等同于死锁或运行失败。
- `unknown`：没有当前工作批的有效完成事件，或当前阶段没有可计量的内部工作。例如模型拟合期间只显示阶段与 DAG 计数，不生成模型训练百分比。
- `waiting`：等待资源。
- `completed`：当前工作批全部完成。输出组装、checkpoint、Result 发布可能仍在继续，不代表整个研究已完成。
- `inactive`：owner 已停止或进程身份已不存活。

### 已知限制

ETA 仅估计当前因果批阶段，不含后续输出组装、其他 DAG 节点及报告。该区间反映已观察耗时范围，不是置信区间。工作负载变化时可能超出。

当前批用时超过已观察最长批时，停止显示ETA，直到下一次完成事件取得新样本。停滞、等待、停止及缺少足够样本时不展示 ETA。DAG 节点的工作量不同，只提供节点吞吐，不推算整次运行 ETA。

首个长批返回前保持 `unknown`，不根据心跳猜测内部进度。

当前计数不表示数据读取行数、字节数或模型迭代次数。因果批中的读取、计算与核心封口合计为一个完成单位。

### 文件与合成验证

```powershell
$env:PYTHONPATH = "research_pipeline/src;research_pipeline/tests"
python -m pytest research_pipeline/tests/test_runtime_progress.py -q
```

测试文件使用临时 JSON、checkpoint、合成 Parquet 和本地 Worker。用例覆盖计数、吞吐、ETA 和停滞判断。用例还覆盖节点切换、失败重试和 checkpoint 复用。不访问数据库。

LEAN节点的输入准备、引擎执行及结果写出耗时保存在实际节点摘要中。阶段耗时只用于诊断，不等同于整次研究完成比例。详情见[LEAN执行](lean-spot-and-futures.md#lean-execution)。

### 错误处理

| 现象 | 处理方式 |
| --- | --- |
| `unknown` | 检查当前阶段。首批完成前可能没有有效计数。 |
| `stalled` | 检查日志和资源状态，禁止仅凭状态判定死锁。 |
| `completed` 但研究仍运行 | 等待输出组装、检查点和 Result 发布。 |

<a id="artifact-lifecycle"></a>

## 产物生命周期与回收

区分正式交付物、恢复材料和临时副本。

### 使用顺序

1. 根据目录表识别产物用途。
2. 先运行不含 `--apply` 的 `gc`。
3. 检查候选和保护原因。
4. 长期保存正式结果及实际输入依赖。

Runtime 自动释放本次成功节点、成功月分区或成功因果键批已经交接的副本。正式 ExternalArtifact、checkpoint、Result 和持久输入不会因为某次运行成功而删除。节点回收记录位于 `work/<attempt>/artifact-lifecycle.json`。

月分区记录位于 `work/<attempt>/partitions/<月份>/attempt-<次数>/artifact-lifecycle.json`。其中 `released_files`、`released_bytes` 是实际删除成功的文件数和逻辑字节。保留和隔离另行记录。

日频自动排程保存在持久计划的 `operator-graph-plan.json`。正式日频工件通过 `schedule_reference.node_id` 和 `configuration_hash` 指向冻结排程。归档时一并保留这份计划，可按节点核对任一决策日的证券、窗口与来源月份。

### 目录用途、提交与恢复

| 对象 | 用途与正式提交位置 | 恢复与保护 | 处理 |
| --- | --- | --- | --- |
| `request-recovery/<node>/data` | 普通列式请求的物化副本。完整数据节点把数据复制到 committed external | 失败或部分请求需要原副本。全部端口校验、资源通过、checkpoint 发布、attempt 和 node 成功后，确认正式 external 中每个替代文件存在 | 仅本次登记的成功数据副本自动释放。保留目录及 `partial-index.json` 诊断记录 |
| `work/<attempt>/outputs` 中已提交载荷 | Worker 结果原件。提交到 external 后由 typed 端口交接 | 必须确认 Worker 进程树退出。普通节点要求全部输出完成提交，分区节点要求本分区状态、资源和checkpoint完成交接 | 自动释放逐项登记的文件。不删除整个 `work`，回执、代码、诊断保留 |
| 分区 Worker 状态载荷及状态输入副本 | 分区之间传递状态。正式 external 和分区 checkpoint 保存恢复依赖 | 每月资源验收及checkpoint成功、Worker退出后，下一月从正式工件读取state。失败分区材料保留 | 仅释放本次登记且已交接的输入和输出副本，无须等待完整节点结束 |
| 成功因果键批工作副本 | 本次已登记的 `causal-*` 工作目录 | 正式提交、核心时间事实和完整节点资源验收均已完成。活动 Worker 会话允许在任务交接后继续使用 | 追加 `causal-handoffs.jsonl` 后释放。carry 状态保留到下一批成功消费 |
| 失败因果键批、未完成交接或缺少替代文件的输出 | 恢复诊断和状态依赖 | 保护标记、失败材料和仍被后批使用的状态继续有效 | 保留 |
| `staging/<attempt>` | checkpoint 发布前准备 | 当前 Runtime owner、attempt 终态、COMMITTED 与 pin/lease/active 都参与保护 | 达到 TTL 且无保护时可隔离。缺少 owner 停止证据的旧 run 保留 |
| `external-artifacts/.staging/<token>` | external 检查和发布前暂存 | 新生产者在 `.staging-owners/<token>/` 自动记录归属及 `.active`。写入作用域结束、Runtime owner 停止、attempt 终结才允许考虑回收 | 满足证据、保护和诊断 TTL 后可隔离。缺少记录的历史暂存保留 |
| 根下 `.staging`、`.staging-*` | 其他生产者的暂存布局 | 没有接入当前 external owner 协议 | 只展示字节和保护原因，保留 |
| `cache/<entry>` | 原有缓存回收范围 | COMMITTED、pin/lease/active，以及存在的运行 owner 证据 | 沿用预览后隔离。不自动删除缓存 |
| `input-artifacts`、归档输入、原始行情 | 冻结计划的研究来源，可被多个运行共享 | 不因本次交接解除其他计划的引用 | 保留 |
| committed external、checkpoint、事件、invocation | 下游输入、inspect、resume、rerun 和跨运行复用 | 失败 run 内的成功节点仍可能有效 | 保留 |
| Result、配置、实现及输入引用 | 正式交付与直接结果消费 | 迁移时携带持久输入依赖 | 保留 |
| holdout 账本及研究系列锚点 | 限制留出集重复消费 | 失败消费和已打开区间不能重置 | 保留 |

### 因果键批释放

因果键批先完成正式外部提交、核心时间事实检查和完整节点资源验收。
系统记录 `causal-handoffs.jsonl` 后，才释放工作副本。
任务完成与 Worker 退出分别记录。
活动会话允许在任务完成后释放已交接副本。

`carry` 状态需要留到下一批成功消费并交接。
后续批次失败时，上一有效状态和当前失败目录一起保留。
节点结束时最多保留最后 1 批状态目录。

保护或清理失败时，系统记录保留原因。
清理失败不改变已完成批次的金融状态。
正式工件、失败材料和 holdout 账本继续保留。

### 成功释放顺序

普通项目月分区先提交正式输出和state，同步采样并验收节点累计资源峰值，再提交分区checkpoint。下一分区state引用正式external工件，随后仅释放本次登记的状态输入副本和输出载荷。采样峰值不随释放归零。

副本交接期间的实际空间仍计入预算。分区失败不释放本次材料，已交接月份的恢复身份和checkpoint保持不变。

LEAN Result 保留 orders、intents、daily、trace、fills、positions、account_events、lifecycle 和 metrics，必要账户与策略支持文件随结果保存。行情、规则、公司行动和信号来源仍由持久工件及计划引用。不能因为执行结果表数量更少，就把这些来源当作已被Result完整复制而删除。归档同时保存计划、输入引用及其实际依赖。

同卷的 Result 与正式外部工件可共享只读文件，分钟计划也可与包内已冻结的 Parquet 共享只读文件。发布时校验文件内容，沿用已封存的 schema 和行数。跨卷或已有可写别名的文件按字节复制。严格审计的 Result 路径校验并同步复制文件。共享文件的任一目录项删除后，其他路径仍可独立读取。

先完成各输出及状态的正式提交和复验，再完成资源验收与节点 checkpoint 发布。等待 Worker 已退出，写入 attempt 与 node 的成功事件，最后确认旧载荷的全部文件均有正式替代位置。若有必要条件不满足，系统保留原件。

源路径必须属于当前节点的请求恢复目录、当前 attempt 的 Worker outputs，或当前月分区实际复制并登记的 `inputs/runtime_state/content.bin`。正式替代路径必须位于该 external 对象内并属于它的文件清单。清理不重新计算内容摘要，继续使用既有 ExternalArtifact 验证。

源与替代文件尺寸无法对应时保留。`.pin`、`.lease`、`.active` 在源目录、子目录或 run 内祖先目录均可阻断释放。

只逐文件删除成功交接的载荷，按每次成功删除累计逻辑字节。删除失败会记录到回收报告，已提交研究状态保持成功。没有成功交接登记的历史目录不会由该机制补扫。中断后已有合法 checkpoint 继续走正式恢复，不为补清理而重新执行节点。

### 只读预览与隔离

```powershell
python -m research_pipeline gc --root <运行目录> --ttl-seconds 86400 --json
```

预览返回 `candidates`、`candidate_bytes`、`candidate_files` 与 `protected`。每个候选包含类别、相对路径、年龄、逻辑字节及文件数。保留对象提供 `reasons`。预览读取目录和现有状态，不打开数据库。

`--apply` 使用相同计划约束、根锁、路径边界和保护复查，把候选移入 `quarantine/`。计划生成后新增 pin/lease/active，或 Runtime owner 重新活动，均会阻断隔离。`--apply` 不删除隔离载荷，因此不代表空间已经释放。

原有 `purge_artifact_quarantine` 库函数默认预览，只有显式 `apply=True` 才删除过期隔离目录。公共 CLI 没有新增 purge 入口。

Windows 删除隔离目录中的只读共享文件时，只移除当前目录项。Result 对应文件的只读属性和内容随其他硬链接保留。

### 已知范围

历史目录清理需要单独授权。旧 external 暂存缺少归属和停止证据时，即使超过 TTL 也保留。TTL 只代表诊断保留期结束。

owner 登记失败会留下诊断和保守保护，不改变业务提交的成功或异常。小型 owner 记录不承担全局引用索引职责。

本机制不退休整个 run，也不回收共享输入、正式输出、holdout、项目候选源码或尚有消费者的状态。失败和部分完成的请求仍使用原恢复协议。因果键批交接只支持副本释放，恢复仍以节点为单位。目录及少量回执继续保留，逻辑释放字节不等于文件系统分配空间。

<a id="project_resource_budgets"></a>

## 为研究分配内存、时间和进程

### 设置流程

1. 查看算子默认资源声明。
2. 在节点的 `resource_profile` 中覆盖必要维度。
3. 准入研究包并读取 `node_resources`。
4. 显式设置足以容纳节点的运行容量。
5. 执行研究并检查实际资源回执。

节点预算不会自动提高运行容量。
`--workers` 也不会增加总容量。
正式结果包（Result）保留实际运行记录。

你可以给研究计算设置资源上限，避免一次实验拖垮整台机器。预算决定允许用多少资源，不改变研究的数据时点和金融含义。下面解释默认额度、进程计数及超限后的行为。

### 处理规则

系统按每条父子边的实际创建时间核对进程归属。Windows 可能复用已退出父进程的 PID。时间核对防止系统把旧进程链计入当前节点。已经观测到且身份未变的存活后代，即使父进程先退出仍计入资源和清理范围。复用为非子孙的PID不再属于该节点。

进程槽超限回执在`exceeded.process_slots`中返回`actual`与`limit`，用于区分真实子进程容量不足和其他资源超限。

内建节点的低内存默认档为 1 GiB（1,073,741,824 字节）。这个档位用于已登记的低内存节点，例如 Catalog 准入和分钟观察。其他物化、模型与仿真的 2／4／8 GiB 预算保留。日频模型 split 与 locked holdout 声明 16 GiB。

该默认值来自 OperatorDefinition 的资源声明，编译进入节点计划。它不覆盖项目显式声明的小额度，也不自动提高运行总容量。CPU、临时磁盘、进程槽与超限拒绝规则各自保持。

预算声明变化要求重新准入，旧冻结计划不静默改写。

### 日频模型输入与序列预算

`research.model.selection`默认4 GiB，与predict一致。选择节点冻结 validation 结果后，还要恢复模型并执行 test 推理。预算覆盖 Torch/CUDA 解释器基线、当年完整候选窗口和处理器副本。它不是只读取指标表的节点。运行总容量仍由调用声明决定，节点默认值变化不会提高总容量。

日频模型split与locked holdout的默认内存为16 GiB。Feature逐批完成源记录校验后按有界证券分组转换为宽上下文，不把全历史特征长表常驻内存。标量Feature与显式向量Feature共用时间、重复键及来源规则。

向量的列名固定在value字段的model_feature_value_names元数据中，逐分片核对名称及顺序。缺少或冲突的元数据拒绝，不猜测特征维数。

序列成员仅保存sample_id、step和context_index，窗口构建与绑定按有界数组核对日历、证券、可见日期和特征值。标签缺失不删除当时股票池中的预测节点。训练和评价只消费合格的已成熟标签。预算覆盖共享上下文、绑定副本和Qlib实际日期×证券矩阵，不重复累计已保留的同一工作集。

每日横截面模型还计入股票对的注意力中间张量。不能只按单股票循环网络估计。CUDA候选使用冻结设备，当前只允许串行执行，模型配置记录实际设备及allocated/reserved显存峰值。

GPU不可用时停止，不静默切换CPU。资源声明不是实测峰值。正式运行继续采样驻留内存并执行既有超限规则。

项目 Worker 的节点租约覆盖当前 Supervisor、当前 Worker 及其后代，RSS 与进程槽使用同一范围。默认串行调度每次节点租约只计一次Supervisor。显式并行把共享Supervisor与各节点专属进程树分别计入总包络，不按CPU槽或进程槽倍乘父进程开销。

其他运行的进程不进入当前 Worker 树。Worker 正常退出、测量异常或用户中断均进入进程清理。正常退出后仍检查内存、临时空间、进程槽和时间。

节点外层采样覆盖 COMMITTED、目录发布与内容复验。写入成功事件前，系统按节点预算与租约的最小上限核对峰值。超额或测量不可用进入失败状态。

Windows Python 3.10 的环境身份采集可能通过 `cmd.exe /c ver` 查询系统版本，该短命进程同样占用 Worker 的进程槽。公开合成示例显式声明 4 槽，覆盖 Supervisor、venv 启动器、实际 Worker 和系统版本查询。未增加 CPU 并行度，也不改变核心默认预算。项目自行启动其他进程时仍须按实际树声明额度。

项目 Worker 的内存或临时空间超额保持 `project_worker_resource_exceeded` 错误码。CLI JSON 的 `data.exceeded` 按 `memory_bytes`、`temp_bytes` 返回各超额维度的 `actual` 与 `limit`，单位为字节。同时超额时保留两项。资源测量状态和进程清理状态继续独立返回。

### 运行容量与启动开销

ResourceBudget 与进程测量、清理工具由 platform 提供。Runtime 按冻结节点预算和运行总容量申请资源。普通 Workspace execute 在准备与准入时汇总实际节点声明，提示项目 Worker 的已知启动开销。

进程内核心节点不套用 Worker 槽位建议。建议不自动加额度。

项目 Worker 与 LEAN 宿主的父进程及后代计入同一预算。Windows 虚拟环境启动器同样计数。实际超限返回 actual、limit、测量状态和清理状态。进程退出后仍完成末端资源核对，清理不完整禁止发布成功。

运行容量使用 `--resource-memory-bytes`、`--resource-cpu-slots`、`--resource-scratch-bytes` 和 `--resource-process-slots`。默认串行使用 6 个进程槽，包含 Supervisor 和节点进程树。`--workers` 不增加总预算。指定 `--resource-state-dir` 后才启用跨进程租约，并须显式设置进程总槽位和租约等待时间。`run --no-node-timeout` 仅取消主 DAG 节点累计时长上限，资源租约等待和单次策略回调限时继续生效。

默认单机串行在节点开始和 checkpoint 发布前测量内存、临时磁盘和进程树，执行中每秒更新一次，收尾不等待下一轮。成功 checkpoint 的事件保留实际峰值和运行时长。超限时无法发布。

`run --no-temp-limit`取消本次运行的临时磁盘额度，节点有效预算和运行容量的`temp_bytes`记录为JSON `null`。`0`仍表示零额度。该选择随invocation冻结，恢复使用原选择。

内存、CPU、进程和时间约束继续生效。磁盘用量和交接期间的峰值照常采样，成功分区的已交接工作副本照常释放，正式工件保留。

共享资源池的容量是固定身份。不限临时空间的运行使用容量相符的资源池目录，不能把已有有限额度的池静默改为不限。有限容量也不能接受不限空间的请求。不限额度不增加实际磁盘容量，文件系统空间耗尽仍会导致写入失败。

### 冻结预算与容量错误

`package admit` 的 `node_resources` 返回每个冻结节点的 `node_id` 和 `resource_budget`，包含内存字节、CPU 槽、临时空间字节及时间上限。Workspace 准备后的资源展示也读取冻结 DAG。独立 lint 展示算子声明。两者都不把声明上限当作实测用量。

单节点声明超出运行总容量时，CLI 返回 `runtime_resource_admission`。`data.node_id` 标明节点。`data.exceeded` 按维度返回 `requested` 和 `capacity`，一次保留全部超限项。例如内存请求 8 GiB、容量 4 GiB 时，`memory_bytes` 中分别为 8589934592 和 4294967296。操作者据此选择修改研究声明并重新准入，或显式调整运行容量。

框架不自动提高额度。串行与并行调度使用同一单节点容量验收。

### 已知边界

资源治理依赖进程采样，不能把未观察到的短时峰值宣称为操作系统硬上限。节点声明、输入体积和实测进程峰值分别记录。没有可靠规模事实时保持 unknown。

进程与RSS沿用节点采样周期，同一监督范围在周期内复用最近真实读数。磁盘目录最多每秒遍历一次。因果子任务首次及末端强制测量当前子目录，节点退出及正式交接前强制测量完整节点范围。

切换工作范围立即重新测量，测量失败不使用旧值放行。不限临时空间仍记录磁盘采样峰值。短于磁盘采样间隔且在边界前删除的瞬时文件不保证被观察到。

长任务使用保持不变的安装环境，源码变更后重新准入，历史 Result 与 holdout 消费记录保持原样。

成功因果键批先完成正式外部提交、核心时间事实检查和完整节点资源验收。系统再追加 `causal-handoffs.jsonl` 交接记录，并释放本批工作副本。记录仅用于交接审计，恢复仍以节点为单位。正式提交和失败批次保留。

保护标记从实际运行根向下生效。保护或清理失败只记录保留原因，不改变已完成批次的金融执行状态。复用 Worker 的任务完成与进程退出分别记录，任务完成后可以释放已交接且不再使用的工作副本。

carry 状态所在批次保留到下一批成功消费并完成交接。后续批次失败时，上一有效状态与当前失败目录一起保留。节点完成时最多保留最后一批状态目录。

正常运行的工作目录数量因此不随成功日期累积。正式输出仍按研究结果保留。

OperatorGraph节点可用resource_profile部分声明memory_bytes、cpu_slots、process_slots、temp_bytes、wall_seconds正整数。未写字段沿算子默认值。准备前摘要、数据预准入、冻结DAG及Workspace使用同一有效预算。

运行总容量独立声明，不随节点覆盖自动提高。覆盖进入计划身份，预算改变后重新准入，旧checkpoint不跨身份复用。

节点可在OperatorGraph声明中显式覆盖单个维度，例如拟合节点：

```yaml
resource_profile:
  memory_bytes: 12884901888
```

该声明将该节点内存设为12 GiB，其余维度沿用算子默认值。运行总容量仍须足以容纳该节点。超过容量时准入拒绝。资源验证以完整阶段的实测峰值为依据。如果探针容忍短时越界，成功结束也不能证明满足更低的硬预算。

#### 串行模型的协作资源检查

串行模型拟合检查累计资源峰值和剩余时长。检查发生在每个候选开始前、输入与窗口绑定完成后和候选返回后。已经观察到的超限会终止节点，不作为普通候选拒绝继续训练。检查不重置峰值，checkpoint 发布前仍执行最终资源验收。

这些检查位于同步交接点，不会中断正在运行的一轮训练。并行模型保留原有进程监督与资源检查。

#### 资源池状态读取与心跳

公开资源池状态读取与租约更新共用短事务文件锁。读取操作保留租约和状态文件原内容。短事务锁避免 Windows 读取句柄阻挡原子替换。心跳续期失败会保留原始异常。若节点同时失败，节点异常仍为最终错误，心跳异常作为明确原因保留。过期时间和资源验收上限不变。

### 错误处理

| 现象 | 处理方式 |
| --- | --- |
| `runtime_resource_admission` | 读取 `node_id` 和 `exceeded`，调整声明或运行容量。 |
| `project_worker_resource_exceeded` | 按 `actual` 和 `limit` 定位超限维度。 |
| `measurement_unavailable` | 检查测量失败原因，恢复测量后再执行。 |

<a id="resource-history"></a>

## 资源治理的活动状态与历史

### 开始前

共享资源池用于跨进程协调 FIFO 申请和父子租约。各进程对同一 `--resource-state-dir` 声明相同容量，保存状态文件和租约历史。进程内预算见[研究资源预算](#project_resource_budgets)。

### 使用流程

1. 在运行命令中指定 `--resource-state-dir`。
2. 对共享调用使用同一目录和容量。
3. 从正式运行回执检查资源测量状态。
4. 在写入进程停止后整体保存资源池目录。

共享池协调跨进程 FIFO 申请、活动租约和父子额度。普通单次运行使用进程内容量。节点实际测量记录在本次运行的 checkpoint 事件中。

### 状态目录与版本

共享状态使用 `research-resource-governor-v4`。启用时指定新的仓库外目录，历史池目录独立保留。

| 文件 | 内容 | 读取时机 |
| --- | --- | --- |
| `resource-governor.json` | 配置身份、容量、申请序号、待处理申请、活动租约、租约历史日志的提交位置 | 申请、心跳、释放、回收和状态消费者 |
| `lease-history.jsonl` | 已结束租约及其释放或回收原因 | 完整租约快照、只读状态展示、重复释放的身份核对 |
| `resource-governor.lock` | 现有跨进程排他锁 | 修改共享状态时 |

活动状态中的 `history` 保存 `bytes` 与 `records`。前者是日志已提交前缀的字节长度，后者是该前缀包含的记录数。日志逐行保存配置身份、连续序号和记录内容。心跳不打开历史日志。

### 提交与中断

所有状态修改沿用同一把跨进程锁。结束租约按以下顺序提交。

- 系统从活动状态读取对应日志的已提交位置。
- 系统在提交位置后追加历史记录，再刷新缓冲区并 `fsync`。
- 系统将活动状态和日志提交位置写入临时状态文件。
- 系统刷新临时状态文件并 `fsync`。
- 系统原子替换 `resource-governor.json`。

活动状态文件替换是本次操作的提交点。父租约及其活动后代的关闭记录在同次状态提交中可见，额度释放与结束历史一起生效。

历史追加或状态替换中断时，原活动状态文件继续指向此前有效前缀。消费者只读取该前缀，不把未提交尾部当作已发生的释放。下一次对应日志的写入从已提交位置继续，截去未提交尾部，原有效前缀保持不变。已提交日志缺失、变短或记录不完整时明确拒绝，不用空历史替代。

恢复仍通过同一共享目录重新构造 governor。不要单独替换活动状态文件或任意日志。需要留存共享池时，应在写者停止后一起保存这些状态文件。

### 历史验证

状态操作验证当前配置身份、活动记录和容量守恒。实际读取历史的消费者同时验证日志封装、配置归属、连续序号、完整行与记录数。

租约历史还会验证完整租约 schema、原 lease_id、进程身份字段和结束状态。快照保留结束记录，重复释放仍核对身份。全局守恒、FIFO、父子额度、PID 与进程创建时间、陈旧回收规则保持原有语义。

### 项目 Worker 的采样交接

启用治理时，项目 Supervisor 与 governor 共享本轮真实测量：

- Supervisor 监督循环接管期间，当前 attempt 的后台采样暂停重复扫描。
- 一次进程测量覆盖 Supervisor、Worker 和已观察到的存活后代。后代身份继续以 PID 和创建时间核对。
- 重叠 scratch 根只遍历一次，每个文件只读取一次大小。项目 attempt、Worker session 和 checkpoint 范围分别记账。
- 同一读数用于 RSS、临时空间和进程槽硬门禁，与本次运行的峰值记录。测量失败仍记为 `measurement_unavailable` 并阻断成功。
- 交接退出后恢复后台采样，包括异常退出。注册按线程和 attempt 范围匹配，嵌套交接退出后恢复外层归属。

这项交接不缓存过期读数，不延长节点 deadline。RSS、temp、进程槽或 deadline 超限时，监督器仍终止 Worker 并清理已观察后代。Worker 的 Windows 生命周期作业绑定继续生效。项目计算结束后，治理采样继续覆盖 checkpoint 暂存、发布与最终资源验收。

### 已知边界

- 完整租约快照按需读取历史，其成本随历史增长。心跳成本随活动申请和活动租约增长。
- 历史不自动清理或压缩，不跨版本恢复旧共享池。旧目录应独立保留。
- 进程槽按实际 `sys.executable` 层级计数。计数包括 Supervisor、Worker 解释器、虚拟环境启动器和冷启动辅助进程。禁止仅按操作系统指定固定下限。额外项目子进程仍计入同一上限。

### 错误处理

| 现象 | 处理方式 |
| --- | --- |
| 共享池容量不符 | 改用容量一致的池目录。 |
| 已提交日志缺失或变短 | 恢复完整状态文件和日志。 |
| 心跳失败 | 检查原始异常及共享目录访问状态。 |

<a id="minute-resource-budget"></a>

## 分钟分区预算与调度

为分钟分区分配临时空间并处理失败。

### 使用顺序

1. 声明节点预算和 `worker_count`。
2. 按并发数计算单分区上限。
3. 执行有界分区调度。
4. 检查失败和成功分区记录。
5. 沿同一身份恢复未完成分区。

统一主链分钟分区执行的临时空间预算（`max_temp_bytes`）由本次声明的 `worker_count` 共同使用。单分区临时空间验收上限为 `max_temp_bytes // worker_count`，余数不分配。

启用 `ResourceGovernor` 且并行执行时，实际验收上限还受已取得的子租约 `scratch_bytes` 限制，取两者最小值。单 worker 直接使用父租约，取节点临时预算与父租约 scratch 的最小值。未启用 Governor 的并行执行仍按 worker 数分配节点临时预算。

例如，节点临时预算为 100 字节、并发数为 2 时，每个分区最多使用 50 字节。任一分区使用 75 字节都会以 `minute_runtime_budget_exceeded` 拒绝，不发布该分区的成功 checkpoint。父租约若只有 60 字节，每个子分区上限进一步降为 30 字节。父租约更大也不能提高节点声明的上限。

`temp_bytes` 继续记录单分区 action 返回时 staging 目录的实际文件字节数。`worker_count`、输出大小、工件语义和返回结构保持原有含义。已完成分区的临时字节数不能相加作为并发峰值。

六个分区分三批运行、每个使用 50 字节，可以在并发数 2、节点临时预算 100 字节下完成。已提交工件受独立的 `max_output_bytes` 总量限制。

### 有限在途调度与失败恢复

并行执行只保留最多 `worker_count` 个已提交且尚未收取结果的任务。任一分区完成后，先处理本批全部完成结果。全部成功才补交后续分区。返回的 commits、metrics 和语义摘要仍按原 manifest 顺序构造，与分区完成顺序无关。

发现分区失败、预算拒绝或调度中断后，停止补交并取消尚未开始的任务。已运行的线程继续到退出。通过原资源和工件检查的分区仍可发布成功 checkpoint。执行器等待这些线程结束后才返回失败并把运行记录标记为 `paused`，不会在返回后继续写入。

使用同一身份显式 `resume=True` 时，复验并复用已成功 checkpoint，只执行失败和未完成分区。缺失或损坏的工件继续按原恢复规则拒绝。

### 已知边界

单分区验收在 action 返回后执行，不是操作系统磁盘硬限额，也不测量 action 内已经删除文件的瞬时峰值。Governor 的外层采样合同保持原样。并发分配按声明 worker 数计算，不因尾批任务少而自动放宽。

取消不能抢占已经运行的线程。返回后时限检查与 action 前后 RSS 采样也不是运行中硬终止或全程峰值测量。需要运行中超时终止的任务使用现有独立 Worker。

源码变化会影响包含该运行器的实现身份。恢复和共享源码基线由正式身份合同处理，历史 Result 保持原样。

<a id="implementation-identity-scope"></a>

## 实现身份的影响范围

判断哪些源码和环境变化会影响恢复。

### 使用顺序

1. 查看入口和 `dependency_modules`。
2. 按真实执行依赖判断影响范围。
3. 实现或输入变化后生成新计划。
4. 让长任务使用保持不变的安装环境。

实现身份由算子声明的模块、显式依赖模块和整文件源码字节构成。源码统一 CRLF/LF 后计算现有内容身份。不扫描相邻文件、项目目录或整个源码包，也不按单个函数截取 AST。

### 源码身份、恢复和跨运行缓存

`runtime/operator_definition_factory.py` 的 `_implementation_code_hash()` 使用入口模块与 `dependency_modules` 计算身份。同一进程复用文件版本一致的模块摘要。`_runtime_adapter_ref()` 合并共享 helper、适配器族依赖及算子实现模块，形成 `OperatorRuntimeAdapterRef`。内建算子注册从当前真实源码计算代码摘要并随进程缓存。节点执行和恢复核对实际使用的适配器及其闭包。

修改已登记算子的实现后，下一次运行会按当前源码动态重算新的实现与适配器摘要，使旧实现身份的 checkpoint 失效，无需手动回写固定哈希清单。

| 变化 | 局部源码身份 | 运行约束 |
| --- | --- | --- |
| 清单之外的相邻文件变化 | 不变 | 仍须满足节点原有环境画像 |
| 入口、显式共享依赖或显式动态依赖变化 | 改变 | 旧实现身份的 checkpoint 被拒绝 |
| 上游实现变化、输出内容相同 | 不直接传播到下游实现身份 | 下游仍复验输入 ArtifactRef 和自己的节点合同 |
| 构建制品或已记录依赖变化 | 由完整审计环境记录 | 严格审计绑定构建制品与全部依赖。普通缓存使用相应的运行时与依赖兼容条件 |

普通跨运行复用使用节点投影 `node-local-v5`。核心内置算子在普通语义/数值缓存模式下，将实现缓存身份绑定为 `FRAMEWORK_SEMANTIC_VERSION`、`implementation_id` 与 `semantic_implementation_code_hash(implementation)`（由 `platform/source_identity.py` 的 `semantic_python_source_bytes()` 剥离注释与无关空行后计算），同时继续把 `runtime_adapter_ref` 和 `build_artifact_digest` 隔离在缓存键之外。因此只修改注释、空行或未接入核心规则的日志文案时可继续命中语义缓存；修改真实计算逻辑则仅使受影响算子缓存失效。`audit_implementation_digest`、`research.model.locked-holdout` 以及 `--strict-audit` / `QUANTWITNESS_FROZEN_CACHE_AUDIT=1` 仍保持整文件字节级校验（`BYTE_EXACT`）。环境合同继续绑定 Python 运行时、平台和已记录依赖，数值算子使用它声明的数值后端，持久系列及留出消费规则保持原合同。

原生 LEAN Python 策略的 bundle 封存原始源码及文件摘要，同时记录源码语义摘要。语义摘要覆盖 bundle 内每个 Python 文件的 AST，包括导入的本地模块，以及其他随包文件的原始身份。注释和空行变化保持语义摘要相同。改变可执行语句，包括日志调用或参数表达式，会改变策略身份。重新构建旧的 Python 策略 bundle 以生成语义摘要。严格审计使用原始 bundle 和 LEAN 安装锁。

缓存规则仍要求当前计划完成准入，并以显式指定的来源运行作为复用依据。实际引用的请求、输入、参数、时钟、种子与输出工件均继续按原合同核对。恢复仍使用原计划并复验 registry、definition、环境与工件。

### 共享实现的实际边界

当前清单按执行文件和适配器族划分。可以直接确认的共享关系有：

- `runtime/adapters/model.py` 中的 `research.model.fit.v2` 已拆入独立计算内核 `runtime/model_fit_execution.py`，并与其余 Walk-forward 算子通过 `runtime/model_artifact_io.py` 共享元数据与列式读写；`runtime/walk_forward_model_execution.py` 保留切分、预测、评估、选择与留出实现（并重导出兼容性符号）。修改下游预测、评价、选择或留出逻辑不再使已完成的高耗时 `model.fit` 检查点失效。
- `runtime/identity.py` 的 `project_worker_adapter_hash(manifest)` 按项目算子能力范围裁剪哈希输入：非 LEAN 项目算子不再纳入 `lean_*` helper 与 LEAN 合同文件；未声明 `causal_plan` 参数的非因果项目算子不再纳入 `project_causal*` helper 与 `project_causal_contract.py` / `causal_time.py`。
- `runtime/adapters/minute_io.py` 同时承载分钟扫描、重采样、分区和行情交接 helper。使用它的适配器保留 `_MINUTE_IO_DEPENDENCIES`。
- `runtime/adapters/common.py` 使用 `merge_research_data_bundles`、`CorporateAction.from_dict()` 和研究语义对象。其文件摘要与显式共享依赖进入适配器身份。

这些文件会放大部分局部编辑的影响范围。但不能仅凭某个节点当前没有选择某条分支就移除该分支的源码身份。继续缩小范围需要按执行职责拆分共享源码文件，并同时审阅导出、实际调用和公共定义。仅缩短身份清单不能完成这项工作。

### 长任务的依赖冻结

已有 `BuildManifest`、v2 dependency distribution lock、`AuditEnvironmentManifest` 及不可变的实现引用可记录构建和依赖身份。当前应用服务 `application/research_run.py` 的 `_build_runtime_audit_environment()` 从算子 manifest、`execution_service.py` 和 `resource_governor.py` 构建运行摘要，并记录 NumPy、pandas、PyArrow、DuckDB 的已安装分发身份。该路径不等同于直接加载发行时的 `BuildManifest`。

正式运行通过已构建 manifest 保存算子引用。节点开始执行前重新计算 Runtime adapter 源码身份，变化时拒绝继续执行。现有发布路径提供 wheel、sdist、构建清单和依赖锁，参见[安装与发布](architecture-and-release.md#release)和[运行与恢复](#runtime)。

长任务可使用独立安装且运行期间保持不变的 wheel 环境，研究与恢复使用相同构建与依赖锁。该做法复用现有发行路径。共享源码目录中的可编辑安装不能视为物理冻结环境。

### 框架测试与项目接线

准入保存 DAG、算子图和各查询文件时，用写出的字节生成冻结文件清单，并记录本计划实际使用的算子合同。普通运行读取这些文件时同时核对清单，直接执行冻结 DAG。严格审计还会从研究声明重建图和 DAG，检查准入语义。注册其他算子不会改变已有节点的实际依赖。

框架的 `tests/test_admission_compilation_reuse.py` 使用合成研究包、QueryIR 和 registry。用例验证重复编译仍通过准入门禁，且查询保持一致。用例还验证平台身份注入保留冻结参数，以及最终 registry 拒绝向外传播。

`tests/test_implementation_identity_scope.py` 使用临时 Python 文件及普通 checkpoint 文件。验证无关文件变化不改变身份、实际入口及共享依赖变化拒绝旧 checkpoint、显式动态依赖变化拒绝旧 checkpoint。另扫描框架测试中的日期项目路径字面量，阻止同类反向加载路径重新进入框架测试。

### 已知边界

- 显式清单不自动推导完整传递导入图。新增实际执行依赖时在对应入口登记并审阅。没有生产消费者的依赖不保留在运行身份中。
- 身份记录和 manifest 缓存没有自动复制、隔离核心执行源码。也没有禁止协作者修改运行中的可编辑安装。当前执行前漂移检查会拒绝变化，不能保证共享开发目录中的长任务持续执行。

### 有界类型编码

类型身份编码按固定额度合并宽标量 mapping 的 token，再更新摘要。编码保留原有键排序、类型标签、浮点 hex 和 UTF-8 字节。快路径最多256项，单批字符缓冲最多16384。

复杂嵌套、长标量及
超限mapping继续沿原流式路径。该优化不改变codec版本或已编码对象的摘要。

<a id="research-execution-improvements"></a>

## 研究执行与结果交付

从进程状态定位到正式结果和报告。

### 执行与恢复

运行与恢复见[检查点及恢复入口](#恢复选择)。工作区接续沿用原计划和调用记录，已发布结果直接交付报告。

### 正式结果

[正式 Result 的交付](results-and-evidence.md)与执行状态分开。模型的 split、fit、predict、metrics、selection、holdout 六节点见[日频模型](qlib-modeling.md#walk_forward_model)。

### 开发验收与测量

算法和金融转换用确定性案例、手算输入和必要的差分对照检查。PIT、Label读取、holdout和资金规则在实际消费者处执行。

性能记录采用相同版本、输入、预算和缓存条件。区分准入、输入准备、计算、正式提交、Result封存与报告耗时。RSS、临时空间、文件数和字节使用实际测量。

局部编码或读取速度不能代替完整流程耗时。长任务使用保持不变的安装环境。
