# 文档导航

QuantWitness 的研究主链是声明 → 准入 → 执行 → Result → 报告或开发反馈。

| 要完成的工作 | 手册 |
| --- | --- |
| 跑第一项研究，创建 Workspace，接续执行或使用 AI | [开始研究](getting-started.md) |
| 接入行情、检查财报口径、准入来源并按需保存输入 | [Catalog 与研究输入](catalog-and-inputs.md) |
| 写 ResearchPackage，查命令参数和运维入口 | [研究包、命令行与运维](research-package-and-cli.md) |
| 查看进度、分配资源、恢复运行和清理工件 | [运行、恢复与资源](runtime-and-resources.md) |
| 准备分钟范围、市场规则、特征及标签 | [分钟规则与算子](minute-rules-and-operators.md) |
| 用 LEAN 回测现货或期货，核对订单、账户和报告 | [LEAN 现货与期货](lean-spot-and-futures.md) |
| 用 Qlib 训练选模、保留最终留出和评估组合 | [Qlib 建模与分析](qlib-modeling.md) |
| 读取、比较、导出 Result，理解指标与结论限制 | [Result 与研究证据](results-and-evidence.md) |
| 了解模块职责、构建发行物或验收独立安装 | [架构与发布](architecture-and-release.md) |

## 按角色开始

- 研究者从[换手率合成案例](getting-started.md#workspace-quickstart)开始。随后可[为真实行情建立 Catalog Lock](catalog-and-inputs.md#catalog)，或用[公开合成案例执行 LEAN 回测](../examples/lean_quickstart/README.md)。
- AI 研究使用[人和提案器的工作边界](getting-started.md#ai_workflow)。RD-Agent 的安装和公式、因子、模型、联合研究入口见[集成指南](../integrations/rdagent/README.md)。
- 扩展开发者从[项目扩展](../EXTENSIONS.md)、[开发与测试入口](../CONTRIBUTING.md)和[测试选择](../tests/README.md)开始。
- 架构维护者可打开[六种架构视角](architecture/README.md)。能力状态以 capabilities 命令和机器清单为准。local_only 表示已记录的本地适用范围。

## 常用名称

| 名称 | 含义 |
| --- | --- |
| PIT（按时点可见） | 在过去某一时刻只使用当时已知的信息 |
| Catalog Lock | 已确认的数据字段、来源及可见性版本 |
| QueryIR | 限定字段、范围、排序和预算的数据请求 |
| ResearchPackage | 数据、算法、样本、指标和预算的完整研究声明 |
| Workspace | 研究声明与执行记录的工作目录 |
| DAG | 计算节点之间的先后依赖 |
| Artifact（工件） | 带类型、内容身份和来源引用的产物 |
| checkpoint（检查点） | 通过正式验收的节点输出及恢复依据 |
| Result | 正式计算输出、运行摘要及配置、实现和输入引用 |
| holdout（最终留出集） | 开发选择之外的最终评价区间 |
| Supervisor | 监督执行、发布检查点和记录事件的主进程 |
| Worker | 执行节点计算的独立进程 |
| manifest（清单） | 记录文件、类型、范围和内容身份的清单 |
| schema（结构） | 表的字段名称、类型和约束 |

许可与安全说明见[许可证](../LICENSE)、[第三方许可](../THIRD_PARTY_NOTICES.md)和[安全报告](../SECURITY.md)。
