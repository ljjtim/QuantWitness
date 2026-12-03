# 本地验收工具

从 QuantWitness 源码根目录运行发布和架构门禁。公开能力及其发布证据可用下列命令复验。

```powershell
python tools/capability_containment_gate.py --mode public-check
```

门禁、封套和可选候选证据的完整参数见[发布文档](../docs/architecture-and-release.md#release)。

## Gate C：四项研究的 Result 与数值验收

`build_gate_c_evidence.py` 读取四项研究的正式 Result v4，核对计划身份、研究窗口、输入修订、只读数据库记录和预先声明的指标数值。四项研究须来自不同 Run，并覆盖至少三类 DAG。

输入文件使用 `research-gate-c-input-v2`。顶层包含 `data_scope`（`synthetic` 或 `real`）、正整数 `maximum_window_days`、取值为 3 或 4 的 `minimum_dag_families`，以及四项 `references`。路径相对输入文件解析。

每项研究包含 `reference`、`dag_family`、`plan`、`result_directory`、`result_store`、`expected_graph_id`、`expected_result_id`、`study_request_ids`、`database_evidence` 和非空 `expected_metrics`。指标预期示例：

```json
{
  "expected_metrics": [
    {
      "metric_ref": "project.quantwitness.event_study.mean_window_return@1.0.0",
      "value": 0.02,
      "unit": "decimal_return",
      "sample_size": 2
    }
  ]
}
```

预期值应来自已确认的手算案例或冻结的数值基准。预期指标集合必须完整对应 Result 的正式指标，单位和样本量须相等；数值使用绝对容差 `1e-12`，相对容差为 0。工具通过一次完整 Result 快照检查指标表、诊断表及支持文件，再从该快照读取指标。

`database_evidence` 包含相同的 `data_scope`、`result_id`、`database_path`，以及值为 `true` 的 `read_only`、`database_unchanged`。其中 `before` 和 `after` 各含 `size_bytes`、`mtime_ns`，两组记录须一致。工具消费已有只读运行记录，不连接数据库。

生成未绑定发布候选的本地验收文件：

```powershell
python tools/build_gate_c_evidence.py --input <输入文件> --output <不存在的输出目录>
```

输出为 `gate-c-evidence.json`，合同版本是 `research-gate-c-evidence-v3`，验收依据是 `result_contract_and_metric_values`。`status=pass` 表示 Result、计划、窗口、只读记录和声明的数值预期全部符合要求。每项研究记录实际值、预期值、绝对误差、容差、单位、样本期、样本量和运行限制，顶层汇总 `accepted_metric_count`。未提供候选绑定参数时，`evidence_scope` 为 `diagnostic_unbound`。

候选绑定使用同时提供的 `--release-candidate-id` 与 `--build-manifest`，沿用干净候选及构建输入检查。生成验收文件只写指定输出目录。

### 验收范围

`synthetic` 对应 `acceptance_scope=engineering`，只覆盖声明的合成工程与确定性数值案例。`real` 对应 `real_market_window`，覆盖显式研究窗口，并拒绝将公开合成数据集声明为真实市场数据。研究的运行限制随各项记录保存。
