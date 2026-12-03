"""公开入口生成当前指标引用，并读取正式现货执行表。"""
import importlib.util
import os
from pathlib import Path
import subprocess
import sys

import pyarrow.parquet as pq
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize('frequency', ['1m', '1d'])
def test_public_quickstart_builds_current_result_and_metric_contract(tmp_path, frequency):
    output = tmp_path/'public-quickstart'
    environment = {**os.environ, 'PYTHONDONTWRITEBYTECODE':'1'}
    completed = subprocess.run([sys.executable, str(ROOT/'examples/lean_quickstart/build.py'),
        '--frequency', frequency, '--output', str(output)], env=environment, capture_output=True, text=True, encoding='utf-8')
    assert completed.returncode == 0, completed.stdout + completed.stderr
    package = yaml.safe_load((output/'package/package.yaml').read_text(encoding='utf-8'))
    assert package['metric_contract']['metrics'] == ['project.lean.total_return@2.0.0']
    research = yaml.safe_load((output/'package/spec/research.yaml').read_text(encoding='utf-8'))
    # 源包在安装前保留snapshot；九表由prepare冻结安装后生成。
    assert any(table['role'] == 'primary' for table in research['result']['tables'])
    assert all(not table['schema_id'].startswith('research.lean.') for table in research['result']['tables'])


def test_quickstart_verifier_reads_typed_orders_and_explicit_empty_fills(tmp_path):
    spec = importlib.util.spec_from_file_location('current_quickstart_verify', ROOT/'examples/lean_quickstart/verify.py')
    verifier = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(verifier)
    from research_pipeline.platform.lean_contract import LEAN_SCHEMA_IDS
    from test_lean_report import execution_table

    manifest = dict(tables=[])
    for name, records in [('orders',[{'order_id':7}]), ('fills',[])]:
        pq.write_table(execution_table(name, records), tmp_path/(name+'.parquet'))
        manifest['tables'].append(dict(schema_id=LEAN_SCHEMA_IDS[name],files=[name+'.parquet']))
    [order] = verifier.payloads(tmp_path,manifest,'orders')
    assert order["order_id"] == 7 and order["quantity"] is None
    assert verifier.payloads(tmp_path,manifest,'fills') == []


def test_qlib_portfolio_metric_references_resolve_current_definitions():
    spec = importlib.util.spec_from_file_location('current_portfolio_plan', ROOT/'examples/qlib_portfolio/portfolio_plan.py')
    plan = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(plan)
    from research_pipeline.research.lean_metrics import lean_metric_definitions
    references = {definition.metric_ref for definition in lean_metric_definitions()}
    assert set(plan.PORTFOLIO_METRICS) <= references
