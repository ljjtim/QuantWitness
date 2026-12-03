"""普通表句柄复用 schema，保留真实读取及消费边界。"""
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.runtime.project_table_input import ProjectTableInput


def _files(root, tables):
    files = []
    for index, table in enumerate(tables):
        path = root / f"part-{index}.parquet"
        pq.write_table(table, path)
        files.append({"relative_path": path.name, "byte_size": path.stat().st_size})
    return tuple(files)


def _input(root, files, **kwargs):
    return ProjectTableInput(port="data", artifact_type="fixture.table", source_identity="fixture",
                             source_root=root, files=files, **kwargs)


def test_schema_reused_only_within_handle_and_data_readers_remain(tmp_path, monkeypatch):
    files = _files(tmp_path, [pa.table({"value": [1, 2]}), pa.table({"value": [3, 4]})])
    original = pq.ParquetFile
    opened = []

    def reader(path, *args, **kwargs):
        opened.append(path.name)
        return original(path, *args, **kwargs)

    monkeypatch.setattr(pq, "ParquetFile", reader)
    table = _input(tmp_path, files)
    assert len(opened) == 2
    with pytest.raises(ValueError, match="缺少列"):
        list(table.iter_batches(columns=("missing",)))
    assert len(opened) == 2
    batches = list(table.iter_batches(columns=("value",), batch_size=1))
    assert pa.Table.from_batches(batches).to_pydict() == {"value": [1, 2, 3, 4]}
    assert len(opened) == 4
    assert table.consumption == {"columns": ["value"], "row_count": 4}
    with pytest.raises(ValueError, match="already_consumed"):
        list(table.iter_batches(columns=("value",)))
    _input(tmp_path, files)
    assert len(opened) == 6


@pytest.mark.parametrize("columns,batch_size", [((), 1), (("value", "value"), 1), (("value",), 0), (("value",), True), (("value",), 3)])
def test_cached_schema_keeps_projection_and_batch_validation(tmp_path, columns, batch_size):
    table = _input(tmp_path, _files(tmp_path, [pa.table({"value": [1, 2]})]), max_batch_rows=2)
    with pytest.raises(ValueError, match="项目输入"):
        list(table.iter_batches(columns=columns, batch_size=batch_size))
    with pytest.raises(ValueError, match="not_fully_consumed"):
        table.assert_complete()


@pytest.mark.parametrize("stop", ["close", "bytes"])
def test_cached_schema_keeps_incomplete_and_batch_bytes_rejection(tmp_path, stop):
    table = _input(tmp_path, _files(tmp_path, [pa.table({"value": [1, 2]})]),
                   max_batch_bytes=1 if stop == "bytes" else 1024)
    stream = table.iter_batches(columns=("value",), batch_size=1)
    if stop == "close":
        next(stream)
        stream.close()
    else:
        with pytest.raises(ValueError, match="batch_bytes_exceeded"):
            next(stream)
    with pytest.raises(ValueError, match="not_fully_consumed"):
        table.assert_complete()


def test_heterogeneous_handle_still_checks_schema_before_combined_read(tmp_path):
    files = _files(tmp_path, [pa.table({"value": [1]}), pa.table({"other": [2]})])
    table = _input(tmp_path, files, homogeneous_parquet=False)
    with pytest.raises(ValueError, match="schema_mismatch"):
        list(table.iter_batches(columns=("value",)))
    assert list(table.iter_file_batches("part-1.parquet", columns=("other",)))[0].to_pydict() == {"other": [2]}
