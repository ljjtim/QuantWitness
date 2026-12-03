from pathlib import Path
import zipfile


ROOT = Path(__file__).resolve().parents[1]


def test_built_wheel_contains_data_plane_and_pyarrow_dependency():
    wheels = sorted((ROOT / "dist").glob("research_pipeline-*.whl"))
    if not wheels:
        return
    with zipfile.ZipFile(wheels[-1]) as archive:
        names = set(archive.namelist())
        assert "research_pipeline/data_plane/__init__.py" in names
        metadata_name = next(name for name in names if name.endswith(".dist-info/METADATA"))
        metadata = archive.read(metadata_name).decode("utf-8")
    assert "Requires-Dist: pyarrow>=14" in metadata
