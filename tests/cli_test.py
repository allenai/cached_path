import subprocess
import sys
from pathlib import Path
from zipfile import ZipFile

import pytest
from click.testing import CliRunner

from cached_path.__main__ import main


def test_resolves_multiple_local_paths(tmp_path):
    first = tmp_path / "first file.txt"
    second = tmp_path / "second.txt"
    first.write_text("first")
    second.write_text("second")
    result = CliRunner().invoke(
        main, ["--cache-dir", str(tmp_path / "cache"), str(first), str(second)]
    )
    assert result.exit_code == 0, result.output
    assert result.output.splitlines() == [str(first), str(second)]


def test_extracts_local_archive(tmp_path):
    archive = tmp_path / "data.zip"
    with ZipFile(archive, "w") as zipped:
        zipped.writestr("sample.csv", "a,b\n1,2\n")
    result = CliRunner().invoke(main, ["-d", str(tmp_path / "cache"), "-x", str(archive)])
    assert result.exit_code == 0, result.output
    extracted = Path(result.output.strip())
    assert (extracted / "sample.csv").read_text() == "a,b\n1,2\n"


def test_missing_local_file_is_an_error(tmp_path):
    result = CliRunner().invoke(main, ["-d", str(tmp_path / "cache"), str(tmp_path / "missing")])
    assert result.exit_code != 0
    assert "Error:" in result.output
    assert "Traceback" not in result.output


@pytest.mark.parametrize("args", [[], ["--force-extract", "file"]])
def test_invalid_arguments_are_usage_errors(args):
    result = CliRunner().invoke(main, args)
    assert result.exit_code == 2
    assert "Usage:" in result.output


def test_delegates_options_and_preserves_resource_order(tmp_path, monkeypatch):
    calls = []

    def resolve(resource, **kwargs):
        calls.append((resource, kwargs))
        return tmp_path / str(len(calls))

    monkeypatch.setattr("cached_path.__main__.cached_path", resolve)
    result = CliRunner().invoke(
        main, ["-d", str(tmp_path), "-x", "-f", "-q", "https://example.invalid/sample", "local"]
    )
    assert result.exit_code == 0, result.output
    assert result.output.splitlines() == [str(tmp_path / "1"), str(tmp_path / "2")]
    options = {"cache_dir": tmp_path, "extract_archive": True, "force_extract": True, "quiet": True}
    assert calls == [("https://example.invalid/sample", options), ("local", options)]


def test_python_module_entrypoint(tmp_path):
    resource = tmp_path / "dataset.csv"
    resource.write_text("x\n1\n")
    result = subprocess.run(
        [sys.executable, "-m", "cached_path", "-d", str(tmp_path / "cache"), str(resource)],
        check=False,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == str(resource)
    assert result.stderr == ""
