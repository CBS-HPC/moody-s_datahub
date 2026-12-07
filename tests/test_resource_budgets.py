import os
from types import SimpleNamespace

import pytest

from moodys_datahub import Sftp, utils
from moodys_datahub.process import _Process

GIB = 1024**3


def _cgroup(tmp_path, path, files):
    """Build a fake cgroup v2 tree; ``files`` maps a relative dir to its files."""
    proc_cgroup = tmp_path / "proc_self_cgroup"
    proc_cgroup.write_text(f"0::{path}\n", encoding="utf-8")
    root = tmp_path / "cgroup"
    for relative, entries in files.items():
        directory = root / relative
        directory.mkdir(parents=True, exist_ok=True)
        for name, content in entries.items():
            (directory / name).write_text(content, encoding="utf-8")
    return str(root), str(proc_cgroup)


def test_memory_limit_uses_the_tightest_level_of_the_hierarchy(tmp_path):
    root, proc = _cgroup(
        tmp_path,
        "/kubepods/pod/job",
        {
            "kubepods": {"memory.max": str(16 * GIB)},
            "kubepods/pod": {"memory.max": "max"},
            "kubepods/pod/job": {"memory.max": str(32 * GIB)},
        },
    )

    assert utils._cgroup_memory_limit(root, proc) == 16 * GIB


@pytest.mark.parametrize(
    "files",
    [
        {"": {"memory.max": "max"}},
        {"": {}},
        {"": {"memory.max": "not-a-number"}},
    ],
)
def test_memory_limit_is_none_when_unlimited_missing_or_malformed(tmp_path, files):
    root, proc = _cgroup(tmp_path, "/", files)

    assert utils._cgroup_memory_limit(root, proc) is None


def test_unreadable_or_absent_cgroup_files_fall_back(tmp_path):
    root, proc = _cgroup(tmp_path, "/job", {"job": {}})
    (tmp_path / "cgroup" / "job" / "memory.max").mkdir()  # open() raises OSError

    assert utils._cgroup_memory_limit(root, proc) is None
    assert utils._cgroup_memory_limit(root, str(tmp_path / "missing")) is None


def test_cgroup_v1_only_process_reports_no_v2_limits(tmp_path):
    proc = tmp_path / "proc_self_cgroup"
    proc.write_text("12:memory:/job\n11:cpu,cpuacct:/job\n", encoding="utf-8")

    assert utils._cgroup_memory_limit(str(tmp_path), str(proc)) is None
    assert utils._cgroup_cpu_limit(str(tmp_path), str(proc)) is None


@pytest.mark.parametrize(
    "levels, expected",
    [
        ({"job": "200000 100000"}, 2),
        ({"job": "150000 100000"}, 2),
        ({"job": "50000 100000"}, 1),
        ({"job": "max 100000"}, None),
        ({"": "400000 100000", "job": "max 100000"}, 4),
        ({"": "800000 100000", "job": "300000 100000"}, 3),
        ({"job": "garbage"}, None),
    ],
)
def test_cpu_quota_rounds_up_and_uses_the_tightest_level(tmp_path, levels, expected):
    root, proc = _cgroup(
        tmp_path,
        "/job",
        {relative: {"cpu.max": value} for relative, value in levels.items()},
    )

    assert utils._cgroup_cpu_limit(root, proc) == expected


@pytest.mark.parametrize(
    "process_count, quota, expected",
    [(8, None, 8), (8, 4, 4), (64, None, 16), (None, None, 16), (8, 12, 8)],
)
def test_effective_cpu_count_combines_affinity_quota_and_host(
    monkeypatch, process_count, quota, expected
):
    monkeypatch.setattr(utils, "cpu_count", lambda: 16)
    monkeypatch.setattr(
        utils.os, "process_cpu_count", lambda: process_count, raising=False
    )
    monkeypatch.setattr(utils, "_cgroup_cpu_limit", lambda: quota)

    assert utils._effective_cpu_count() == expected


def test_effective_cpu_count_uses_affinity_before_python_313(monkeypatch):
    monkeypatch.setattr(utils, "cpu_count", lambda: 16)
    monkeypatch.delattr(utils.os, "process_cpu_count", raising=False)
    monkeypatch.setattr(
        utils.os, "sched_getaffinity", lambda pid: {0, 1, 2}, raising=False
    )
    monkeypatch.setattr(utils, "_cgroup_cpu_limit", lambda: None)

    assert utils._effective_cpu_count() == 3


@pytest.mark.parametrize(
    "limit, expected", [(8 * GIB, 8 * GIB), (None, 64 * GIB), (128 * GIB, 64 * GIB)]
)
def test_effective_memory_uses_the_lower_of_host_and_cgroup(
    monkeypatch, limit, expected
):
    monkeypatch.setattr(
        utils.psutil, "virtual_memory", lambda: SimpleNamespace(total=64 * GIB)
    )
    monkeypatch.setattr(utils, "_cgroup_memory_limit", lambda: limit)

    assert utils._effective_memory_bytes() == expected


def test_automatic_workers_follow_container_limits_and_explicit_requests_do_not(
    monkeypatch,
):
    monkeypatch.setattr(utils, "cpu_count", lambda: 128)
    monkeypatch.setattr(
        utils.psutil, "virtual_memory", lambda: SimpleNamespace(total=1024 * GIB)
    )
    monkeypatch.setattr(utils.os, "process_cpu_count", lambda: 128, raising=False)
    monkeypatch.setattr(utils, "_cgroup_memory_limit", lambda: 24 * GIB)
    monkeypatch.setattr(utils, "_cgroup_cpu_limit", lambda: 8)

    assert utils._resolve_worker_count(-1, n_total=29) == 2  # 24 GiB / 12 GiB
    assert utils._resolve_worker_count(6, n_total=29) == 6
    assert utils._resolve_worker_count(1, n_total=29) == 1
    assert utils._default_workers() == 6  # 8 effective CPUs - 2


@pytest.mark.parametrize("effective_cpus, expected", [(8, 6), (2, 1), (1, 1)])
def test_default_workers_never_drops_below_one(monkeypatch, effective_cpus, expected):
    monkeypatch.setattr(utils, "_effective_cpu_count", lambda: effective_cpus)

    assert utils._default_workers() == expected


class DummyProcess(_Process):
    pass


@pytest.mark.parametrize("requested, expected", [(None, 6), (1, 1), (20, 20)])
def test_download_all_default_uses_effective_cpus(monkeypatch, requested, expected):
    proc = object.__new__(DummyProcess)
    proc._download_finished = None
    monkeypatch.setattr(utils, "_effective_cpu_count", lambda: 8)
    monkeypatch.setattr(DummyProcess, "_check_args", lambda self, files: (files, None))
    monkeypatch.setattr(DummyProcess, "_file_exist", lambda self, file: (file, False))
    monkeypatch.setattr(
        DummyProcess,
        "_local_file_ready",
        staticmethod(lambda file, remote_size=None: False),
    )
    monkeypatch.setattr(DummyProcess, "_remote_file_sizes", lambda self, files: {})
    monkeypatch.setattr(DummyProcess, "_worker_snapshot", lambda self: self)
    calls = []
    monkeypatch.setattr(
        "moodys_datahub.process._run_parallel", lambda **kwargs: calls.append(kwargs)
    )

    files = [f"part-{i}.parquet" for i in range(29)]
    proc.download_all(files=files, num_workers=requested, async_mode=False)

    assert calls[0]["num_workers"] == expected


@pytest.mark.parametrize(
    ("cpu_quota", "memory_limit_gib", "requested", "expected"),
    [(8, 24, -1, 2), (2, 96, -1, 2), (2, 24, 6, 6)],
)
def test_pandas_dispatch_respects_container_limits_only_for_auto_workers(
    tmp_path, monkeypatch, cpu_quota, memory_limit_gib, requested, expected
):
    monkeypatch.setattr(utils, "cpu_count", lambda: 128)
    monkeypatch.setattr(
        utils.psutil, "virtual_memory", lambda: SimpleNamespace(total=1024 * GIB)
    )
    monkeypatch.setattr(os, "process_cpu_count", lambda: 128, raising=False)
    monkeypatch.setattr(utils, "_cgroup_cpu_limit", lambda: cpu_quota)
    monkeypatch.setattr(utils, "_cgroup_memory_limit", lambda: memory_limit_gib * GIB)

    client = Sftp(offline=True, interactive=False)
    client._max_path_length = 10_000
    client.output_format = None
    files = [tmp_path / f"part-{i}.csv" for i in range(8)]
    for i, file in enumerate(files):
        file.write_text(f"value\n{i}\n", encoding="utf-8")

    budgets = []

    def run_inline(*, fnc, params_list, num_workers, **kwargs):
        budgets.append(num_workers)
        return [fnc(params) for params in params_list]

    monkeypatch.setattr("moodys_datahub.process._run_parallel", run_inline)

    result, _ = client.process_all(
        files=files, query="value >= 0", num_workers=requested
    )

    assert client.last_process_engine == "pandas"
    assert result["value"].tolist() == list(range(8))
    assert budgets and set(budgets) == {expected}
