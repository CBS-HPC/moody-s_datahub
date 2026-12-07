from multiprocessing.reduction import ForkingPickler
from pathlib import Path
from threading import Barrier, Lock, current_thread, main_thread
from types import SimpleNamespace

import pandas as pd
import polars as pl
import pytest

from moodys_datahub import utils
from moodys_datahub.process import _Process
from moodys_datahub.utils import _run_parallel


class DummyProcess(_Process):
    pass


class UnpicklableResult:
    def __reduce__(self):
        raise TypeError("client results must not be pickled into worker tasks")


def _session(**overrides):
    proc = object.__new__(DummyProcess)
    proc._remote_path = "remote/original"
    proc._local_path = "local/original"
    proc._set_data_product = "Product"
    proc._set_table = "table_a"
    proc._time_stamp = None
    proc._max_path_length = 10_000
    proc._download_finished = None
    proc._tables_available = pd.DataFrame({"Table": ["table_a"]})
    proc._table_dictionary = pl.DataFrame({"Column": ["a"]})
    proc._bvd_list = [[f"DK{i:08d}" for i in range(1000)], "bvd_id_number", None]
    proc._and_bvd_list = []
    proc._or_bvd_list = []
    proc.dfs = UnpicklableResult()
    for key, value in overrides.items():
        setattr(proc, key, value)
    return proc


def _stub_download_checks(monkeypatch):
    monkeypatch.setattr(DummyProcess, "_check_args", lambda self, files: (files, None))
    monkeypatch.setattr(DummyProcess, "_file_exist", lambda self, file: (file, False))
    monkeypatch.setattr(
        DummyProcess,
        "_local_file_ready",
        staticmethod(lambda file, remote_size=None: False),
    )
    monkeypatch.setattr(DummyProcess, "_remote_file_sizes", lambda self, files: {})


def test_worker_snapshot_keeps_selection_and_drops_heavy_state():
    proc = _session()

    snapshot = proc._worker_snapshot()

    assert snapshot is not proc
    assert isinstance(snapshot, DummyProcess)
    assert (snapshot._remote_path, snapshot._local_path, snapshot._set_table) == (
        "remote/original",
        "local/original",
        "table_a",
    )
    for name in (
        "dfs",
        "_tables_available",
        "_table_dictionary",
        "_bvd_list",
        "_and_bvd_list",
        "_or_bvd_list",
    ):
        assert name not in vars(snapshot)
    # A process pool pickles the dispatched function into every task.
    ForkingPickler.dumps(snapshot._get_file)
    with pytest.raises(TypeError, match="must not be pickled"):
        ForkingPickler.dumps(proc._get_file)


def test_worker_task_size_does_not_grow_with_client_result():
    small = _session(dfs=pd.DataFrame({"x": range(10)}))
    large = _session(dfs=pd.DataFrame({"x": range(1_000_000)}))

    small_task = ForkingPickler.dumps(small._worker_snapshot()._get_file)
    large_task = ForkingPickler.dumps(large._worker_snapshot()._get_file)

    assert len(large_task) == len(small_task)


def test_download_all_dispatches_a_snapshot_not_the_client(monkeypatch):
    proc = _session()
    _stub_download_checks(monkeypatch)
    calls = []

    def fake_run_parallel(**kwargs):
        ForkingPickler.dumps(kwargs["fnc"])
        calls.append(kwargs)
        return []

    monkeypatch.setattr("moodys_datahub.process._run_parallel", fake_run_parallel)

    proc.download_all(files=["a.parquet", "b.parquet"], async_mode=False, num_workers=4)

    (call,) = calls
    assert call["fnc"].__self__ is not proc
    assert call["direct_single"] is True
    assert call["num_workers"] == 4
    assert proc._download_finished is True


@pytest.mark.parametrize("workers, fail", [(1, False), (2, False), (2, True)])
def test_threaded_downloads_use_separate_connections_and_respect_budget(
    monkeypatch, tmp_path, workers, fail
):
    files = ["a.parquet", "b.parquet", "c.parquet", "cached.parquet"]
    proc = _session(
        _local_path=str(tmp_path),
        _remote_files=files,
        concat_files=True,
        _download_retries=1,
    )
    (tmp_path / "cached.parquet").write_bytes(b"valid")
    monkeypatch.setattr("moodys_datahub.process.os.fork", lambda: None, raising=False)
    monkeypatch.setattr(utils, "Pool", lambda **kwargs: pytest.fail("process pool"))
    if workers == 1:
        monkeypatch.setattr(
            utils, "ThreadPoolExecutor", lambda **kwargs: pytest.fail("thread pool")
        )

    lock = Lock()
    first_pair = Barrier(2)
    transfers = {}
    active = set()
    peak = 0

    class FakeSftp:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            with lock:
                active.discard(self)

        def listdir_attr(self, remote):
            assert remote == "remote/original"
            return [SimpleNamespace(filename=name, st_size=5) for name in files]

        def get(self, remote, destination):
            nonlocal peak
            name = Path(destination).name
            assert remote == f"remote/original/{name}"
            assert (current_thread() is main_thread()) == (workers == 1)
            with lock:
                assert name not in transfers
                transfers[name] = self
                active.add(self)
                peak = max(peak, len(active))
            if workers == 2 and name in files[:2]:
                first_pair.wait(timeout=10)
            Path(destination).write_bytes(
                b"partial!" if fail and name == files[2] else b"fresh"
            )

        def stat(self, remote):
            return SimpleNamespace(st_size=5, st_mtime=123)

    monkeypatch.setattr(DummyProcess, "_connect", lambda self: FakeSftp())
    options = dict(num_workers=workers, async_mode=False, pool_method="threading")
    if fail:
        with pytest.raises(RuntimeError, match="Downloaded file size mismatch"):
            proc.download_all(**options)
        assert not (tmp_path / files[2]).exists()
    else:
        proc.download_all(**options)
        assert (tmp_path / files[2]).read_bytes() == b"fresh"

    assert peak == workers
    assert not active
    assert set(transfers) == set(files[:3])
    assert len(set(transfers.values())) == 3
    assert all((tmp_path / name).read_bytes() == b"fresh" for name in files[:2])
    assert (tmp_path / "cached.parquet").read_bytes() == b"valid"
    assert proc.download_finished is (not fail)


@pytest.mark.parametrize(
    "pool_method, workers, n_files, coordinator",
    [
        (None, 1, 2, "Thread"),
        (None, 2, 1, "Thread"),
        (None, 2, 2, "Process"),
        ("threading", 2, 2, "Thread"),
    ],
)
def test_async_download_keeps_dispatch_time_selection(
    monkeypatch, pool_method, workers, n_files, coordinator
):
    proc = _session()
    _stub_download_checks(monkeypatch)
    monkeypatch.setattr("moodys_datahub.process.os.fork", lambda: None, raising=False)
    monkeypatch.setattr("moodys_datahub.utils.cpu_count", lambda: 8)
    started = {}

    class FakeBackground:
        def __init__(self, target, kwargs):
            started["kwargs"] = kwargs

        def start(self):
            started["started"] = True

    monkeypatch.setattr(f"moodys_datahub.process.{coordinator}", FakeBackground)
    other = "Process" if coordinator == "Thread" else "Thread"
    monkeypatch.setattr(
        f"moodys_datahub.process.{other}",
        lambda **kwargs: pytest.fail(f"unexpected {other} coordinator"),
    )

    proc.download_all(
        files=[f"part-{i}.parquet" for i in range(n_files)],
        num_workers=workers,
        pool_method=pool_method,
    )
    proc._remote_path = "remote/other"
    proc._local_path = "local/other"
    proc._set_table = "table_b"

    worker = started["kwargs"]["fnc"].__self__
    assert started["started"] is True
    assert started["kwargs"]["direct_single"] is True
    assert (worker._remote_path, worker._local_path, worker._set_table) == (
        "remote/original",
        "local/original",
        "table_a",
    )
    assert proc._download_finished is False


@pytest.mark.parametrize("num_workers, n_tasks", [(1, 3), (-1, 1)])
def test_single_worker_downloads_run_without_a_pool(monkeypatch, num_workers, n_tasks):
    monkeypatch.setattr(utils, "Pool", lambda *a, **k: pytest.fail("process pool"))
    monkeypatch.setattr(
        utils, "ThreadPoolExecutor", lambda *a, **k: pytest.fail("thread pool")
    )
    params = list(range(n_tasks))

    result = _run_parallel(
        fnc=lambda value: value * 2,
        params_list=params,
        n_total=n_tasks,
        num_workers=num_workers,
        pool_method="fork",
        msg="Downloading",
        direct_single=True,
    )

    assert result == [value * 2 for value in params]


def test_single_worker_download_errors_keep_existing_message():
    def fail(_):
        raise ValueError("boom")

    with pytest.raises(RuntimeError, match="Parallel Downloading failed: boom"):
        _run_parallel(
            fnc=fail,
            params_list=[1],
            n_total=1,
            num_workers=1,
            msg="Downloading",
            direct_single=True,
        )


@pytest.mark.parametrize("num_workers, direct_single", [(2, True), (1, False)])
def test_pool_is_still_used_unless_one_worker_opts_in(
    monkeypatch, num_workers, direct_single
):
    created = []
    real_create_workers = utils._create_workers

    def recording_create_workers(*args, **kwargs):
        created.append(args)
        return real_create_workers(*args, **kwargs)

    monkeypatch.setattr(utils, "_create_workers", recording_create_workers)

    result = _run_parallel(
        fnc=str,
        params_list=[1, 2],
        n_total=2,
        num_workers=num_workers,
        pool_method="threading",
        msg="Downloading",
        direct_single=direct_single,
    )

    assert result == ["1", "2"]
    assert len(created) == 1


@pytest.mark.parametrize("pool_method", ["fork", "spawn", "process"])
def test_download_all_rejects_unsupported_pool_method_before_any_work(
    monkeypatch, pool_method
):
    proc = _session()
    monkeypatch.setattr(
        DummyProcess, "_check_args", lambda self, files: pytest.fail("files checked")
    )

    with pytest.raises(ValueError, match='must be None or "threading"'):
        proc.download_all(files=["a.parquet"], pool_method=pool_method)

    assert proc._download_finished is None


@pytest.mark.parametrize(
    "session_method, fork_available, expected",
    [
        ("threading", True, "threading"),
        ("fork", True, "fork"),
        ("spawn", True, "fork"),
        (None, True, "fork"),
        ("spawn", False, "threading"),
    ],
)
def test_download_all_follows_session_pool_method_by_default(
    monkeypatch, session_method, fork_available, expected
):
    proc = _session(_pool_method=session_method)
    _stub_download_checks(monkeypatch)
    if fork_available:
        monkeypatch.setattr(
            "moodys_datahub.process.os.fork", lambda: None, raising=False
        )
    else:
        monkeypatch.delattr("moodys_datahub.process.os.fork", raising=False)
    calls = []
    monkeypatch.setattr(
        "moodys_datahub.process._run_parallel", lambda **kwargs: calls.append(kwargs)
    )

    proc.download_all(files=["a.parquet", "b.parquet"], async_mode=False, num_workers=2)

    assert calls[0]["pool_method"] == expected
