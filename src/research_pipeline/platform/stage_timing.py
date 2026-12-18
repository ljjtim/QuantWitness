"""串行开发剖面。启动前将 RP_STAGE_TIMING_DIR 指向本次独占的外部目录。

每个进程使用同一单调时钟，按行追加起止纳秒、阶段、数量和字节数。
调用 summarize(directory, start_ns, end_ns) 时传入外层 perf_counter_ns 边界。
"""

from collections import Counter
from contextlib import contextmanager, nullcontext
from functools import wraps
import json
import os
from pathlib import Path
from time import perf_counter_ns


_DIRECTORY = os.environ.get("RP_STAGE_TIMING_DIR")


def record(name, start, count=1, size=0):
    if not _DIRECTORY:
        return
    end = perf_counter_ns()
    try:
        with (Path(_DIRECTORY) / f"{os.getpid()}.jsonl").open("a", encoding="ascii") as stream:
            stream.write(json.dumps((start, end, name, count, size)) + "\n")
    except OSError:
        # 外部诊断目录不可写不改变正式任务的成败。
        pass


@contextmanager
def _span(name):
    start = perf_counter_ns()
    try:
        yield
    finally:
        record(name, start)


def stage(name):
    return _span(name) if _DIRECTORY else nullcontext()


def timed(name):
    def decorate(func):
        if not _DIRECTORY:
            return func

        @wraps(func)
        def call(*args, **kwargs):
            with _span(name):
                return func(*args, **kwargs)

        return call

    return decorate


def timed_scan(func):
    """只计取下一批的时间，消费批次的时间归调用方。"""
    if not _DIRECTORY:
        return func

    @wraps(func)
    def scan(*args, **kwargs):
        source = func(*args, **kwargs)
        while True:
            start = perf_counter_ns()
            batch = next(source, None)
            if batch is None:
                record("scan", start, 0)
                return
            record("scan", start, batch.num_rows, batch.nbytes)
            yield batch

    return scan


def bucket_paths(paths):
    """随 footer 校验观察大小，不预先消费一次性迭代器。"""
    if not _DIRECTORY:
        return paths

    def observed():
        for path in paths:
            try:
                record("bucket", perf_counter_ns(), 1, Path(path).stat().st_size)
            except OSError:
                pass
            yield path

    return observed()


def summarize(directory, start_ns, end_ns):
    """串行执行按最内层计时。父进程轮询只占用子进程未覆盖的时间。"""
    spans = []
    counts, sizes, elapsed = Counter(), Counter(), Counter()
    for path in Path(directory).glob("*.jsonl"):
        with path.open(encoding="ascii") as stream:
            for line in stream:
                start, end, name, count, size = json.loads(line)
                start, end = max(start_ns, start), min(end_ns, end)
                if start >= end:
                    continue
                counts[name] += count
                sizes[name] += size
                spans.append((start, end, name))
    events = []
    for index, (start, end, name) in enumerate(spans):
        events.extend(((start, True, index), (end, False, index)))
    active = {}
    previous = start_ns
    for instant, entering, index in sorted(events):
        if active:
            current = max(active.values())
            # 常驻 Worker 可能早于父进程进入轮询。
            if current[2] == "wait":
                workers = [s for s in active.values() if s[2] == "worker"]
                if workers:
                    current = max(s for s in active.values() if s[2] != "wait")
            name = current[2]
        else:
            name = "other"
        elapsed[name] += instant - previous
        previous = instant
        if entering:
            active[index] = spans[index]
        else:
            del active[index]
    elapsed["other"] += end_ns - previous
    return {k: v / 1e9 for k, v in elapsed.items()}, dict(counts), dict(sizes)
