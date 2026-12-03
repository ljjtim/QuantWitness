"""读取规模验收进程的实际驻留内存。"""

import psutil


def measured_rss_bytes(process: psutil.Process) -> int:
    value = process.memory_info().rss
    if type(value) is not int or value < 0:
        raise RuntimeError("扫描基准未取得实际 RSS")
    return value
