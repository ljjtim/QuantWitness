"""从冻结交易日历和已准入的证券日期键生成日频因果键批。"""
from bisect import bisect_right
from collections import defaultdict
from collections.abc import Mapping
from datetime import date, time, timedelta
from sys import getsizeof

from .causal_time import CausalTimeContractError


PUBLICATION = "next_session_open_following_publication_date"


def schedule_requests(rule):
    return {rule[key] for key in ("membership_request_id", "presence_request_id") if key in rule}


def collect_schedule_keys(batches, memory_bytes):
    """在来源预算内将日期与证券批次整理为排程键。"""
    keys = defaultdict(set)
    instruments = {}
    for batch in batches:
        for day, code in zip(batch.column(0).to_pylist(), batch.column(1).to_pylist(), strict=True):
            if type(day) is not date or not isinstance(code, str) or not code:
                raise ValueError("排程键须为非空日期和证券代码")
            keys[day].add(instruments.setdefault(code, code))
        used = (getsizeof(keys) + getsizeof(instruments) + sum(map(getsizeof, instruments))
                + sum(getsizeof(day) + getsizeof(group) for day, group in keys.items()))
        if used + batch.nbytes > memory_bytes:
            raise ValueError("日频排程证券日期键超过来源节点内存预算")
    return {day.isoformat(): group for day, group in keys.items()}


def _validate_window(rule, kind):
    if any(type(rule[k]) is not int for k in ("start_offset", "end_offset")):
        raise CausalTimeContractError("窗口偏移须为交易日整数")
    for k in ("start_time", "end_time"):
        try:
            clock = time.fromisoformat(rule[k])
        except (ValueError, TypeError) as exc:
            raise CausalTimeContractError("排程时刻使用本地 HH:MM:SS") from exc
        if len(rule[k]) != 8 or clock.isoformat() != rule[k] or clock.tzinfo:
            raise CausalTimeContractError("排程时刻使用本地 HH:MM:SS")
    start = (rule["start_offset"], rule["start_time"])
    end = (rule["end_offset"], rule["end_time"])
    decision = (1, "09:30:00")
    if start > end or (kind == "feature" and end > decision) or (
            kind == "label" and (start < decision or end <= decision)):
        raise CausalTimeContractError("日频特征窗口须在决策前结束，标签窗口须位于决策之后")


def _bounds(days, i, window):
    return tuple(days[i + window[side + "_offset"]] + "T" + window[side + "_time"] + "+08:00"
                 for side in ("start", "end"))


def _months(bounds):
    start, end = bounds
    month = date.fromisoformat(start[:10]).replace(day=1)
    months = []
    while month.isoformat() <= end:
        months.append(month.isoformat()[:7])
        month = date(month.year + (month.month == 12), month.month % 12 + 1, 1)
    return months


def validate_schedule(plan):
    rule = plan["daily_schedule"]
    required = {"first_observation", "last_observation", "start_offset", "end_offset",
                "start_time", "end_time", "constant_axes", "key_order"}
    if not isinstance(rule, Mapping) or not required <= rule.keys() or set(rule) - required - {
        "instruments", "membership_request_id", "presence_request_id", "warmup_sessions", "source_windows",
    }:
        raise CausalTimeContractError("日频排程字段无效")
    if ("instruments" in rule) == ("membership_request_id" in rule):
        raise CausalTimeContractError("排程须选择静态证券或历史成分请求")
    if "instruments" in rule:
        codes = rule["instruments"]
        if not isinstance(codes, (tuple, list)) or not codes or any(not isinstance(c, str) or not c for c in codes) or len(set(codes)) != len(codes):
            raise CausalTimeContractError("静态排程证券必须非空且唯一")
    for field in ("membership_request_id", "presence_request_id"):
        if field in rule and (not isinstance(rule[field], str) or not rule[field]):
            raise CausalTimeContractError("排程请求标识无效")
    warmup = rule.get("warmup_sessions", 0)
    if type(warmup) is not int or warmup < 0 or (plan["kind"] != "feature" and (warmup or "presence_request_id" in rule)):
        raise CausalTimeContractError("仅特征历史上下文可扩展预热或匹配来源键")
    if warmup and "instruments" in rule:
        raise CausalTimeContractError("静态证券清单不适用入池预热，warmup_sessions 须为 0 或省略")
    if "presence_request_id" in rule and rule["presence_request_id"] not in {s["request_id"] for s in plan["sources"]}:
        raise CausalTimeContractError("特征行存在性须来自本节点已绑定的特征来源")
    _validate_window(rule, plan["kind"])
    sources = plan["sources"]
    clocks = {"next_session_open", "business_effective_date", "session_open"}
    if plan["kind"] == "feature":
        clocks.add(PUBLICATION)
    if not sources or any(s.get("daily_time", {}).get("rule") not in clocks for s in sources):
        raise CausalTimeContractError("排程来源时钟无效，公告只允许用于特征")
    if any(s["daily_time"]["rule"] != "next_session_open" for s in sources
           if s["request_id"] in schedule_requests(rule)):
        raise CausalTimeContractError("排程键必须次日开盘可见")
    if any(s["daily_time"].get("timezone") != "Asia/Shanghai" for s in sources):
        raise CausalTimeContractError("日频排程来源时区须为 Asia/Shanghai")
    days = tuple(sources[0]["daily_time"]["sessions"])
    if any(tuple(s["daily_time"]["sessions"]) != days for s in sources[1:]):
        raise CausalTimeContractError("日频排程的来源交易日历须相同")
    if rule["first_observation"] not in days or rule["last_observation"] not in days:
        raise CausalTimeContractError("排程观察范围不在冻结日历中")
    first, last = days.index(rule["first_observation"]), days.index(rule["last_observation"])
    if first > last or first + min(rule["start_offset"], rule["end_offset"]) < 0 or last + max(1, rule["end_offset"], rule["start_offset"]) >= len(days):
        raise CausalTimeContractError("排程窗口或决策日超出日历")
    windows = rule.get("source_windows", {})
    by_port = {s["port"]: s["daily_time"]["rule"] for s in sources}
    if not isinstance(windows, Mapping) or windows.keys() - by_port.keys():
        raise CausalTimeContractError("source_windows 含未声明端口或格式无效")
    for port, clock in by_port.items():
        if clock != PUBLICATION:
            continue
        spec = windows.get(port)
        if not isinstance(spec, Mapping) or set(spec) != {"publication_start"}:
            raise CausalTimeContractError(f"{port} 须声明公告自然日起点 publication_start")
        try:
            seed = date.fromisoformat(spec["publication_start"]).isoformat()
        except (TypeError, ValueError) as exc:
            raise CausalTimeContractError("公告起点须为自然日") from exc
        if seed != spec["publication_start"] or not days[0] <= seed <= days[first]:
            raise CausalTimeContractError("公告起点须在冻结日历内且不晚于首个观察日")
    offsets = {"start_offset", "end_offset"}
    for port, override in windows.items():
        if by_port[port] == PUBLICATION:
            continue
        if (not isinstance(override, Mapping) or not offsets <= override.keys()
                or override.keys() - offsets - {"start_time", "end_time"}):
            raise CausalTimeContractError(f"{port} 的 source_windows 字段无效")
        window = {**rule, **override}
        _validate_window(window, plan["kind"])
        if first + window["start_offset"] < 0 or last + window["end_offset"] >= len(days):
            raise CausalTimeContractError(f"{port} 的窗口超出冻结日历")
        if plan["kind"] == "feature" and by_port[port] == "next_session_open" and window["end_offset"] > 0:
            raise CausalTimeContractError(f"{port} 的次日开盘来源只能取决策日前的日期")
    keys = tuple(plan["key_columns"])
    if keys[:2] != ("entity_id", "observation_session") or not isinstance(rule["constant_axes"], Mapping) or set(rule["constant_axes"]) != set(keys[2:]):
        raise CausalTimeContractError("排程常量轴与正式行键不一致")
    from .project_causal_contract import CausalKeyProduct
    CausalKeyProduct([["instrument"], [days[first]], *(rule["constant_axes"][k] for k in keys[2:])], rule["key_order"])
    return days, first, last


def freeze_schedule(plan, dated_entities):
    """逐日冻结实际有序证券、时点与逻辑月份，同一证券清单只保存一次。"""
    days, first, last = validate_schedule(plan)
    rule = plan["daily_schedule"]
    if schedule_requests(rule) - dated_entities.keys():
        raise CausalTimeContractError("排程缺少已准入的证券日期键")
    members = dated_entities.get(rule.get("membership_request_id"), {})
    snapshots = sorted(members)
    presence = dated_entities.get(rule.get("presence_request_id"))
    static = rule.get("instruments")
    pools, items = {}, []
    for i in range(first, last + 1):
        if static is not None:
            codes = set(static)
        else:
            codes = set()
            for day in days[i:min(i + rule.get("warmup_sessions", 0), last) + 1]:
                pos = bisect_right(snapshots, day)
                if pos:
                    codes.update(members[snapshots[pos - 1]])
        if presence is not None:
            codes.intersection_update(presence.get(days[i], ()))
        if not codes:
            continue
        pool = pools.setdefault(tuple(sorted(codes)), len(pools))
        day = days[i+1]
        default = _bounds(days, i, rule)
        windows = {}
        for port, override in rule.get("source_windows", {}).items():
            if "publication_start" in override:
                # 公告以自然日零点观测，周末、休市期间的披露也属于下一开盘。
                prior = date.fromisoformat(day) - timedelta(days=1)
                windows[port] = (override["publication_start"] + "T00:00:00+08:00",
                                 prior.isoformat() + "T00:00:00+08:00")
            else:
                windows[port] = _bounds(days, i, {**rule, **override})
        bounds = {s["port"]: windows.get(s["port"], default) for s in plan["sources"]}
        items.append({
            "key_axes": [{"pool": pool}, [day], *(rule["constant_axes"][key] for key in plan["key_columns"][2:])],
            "key_order": rule["key_order"], "decision_time": day + "T09:30:00+08:00",
            "window_start": min(start for start, _ in bounds.values()),
            "window_end": max(end for _, end in bounds.values()),
            "source_partitions": {port: _months(pair) for port, pair in bounds.items()},
            **({"source_windows": bounds} if windows else {}),
        })
    if not items:
        raise CausalTimeContractError("日频排程在观察范围内没有来源键")
    return {**plan, "entity_pools": list(pools), "work_items": items}
