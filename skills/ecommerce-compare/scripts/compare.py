"""Compare observed ecommerce activity in business-local calendar windows."""

import argparse
import json
import sys
from collections import Counter, defaultdict
from datetime import date, timedelta
from pathlib import Path

from measures import comparison, summarize
from read_data import read_data
from report import render

STAGES = ("view", "cart", "order", "pay", "purchase", "impression", "click", "refund", "other")
ADDITIVE = {"view": "views", "pay": "pays", "purchase": "purchases"}


def choose_periods(first, last, base, current):
    if base and not current:
        raise ValueError("--base 需搭配 --current，分别给起止日期。")
    if current:
        if current[0] > current[1] or (base and base[0] > base[1]):
            raise ValueError("开始日期须早于或等于结束日期。")
        if base and base[1] >= current[0]:
            raise ValueError("基期应在本期之前，且两期不能重叠。")
        return base, current, "用户指定的日期范围"
    monday = last - timedelta(days=last.weekday())
    if (monday - first).days >= 7:
        previous = monday - timedelta(days=7)
        mode = "最近两个自然周" if last.weekday() == 6 else "截至文件末日的本周与上周同星期进度"
        return (previous, last - timedelta(days=7)), (monday, last), mode
    return None, (first, last), "文件可观察区间概览"


def missing_ranges(start, end, observed):
    """Use inclusive ranges so long empty exports do not allocate one entry per day."""
    cursor = start.toordinal()
    gaps = []
    for stop in sorted(day.toordinal() for day in observed) + [end.toordinal() + 1]:
        if cursor < stop:
            left = date.fromordinal(cursor).isoformat()
            right = date.fromordinal(stop - 1).isoformat()
            gaps.append(left if left == right else f"{left} 至 {right}")
        cursor = stop + 1
    return gaps


def period(rows, kind, fields, stages, bounds, amount_basis, item):
    start, end = bounds
    source_days = set()
    subset = []
    for row in rows:
        day = row["time"].date()
        if start <= day <= end:
            source_days.add(day)
            if item is None or row["item_id"] == item:
                subset.append(row)
    result = summarize(subset, kind, fields, tracked_events=stages, amount_basis=amount_basis)
    daily = defaultdict(Counter)
    for row in subset:
        day = row["time"].date()
        counts = daily[day]
        if row["event"] in ADDITIVE:
            counts[ADDITIVE[row["event"]]] += 1
    result.update(
        start=start.isoformat(),
        end=end.isoformat(),
        rows=len(subset),
        observed_days=len(source_days),
        missing_dates=missing_ranges(start, end, source_days),
    )
    result["daily"] = {day.isoformat(): dict(counts) for day, counts in sorted(daily.items())}
    if not source_days:
        result["metrics"] = dict.fromkeys(result["metrics"])
    return result


def collect_warnings(base, current, quality):
    notes = list(quality["warnings"])
    for label, window in (("上期", base), ("本期", current)):
        if window is None:
            continue
        if window["missing_dates"]:
            gaps = window["missing_dates"]
            detail = "、".join(gaps[:6]) + (" 等" if len(gaps) > 6 else "")
            notes.append(
                f"{label}缺少日期记录（{detail}）。请核对导出覆盖；缺日无法区分零活动和漏采。"
            )
        notes.extend(f"{label}：{message}" for message in window["warnings"])
    return notes


def build(args):
    kind, rows, quality = read_data(
        args.file,
        sheet=args.sheet,
        kind=args.kind,
        timezone=args.timezone,
        mapping=pairs(args.mapping, allow_ignored=True),
        event_map=pairs(args.event_map),
        unknown_users=args.unknown_user,
    )
    if kind == "orders" and (set(args.tracked_event) - {"order"} or args.event_map):
        raise ValueError("订单快照只提供订单记录；请使用含原始事件与时间的明细分析其他阶段。")
    stages = set(quality["events_seen"]) | set(args.tracked_event)
    first, last = (date.fromisoformat(quality[key]) for key in ("date_min", "date_max"))
    old, new, strategy = choose_periods(first, last, args.base, args.current)
    fields = quality["source_fields"]
    if args.item is not None and not any(r["item_id"] == args.item for r in rows):
        raise ValueError(f"文件中未找到商品编号 {args.item}，请核对商品列和编号。")
    current = period(rows, kind, fields, stages, new, args.amount_basis, args.item)
    base = period(rows, kind, fields, stages, old, args.amount_basis, args.item) if old else None
    warnings = collect_warnings(base, current, quality)
    if args.item is not None:
        warnings.append(
            "只统计所选商品；有序转化要求浏览与后续行为落在同一商品。日期覆盖按源文件检查。"
        )
        if any(not r["item_id"] for r in rows):
            warnings.append("文件中有商品编号缺失的行，其归属不可确定。")
        if args.amount_basis == "order_total":
            warnings.append("整单总额可能含其他商品，商品筛选后无法分摊，金额留空。")
            for window in (base, current):
                if window:
                    window["metrics"]["revenue"] = None
    comparable_calendar = True
    blocked_amount_comparison = False
    if base:
        if (old[1] - old[0]) != (new[1] - new[0]):
            comparable_calendar = False
            warnings.append("两期天数不同，总量变化受时长影响。")
        elif (old[1] - old[0]).days % 7 != 6 and old[0].weekday() != new[0].weekday():
            comparable_calendar = False
            warnings.append("两期星期构成不同，工作日和周末流量差异可能影响结果。")
        if base.get("currency") != current.get("currency"):
            blocked_amount_comparison = True
            warnings.append("两期币种不同或币种信息不一致，金额差值留空。")
        if (
            base["metrics"]["revenue"] is not None
            and current["metrics"]["revenue"] is not None
            and base["amount_events"] != current["amount_events"]
        ):
            blocked_amount_comparison = True
            warnings.append("两期金额对应的行为阶段不同，金额差值留空。")
    if args.amount_basis and not (args.item is not None and args.amount_basis == "order_total"):
        order_days = {}
        boundary_orders = set()
        for r in rows:
            if not r["order_id"] or r["event"] not in ("order", "pay", "purchase"):
                continue
            if args.item is not None and r["item_id"] != args.item:
                continue
            day = r["time"].date()
            window = "current" if new[0] <= day <= new[1] else "outside"
            if old and old[0] <= day <= old[1]:
                window = "base"
            key = r["order_id"]
            if args.amount_basis == "line_amount":
                key = (key, r.get("line_id") or r["item_id"])
            previous = order_days.setdefault(key, window)
            if previous != window:
                boundary_orders.update([previous, window])
        for label, window in (("base", base), ("current", current)):
            if label in boundary_orders and window:
                window["metrics"]["revenue"] = None
                warnings.append("同一单据或商品行跨越所选日期边界，需确认金额归属日期。")
    changes = comparison(base["metrics"], current["metrics"]) if base else {}
    if blocked_amount_comparison and "revenue" in changes:
        changes["revenue"].update(delta=None, relative=None)
    return {
        "kind": kind,
        "timezone": args.timezone,
        "strategy": strategy,
        "item": args.item,
        "amount_basis": args.amount_basis,
        "quality": quality,
        "base": base,
        "current": current,
        "comparison": changes,
        "warnings": list(dict.fromkeys(warnings)),
        "calendar_aligned": comparable_calendar,
        "tracked_events": sorted(stages),
    }


def pairs(values, *, allow_ignored=False):
    result = {}
    for entry in values:
        key, sep, value = entry.partition("=")
        if not (sep and key.strip() and (value.strip() or allow_ignored)) or key.strip() in result:
            raise ValueError(f"映射需形如 名称=值，且名称唯一：{entry}")
        result[key.strip()] = value.strip() or None
    return result


def main():
    parser = argparse.ArgumentParser(
        description="在本地比较电商行为或订单数据，输出中文报告或 JSON。"
    )
    parser.add_argument("file", type=Path)
    parser.add_argument("--base", nargs=2, type=date.fromisoformat, metavar=("START", "END"))
    parser.add_argument("--current", nargs=2, type=date.fromisoformat, metavar=("START", "END"))
    parser.add_argument("--kind", choices=("auto", "events", "orders"), default="auto")
    parser.add_argument("--timezone", default="UTC", help="业务日界与无时区时间的所属时区")
    parser.add_argument("--sheet", help="Excel 工作表名")
    parser.add_argument("--item", help="只分析指定商品编号，业务日期仍依据源文件覆盖")
    parser.add_argument(
        "--unknown-user", action="append", default=[], help="数据字典明确的匿名占位值，可重复"
    )
    parser.add_argument(
        "--map",
        action="append",
        default=[],
        dest="mapping",
        help="规范字段=文件列，留空值可忽略该字段",
    )
    parser.add_argument("--event-map", action="append", default=[], help="原始事件=规范事件")
    parser.add_argument(
        "--tracked-event",
        choices=STAGES,
        action="append",
        default=[],
        help="业务方明确确认已采集的事件，即使全表未出现",
    )
    parser.add_argument(
        "--amount-basis",
        choices=("order_total", "line_amount"),
        help="已确认的金额粒度：整单总额或商品行小计",
    )
    parser.add_argument("--format", choices=("markdown", "json"), default="markdown")
    args = parser.parse_args()
    try:
        result = build(args)
        print(
            json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False)
            if args.format == "json"
            else render(result)
        )
    except (ValueError, OSError, ImportError) as exc:
        parser.exit(2, f"分析未完成：{exc}\n")


if __name__ == "__main__":
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    main()
