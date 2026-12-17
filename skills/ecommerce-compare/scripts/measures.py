"""Comparable period metrics for normalized, time-filtered local records."""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import timezone
from decimal import Decimal, DecimalException, Inexact, localcontext
from math import isfinite

COMMERCE = {"order", "purchase", "pay"}
PEOPLE_STAGES = {"view", "cart", *COMMERCE}
STAGE_NAMES = {"view": "浏览", "cart": "加购", "order": "下单", "pay": "支付", "purchase": "交易"}


def _amount_total(commerce, fields, amount_basis, amount_events, warnings):
    """Sum a confirmed order or line measure; an ambiguous total stays unknown."""
    currency_values = {row["currency"].strip().upper() for row in commerce}
    currency = next(iter(currency_values)) if len(currency_values) == 1 else None
    currency = currency or None
    if "amount" not in fields:
        return None, currency
    if amount_basis is None:
        warnings.append("金额列尚未确认是整单总额还是每行小计，暂不汇总。")
        return None, currency
    if amount_basis not in {"order_total", "line_amount"}:
        raise ValueError("amount_basis 须为 order_total 或 line_amount。")
    if not commerce:
        return None, currency
    if len(amount_events) > 1:
        warnings.append("金额记录包含多个行为阶段，请按同一阶段筛选后再汇总。")
        return None, currency
    if len(currency_values) > 1:
        warnings.append("订单记录包含多种币种或部分币种缺失，请按币种分别汇总。")
        return None, None
    if not currency:
        warnings.append("金额未标明币种；汇总以这些记录均为同一币种为前提。")
    if any(not row["order_id"] or row["amount"] is None for row in commerce):
        warnings.append("订单记录含缺失的单号或金额，无法核实完整总额。")
        return None, currency

    orders = defaultdict(list)
    for row in commerce:
        orders[row["order_id"]].append(row)
    total = Decimal(0)
    for lines in orders.values():
        if amount_basis == "order_total":
            amounts = {row["amount"] for row in lines}
            if len(amounts) != 1:
                warnings.append("同一单号对应不同整单金额，请确认金额列或订单版本。")
                return None, currency
            total += next(iter(amounts))
        else:
            if len(lines) > 1:
                keys = [row.get("line_id") for row in lines]
                if not all(keys):
                    keys = [row["item_id"] for row in lines]
                if not all(keys) or len(set(keys)) != len(keys):
                    warnings.append("同单多行缺少唯一商品行标识，可能重复，无法核实行小计。")
                    return None, currency
            total += sum(row["amount"] for row in lines)
    if total == total.to_integral_value() and total.adjusted() < 300:
        return int(total), currency
    number = float(total)
    if not isfinite(number) or Decimal(str(number)) != total:
        warnings.append("金额精度超出当前报表的数值表示范围。")
        return None, currency
    return number, currency


def summarize(rows, kind, source_fields, *, amount_basis=None, tracked_events=None):
    """Summarize one interval; tracked_events is the file-wide event vocabulary."""
    fields = set(source_fields)
    stage_counts = Counter()
    anonymous = Counter()
    users = defaultdict(set)
    first_views = {}
    last_outcomes = {"pay": {}, "purchase": {}}
    item_counts = defaultdict(lambda: {"views": 0, "pays": 0, "purchases": 0})
    item_orders = defaultdict(set)
    item_measures = {"view": "views", "pay": "pays", "purchase": "purchases"}
    missing_items = Counter()
    commerce = []
    warnings = []
    for row in rows:
        stage = row["event"]
        stage_counts[stage] += 1
        if stage in COMMERCE:
            commerce.append(row)
            if row["item_id"]:
                item_orders[row["item_id"]].add(row["order_id"])
            elif stage == "order":
                missing_items[stage] += 1
        if stage in item_measures:
            if row["item_id"]:
                item_counts[row["item_id"]][item_measures[stage]] += 1
            else:
                missing_items[stage] += 1
        if stage not in PEOPLE_STAGES:
            continue
        user = row["user_id"]
        if not user:
            if not row.get("excluded_user"):
                anonymous[stage] += 1
            continue
        users[stage].add(user)
        if stage == "view" or stage in last_outcomes:
            moment = row["time"].astimezone(timezone.utc)  # noqa: UP017 - Python 3.10 support
            if stage == "view":
                first_views[user] = min(moment, first_views.get(user, moment))
            else:
                latest = last_outcomes[stage]
                latest[user] = max(moment, latest.get(user, moment))

    tracked = set(tracked_events or ()) | stage_counts.keys()
    if kind == "orders" and "event" not in fields:
        tracked.add("order")
    absent = sorted((tracked & PEOPLE_STAGES) - stage_counts.keys())
    if absent:
        labels = "、".join(STAGE_NAMES[s] for s in absent)
        warnings.append(f"该窗口未观察到{labels}，需确认相应事件的采集完整性。")
    if anonymous and "user_id" in fields:
        labels = "、".join(f"{STAGE_NAMES[s]} {n} 行" for s, n in sorted(anonymous.items()))
        warnings.append(f"用户标识缺失（{labels}），相关人数及比率无法完整核实。")
    if missing_items and "item_id" in fields:
        missing = sum(missing_items.values())
        warnings.append(
            f"有 {missing} 行浏览、下单或成交记录缺少商品标识，商品维度只覆盖有标识的行。"
        )

    def people(stage):
        if stage not in tracked or "user_id" not in fields or anonymous[stage]:
            return None
        return len(users[stage])

    metrics = {
        "events": sum(stage_counts.values()),
        "views": stage_counts["view"] if "view" in tracked else None,
        "viewers": people("view"),
        "carts": people("cart"),
        "placed_users": people("order"),
        "paid_users": people("pay"),
        "pay_events": stage_counts["pay"] if "pay" in tracked else None,
        "purchase_events": stage_counts["purchase"] if "purchase" in tracked else None,
        "purchase_users": people("purchase"),
    }
    for stage in ("click", "impression", "refund", "other"):
        metrics[f"{stage}_events"] = stage_counts[stage] if stage in tracked else None
    for stage, outcome_times in last_outcomes.items():
        count = None
        rate = None
        if people(stage) is not None and metrics["viewers"] is not None:
            matched = first_views.keys() & outcome_times.keys()
            count = sum(first_views[user] < outcome_times[user] for user in matched)
            tied = sum(first_views[user] == outcome_times[user] for user in matched)
            if tied:
                warnings.append(
                    f"{tied} 人的浏览与{STAGE_NAMES[stage]}时间相同，无法确认先后，未计入有序转化。"
                )
            if metrics["viewers"]:
                rate = count / metrics["viewers"]
        label = "paid" if stage == "pay" else "purchase"
        metrics[f"viewers_then_{label}"] = count
        metrics[f"view_to_{stage}_rate"] = rate

    metrics["orders"] = None
    if "order_id" in fields and tracked & COMMERCE:
        ids = {row["order_id"] for row in commerce}
        if "" in ids:
            warnings.append("部分订单行为缺少订单号，去重订单数未知。")
        else:
            metrics["orders"] = len(ids)
    elif commerce:
        warnings.append("缺少订单号，无法从购买或支付记录核实订单数。")
    amount_events = sorted({row["event"] for row in commerce})
    with localcontext() as context:
        # Refuse silently rounded sums even for extreme decimal input.
        context.traps[Inexact] = True
        try:
            metrics["revenue"], currency = _amount_total(
                commerce, fields, amount_basis, amount_events, warnings
            )
        except DecimalException:
            metrics["revenue"], currency = None, None
            warnings.append("金额超出可精确汇总的范围，请核查原始金额列。")
    if metrics["revenue"] is not None:
        warnings.append("金额按录入的订单或商品行汇总，未抵减退款。")
    if "order_id" in fields and tracked & COMMERCE:
        for item in sorted(item_orders.keys() | item_counts.keys()):
            ids = item_orders[item]
            item_counts[item]["orders"] = None if "" in ids else len(ids)
    return {
        "metrics": metrics,
        "warnings": warnings,
        "items": dict(item_counts),
        "currency": currency,
        "amount_events": amount_events,
    }


def comparison(base_metrics, current_metrics):
    """Absolute delta (ratio units for rates) and relative change vs. base."""
    result = {}
    for key in dict.fromkeys([*base_metrics, *current_metrics]):
        base = base_metrics.get(key)
        current = current_metrics.get(key)
        delta = relative = None
        if base is not None and current is not None:
            if isinstance(base, int) and isinstance(current, int):
                delta = current - base
            else:
                delta = float(Decimal(str(current)) - Decimal(str(base)))
                if not isfinite(delta):
                    delta = None
            if base != 0 and delta is not None:
                relative = float(Decimal(str(delta)) / Decimal(str(base)))
                if not isfinite(relative):
                    relative = None
        result[key] = {"base": base, "current": current, "delta": delta, "relative": relative}
    return result
