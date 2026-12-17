"""Render the computed evidence without assuming why a metric changed."""

import math
import re
from datetime import date

LABELS = {
    "impression_events": "曝光次数",
    "click_events": "点击次数",
    "views": "浏览次数",
    "viewers": "浏览人数",
    "carts": "加购人数",
    "placed_users": "下单人数",
    "pay_events": "支付次数",
    "paid_users": "支付人数",
    "viewers_then_paid": "先浏览后支付人数",
    "view_to_pay_rate": "浏览后支付率",
    "purchase_events": "交易事件次数",
    "purchase_users": "交易人数",
    "viewers_then_purchase": "先浏览后交易人数",
    "view_to_purchase_rate": "浏览后交易率",
    "orders": "可识别的去重订单数",
    "revenue": "按确认口径汇总的金额",
    "refund_events": "退款事件数",
    "other_events": "其他事件数",
}
RATES = {"view_to_pay_rate", "view_to_purchase_rate"}


def number(value, suffix="", *, signed=False):
    if value is None:
        return "—"
    precision = f"{abs(value):,.2f}".rstrip("0").rstrip(".")
    if value and math.isclose(float(precision.replace(",", "")), 0):
        precision = "<0.01"
    sign = "−" if value < 0 else "+" if value > 0 and signed else ""
    return sign + precision + suffix


def fmt(value, key):
    if value is not None and key in RATES:
        return number(100 * value, "%")
    return number(value)


def day_evidence(result):
    base, cur = result["base"], result["current"]
    if not base or not result["calendar_aligned"]:
        return ""
    offset = date.fromisoformat(cur["start"]) - date.fromisoformat(base["start"])
    stages = set(result["tracked_events"])
    for stage, key, label in (
        ("pay", "pays", "支付事件数"),
        ("purchase", "purchases", "交易事件数"),
        ("view", "views", "浏览次数"),
    ):
        if stage not in stages:
            continue
        changes = []
        for curr_day, counts in cur["daily"].items():
            old_day = (date.fromisoformat(curr_day) - offset).isoformat()
            if old_day in base["daily"]:
                before, after = base["daily"][old_day].get(key, 0), counts.get(key, 0)
                if before != after:
                    changes.append((abs(after - before), curr_day, old_day, before, after))
        if changes:
            _, new_day, old_day, before, after = max(changes)
            return (
                f"按两期内相同天序对齐，{label}变动最大的一组可观察日期为 "
                f"{old_day}（{number(before)}）与 {new_day}（{number(after)}）。"
            )
    return ""


def span(window):
    return f"{window['start']} 至 {window['end']}"


def safe(value):
    text = (
        str(value)
        .replace("\n", " ")
        .replace("\r", " ")
        .replace("|", "｜")
        .replace("<", "〈")
        .replace(">", "〉")
    )
    return re.sub(r"([\\`*_\[\]~])", r"\\\1", text)


def item_evidence(result):
    current, base = result["current"], result["base"]
    stages = set(result["tracked_events"])
    choices = (
        [("orders", "含该商品的去重订单数")]
        if result["kind"] == "orders"
        else [
            (key, label)
            for stage, key, label in (
                ("pay", "pays", "支付事件数"),
                ("purchase", "purchases", "交易事件数"),
                ("view", "views", "浏览次数"),
            )
            if stage in stages
        ]
    )
    for key, label in choices:
        items = current["items"]
        if not base:
            ranking = sorted(((m.get(key) or 0, name) for name, m in items.items()), reverse=True)
            ranking = [(n, name) for n, name in ranking if n > 0][:3]
            if ranking:
                details = "、".join(f"{safe(name)}（{number(n)}）" for n, name in ranking)
                return f"按{label}排序，商品靠前的是 {details}。"
            continue
        if not base["rows"] or not current["rows"]:
            continue
        old_items = base["items"]
        changes = []
        for name in set(items) | set(old_items):
            before = old_items.get(name, {}).get(key, 0)
            after = items.get(name, {}).get(key, 0)
            if before is not None and after is not None and before != after:
                changes.append((abs(after - before), str(name), before, after))
        if changes:
            changes.sort(key=lambda x: (-x[0], x[1]))
            detail = "、".join(
                f"{safe(name)}（{number(b)} → {number(c)}）" for _, name, b, c in changes[:3]
            )
            return f"就文件内的{label}而言，变化量绝对值最大的商品为 {detail}。"
    return ""


def render(result):
    base, cur = result["base"], result["current"]
    metrics = cur["metrics"]
    old = base["metrics"] if base else {}
    changes = result["comparison"]
    lines = [
        "# 电商数据比较" if base else "# 电商数据概览",
        "",
        f"{result['strategy']}。本期 {span(cur)}"
        + (f"，上期 {span(base)}" if base else "")
        + f"。业务时区 {safe(result['timezone'])}。",
        "",
    ]
    q = result["quality"]
    if result.get("item") is not None:
        lines += [f"商品编号 {safe(result['item'])}。", ""]
    lines.append(
        f"源文件 {q['rows_read']:,} 行，解析排除 {q['rows_rejected']:,} 行，"
        f"确认重复 {q['duplicates']:,} 行。"
        f"本期纳入 {cur['rows']:,} 行" + (f"，上期 {base['rows']:,} 行。" if base else "。")
    )
    lines.append("")
    uncertain = not result["calendar_aligned"] or any(w and w["missing_dates"] for w in (base, cur))
    if uncertain:
        lines += [
            "**日期覆盖或可比性待确认。** 下列数字描述文件内已观察到的记录，详情见口径说明。",
            "",
        ]
    if not cur["observed_days"]:
        lines.append("所选本期没有记录，无法给出本期水平。")
    elif cur["rows"] == 0:
        lines.append("该商品在本期没有匹配记录，表中计数以源文件的采集范围为限。")
    elif result["kind"] == "orders":
        lines.append(
            f"本期可识别的订单数为 {fmt(metrics.get('orders'), 'orders')}。"
            "浏览和支付转化需要相应的行为明细。"
        )
    else:
        focus = next(
            (
                key
                for key in ("view_to_pay_rate", "view_to_purchase_rate")
                if metrics.get(key) is not None
            ),
            None,
        )
        if focus:
            converted, stage = (
                ("viewers_then_paid", "支付")
                if focus == "view_to_pay_rate"
                else ("viewers_then_purchase", "交易")
            )
            sentence = (
                f"本期 {number(metrics['viewers'])} 位浏览者中，"
                f"{number(metrics[converted])} 位在同一期间随后发生{stage}，"
                f"占 {fmt(metrics[focus], focus)}。"
            )
            if old.get(focus) is not None:
                change = changes[focus]
                sentence += (
                    f"上期为 {number(old[converted])}/{number(old['viewers'])}"
                    f"（{fmt(old[focus], focus)}），"
                    f"相差 {number(change['delta'] * 100, ' 个百分点', signed=True)}。"
                )
            lines.append(sentence)
        else:
            lines.append(
                "本期可核实的行为指标见下表。浏览后支付率需要浏览、支付、可识别的用户和事件时间。"
            )
    lines += [
        "",
        "| 指标 | 上期 | 本期 | 变化 | 相对变化 |" if base else "| 指标 | 本期 |",
        "|---|---:|---:|---:|---:|" if base else "|---|---:|",
    ]
    for key, label in LABELS.items():
        value = metrics.get(key)
        if old.get(key) is None and value is None:
            continue
        if (
            key == "revenue"
            and cur.get("currency")
            and (not base or base.get("currency") == cur["currency"])
        ):
            label += f"（{safe(cur['currency'])}）"
        if base:
            ch = changes[key]
            d, r = ch["delta"], ch["relative"]
            diff = (
                number(d * 100, " 个百分点", signed=True)
                if key in RATES and d is not None
                else number(d, signed=True)
            )
            before_text, after_text = fmt(old.get(key), key), fmt(value, key)
            if key == "revenue" and base.get("currency") != cur.get("currency"):
                before_text += f" {safe(base.get('currency') or '币种未标明')}"
                after_text += f" {safe(cur.get('currency') or '币种未标明')}"
            lines.append(
                f"| {label} | {before_text} | {after_text} | {diff} | "
                f"{number(None if r is None else 100 * r, '%', signed=True)} |"
            )
        else:
            lines.append(f"| {label} | {fmt(value, key)} |")
    evidence = item_evidence(result)
    if evidence:
        lines += ["", evidence]
    dates = day_evidence(result)
    if dates:
        lines += ["", dates]
    notes = list(result["warnings"])
    notes.append("日期取自文件；首末日的截取时刻和各阶段的采集完整性需结合导出设置确认。")
    if base and any(c["base"] == 0 and c["current"] is not None for c in changes.values()):
        notes.append("上期为 0 的指标只报告绝对变化，相对变化无定义。")
    if result["kind"] == "orders" and evidence:
        notes.append("同一订单可含多种商品，各商品的订单数不能相加得到全店订单数。")
    if result["kind"] == "events" and metrics.get("orders") is not None:
        notes.append(
            "订单数按窗口内发生下单、交易或支付的单号去重。跨期出现的同一单号可分别计入两期。"
        )
    lines += ["", "## 口径与下一步", ""]
    lines.extend(f"- {safe(note)}" for note in dict.fromkeys(notes))
    if uncertain:
        next_check = "核对标出的日期、时区和导出时间，再用两个覆盖一致的窗口复算。"
    elif result["kind"] == "orders" and metrics.get("revenue") is None:
        next_check = "核对金额列表示整单总额还是商品行小计，并确认币种后再比较金额。"
    elif evidence and result["kind"] == "events":
        next_check = (
            "核对上述商品在两期的浏览人数及随后发生交易或支付的人数；商品事件数本身无法说明转化率变化的原因。"
            if base
            else "查看靠前商品的浏览人数和后续成交人数，判断访问量与成交是否集中在同一批商品。"
        )
    elif not base:
        next_check = "提供上一个相同星期构成的可比窗口，才能判断这些指标是在上升还是下降。"
    else:
        next_check = "按业务问题补充活动、渠道或商品明细，再核对变化集中在哪一部分。"
    lines.append(f"- 下一步可{next_check}")
    return "\n".join(lines)
