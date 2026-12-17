"""Read a local event or order export, preserving the meaning of its fields."""

from __future__ import annotations

import codecs
import csv
import re
import unicodedata
from collections import Counter
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta
from datetime import timezone as tz
from decimal import Decimal, InvalidOperation
from pathlib import Path
from xml.etree.ElementTree import ParseError
from zipfile import BadZipFile
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

UTC = tz.utc  # noqa: UP017 - Python 3.10 support
FIELD_ALIASES = {
    "time": (
        "timestamp",
        "event_time",
        "datetime",
        "time",
        "date",
        "created_at",
        "order_time",
        "pay_time",
        "paid_at",
        "时间",
        "日期",
        "事件时间",
        "行为时间",
        "订单时间",
        "下单时间",
        "支付时间",
        "付款时间",
        "创建时间",
        "订单创建时间",
        "订单日期",
        "下单日期",
        "支付日期",
        "order_date",
        "event_date",
        "paid_time",
    ),
    "user_id": (
        "user_id",
        "visitorid",
        "visitor",
        "uid",
        "customerid",
        "buyerid",
        "user",
        "用户id",
        "访客id",
        "买家id",
        "客户id",
        "用户",
        "用户编号",
    ),
    "item_id": (
        "item_id",
        "productid",
        "item",
        "product",
        "skuid",
        "sku",
        "商品id",
        "商品编号",
        "商品编码",
        "货号",
        "产品id",
        "商品",
    ),
    "order_id": ("order_id", "transaction_id", "orderno", "订单号", "订单编号", "订单id", "交易号"),
    "line_id": ("line_id", "order_line_id", "order_item_id", "订单行号", "订单行id", "订单明细id"),
    "event": (
        "event",
        "event_type",
        "eventname",
        "action",
        "behavior",
        "behavior_type",
        "事件",
        "行为",
        "事件类型",
        "行为类型",
        "事件名",
    ),
    "event_id": ("event_id", "事件id", "行为id", "事件编号"),
    "amount": (
        "amount",
        "revenue",
        "order_total",
        "order_amount",
        "line_amount",
        "paid_amount",
        "金额",
        "订单金额",
        "实付金额",
        "商品小计",
        "行金额",
        "销售额",
        "实付",
    ),
    "currency": ("currency", "currency_code", "币种", "货币", "货币代码"),
}
EVENT_ALIASES = {
    "view": ("view", "pv", "page_view", "view_item", "browse", "浏览", "查看", "商品浏览"),
    "cart": ("cart", "add_to_cart", "addcart", "加购", "加入购物车"),
    "order": (
        "order",
        "place_order",
        "order_created",
        "submit_order",
        "下单",
        "提交订单",
        "创建订单",
    ),
    "pay": (
        "pay",
        "paid",
        "payment_success",
        "pay_success",
        "支付",
        "付款",
        "支付成功",
        "付款成功",
        "已支付",
    ),
    "purchase": ("purchase", "buy", "transaction", "交易", "购买", "成交"),
    "impression": ("impression", "exposure", "曝光", "展示"),
    "click": ("click", "select_item", "点击"),
    "refund": ("refund", "refunded", "退款", "已退款"),
    "other": ("other", "其他"),
}

# An explicit code can disambiguate these familiar symbol/code pairs. Other
# combinations need confirmation; a currency code alone needs no lookup.
SYMBOL_CODES = {
    "€": {"EUR"},
    "¥": {"CNY", "JPY"},
    "£": {"GBP", "GIP", "FKP", "SHP", "EGP"},
    "$": {
        "USD",
        "CAD",
        "AUD",
        "NZD",
        "HKD",
        "SGD",
        "TWD",
        "MXN",
        "BRL",
        "ARS",
        "CLP",
        "COP",
        "UYU",
        "BBD",
        "BMD",
        "BSD",
        "BZD",
        "FJD",
        "GYD",
        "JMD",
        "KYD",
        "LRD",
        "NAD",
        "SBD",
        "SRD",
        "TTD",
        "XCD",
    },
}


def _text(value):
    return "" if value is None else str(value).strip()


def _key(value):
    return re.sub(r"[\s_\-]+", "", unicodedata.normalize("NFKC", _text(value)).casefold())


def _encoding(path):
    with path.open("rb") as stream:
        prefix = stream.read(4)
    if prefix.startswith((codecs.BOM_UTF32_BE, codecs.BOM_UTF32_LE)):
        return "utf-32"
    if prefix.startswith((codecs.BOM_UTF16_BE, codecs.BOM_UTF16_LE)):
        return "utf-16"
    if prefix.startswith(codecs.BOM_UTF8):
        return "utf-8-sig"
    # A long ASCII prefix is common in exports with a few Chinese product IDs.
    # Checking only a sample can choose UTF-8 incorrectly.
    try:
        with path.open(encoding="utf-8") as stream:
            while stream.read(256 * 1024):
                pass
        return "utf-8"
    except UnicodeDecodeError:
        return "gb18030"


@contextmanager
def _table(path, sheet):
    suffix = path.suffix.casefold()
    if suffix in (".csv", ".tsv", ".txt"):
        if sheet is not None:
            raise ValueError("CSV/TSV 没有工作表，请移除 sheet 选项。")
        encoding = _encoding(path)
        with path.open(encoding=encoding, newline="") as stream:
            sample = stream.read(32768)
            stream.seek(0)
            try:
                sep = csv.Sniffer().sniff(sample, delimiters=",\t;|").delimiter
            except csv.Error:
                sep = "\t" if suffix == ".tsv" else ","
            yield csv.reader(stream, delimiter=sep, strict=True), {"encoding": encoding}
        return
    if suffix not in (".xlsx", ".xlsm"):
        raise ValueError("支持 CSV、TSV、TXT、XLSX 或 XLSM；旧版 XLS 请先另存为 XLSX。")
    try:
        from openpyxl import load_workbook
    except ImportError as exc:
        raise ValueError("读取 Excel 需要 openpyxl；请安装此包，或将工作表另存为 CSV。") from exc
    with path.open("rb") as stream:
        try:
            book = load_workbook(stream, read_only=True, data_only=True)
        except (BadZipFile, ParseError, KeyError) as exc:
            raise ValueError("Excel 文件损坏或不含有效的工作簿。") from exc
        try:
            names = [tab.title for tab in book.worksheets]
            if not names:
                raise ValueError("Excel 文件没有工作表。")
            if sheet is None and len(names) != 1:
                raise ValueError(f"Excel 有多个工作表，请用 --sheet 选择：{', '.join(names)}")
            selected = names[0] if sheet is None else sheet
            if selected not in names:
                raise ValueError(f"找不到工作表 {selected}；可选：{', '.join(names)}")
            yield book[selected].iter_rows(values_only=True), {"sheet": selected}
        finally:
            book.close()


def _columns(header, mapping):
    if len(set(header)) != len(header) or "" in header:
        raise ValueError("首行应为唯一、非空的列名；请检查重复列、空白列及无表头文件。")
    if not isinstance(mapping, dict) or set(mapping) - set(FIELD_ALIASES):
        raise ValueError("字段映射应为 {标准字段: 原始列名}，可用字段：" + ", ".join(FIELD_ALIASES))
    result = {}
    for field, aliases in FIELD_ALIASES.items():
        if field in mapping:
            column = mapping[field]
            if column is None:
                continue
            if column not in header:
                raise ValueError(f"映射 {field} 指定的列 {column!r} 不在文件中。")
        else:
            keys = {_key(alias) for alias in aliases}
            candidates = [name for name in header if _key(name) in keys]
            if len(candidates) > 1:
                raise ValueError(f"{field} 可对应多列：{', '.join(candidates)}。请显式映射。")
            if not candidates:
                continue
            column = candidates[0]
        if column in result.values():
            raise ValueError(f"列 {column} 被重复映射，请检查各列含义。")
        result[field] = column
    if "time" not in result:
        raise ValueError("缺少可识别的时间列。请检查首行表头，或用 time 映射业务时间列。")
    return result


def _zone(name):
    if isinstance(name, str) and name.casefold() == "utc":
        return UTC
    try:
        return ZoneInfo(name)
    except (ValueError, TypeError, ZoneInfoNotFoundError) as exc:
        raise ValueError(
            f"时区 {name!r} 不可用，请指定 IANA 时区；Windows 可能需要 tzdata。"
        ) from exc


def _timestamp(value, zone):
    if isinstance(value, datetime):
        instant = value
    elif isinstance(value, date):
        instant = datetime.combine(value, time.min)
    else:
        raw = _text(value)
        if re.fullmatch(r"[0-9]{10}|[0-9]{13}|[0-9]{16}", raw):
            micros = int(raw) * 10 ** (16 - len(raw))
            instant = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=micros)
        elif re.fullmatch(r"[0-9]{8}", raw):
            instant = datetime.strptime(raw, "%Y%m%d")
        else:
            raw = re.sub(
                r"^([0-9]{4})[-/]([0-9]{1,2})[-/]([0-9]{1,2})(?=$|[T ])",
                lambda m: f"{m[1]}-{m[2].zfill(2)}-{m[3].zfill(2)}",
                raw,
            )
            if raw.endswith(("Z", "z")):
                raw = raw[:-1] + "+00:00"
            instant = datetime.fromisoformat(raw)
    if instant.tzinfo is None:
        first = instant.replace(tzinfo=zone, fold=0)
        second = instant.replace(tzinfo=zone, fold=1)
        if first.utcoffset() != second.utcoffset():
            raise ValueError("夏令时切换时刻需给出明确 UTC 偏移量。")
        instant = first
    local = instant.astimezone(zone)
    # Fixed offsets also order repeated autumn wall-clock times chronologically.
    return local.astimezone(tz(local.utcoffset()))


def _amount(raw):
    s = unicodedata.normalize("NFKC", _text(raw))
    if not s:
        return None, ""
    if s.startswith("(") and s.endswith(")"):
        s = "-" + s[1:-1]
    symbols = re.findall(r"[$€£¥]", s)
    if len(symbols) > 1:
        return None, ""
    symbol = next(iter(symbols), "")
    s = s.replace(symbol, "").strip() if symbol else s.strip()
    if "," in s and not re.fullmatch(r"[+-]?[0-9]{1,3}(,[0-9]{3})+(\.[0-9]+)?", s):
        return None, symbol
    try:
        number = Decimal(s.replace(",", ""))
    except InvalidOperation:
        return None, symbol
    return (number if number.is_finite() else None), symbol


def _currency(raw, symbol):
    code = unicodedata.normalize("NFKC", _text(raw)).upper()
    if code in SYMBOL_CODES:
        if symbol and symbol != code:
            return "", False
        symbol, code = code, ""
    if not symbol:
        return code, True
    if code:
        return code, code in SYMBOL_CODES[symbol]
    return ("EUR", True) if symbol == "€" else ("", False)


def read_data(
    path,
    *,
    sheet=None,
    mapping=None,
    timezone="UTC",
    kind="auto",
    event_map=None,
    unknown_users=None,
):
    """Return (events/orders, normalized rows, JSON-safe quality metadata)."""
    path = Path(path)
    if kind not in {"events", "orders", "auto"}:
        raise ValueError("kind 应为 auto、events 或 orders。")
    zone = _zone(timezone)
    if isinstance(unknown_users, str):
        unknown_users = [unknown_users]
    unknown_users = {str(user).strip() for user in unknown_users or ()}
    unknown_users.discard("")
    aliases = {_key(raw): name for name, values in EVENT_ALIASES.items() for raw in values}
    if event_map is not None:
        if not isinstance(event_map, dict) or any(
            not _key(raw) or not isinstance(target, str) or target not in EVENT_ALIASES
            for raw, target in event_map.items()
        ):
            raise ValueError(
                "事件映射应为 {来源事件: 标准事件}，可用值：" + ", ".join(EVENT_ALIASES)
            )
        aliases.update({_key(raw): target for raw, target in event_map.items()})

    try:
        with _table(path, sheet) as (source, metadata):
            source = (row for row in source if any(_text(cell) for cell in row))
            header = [_text(cell) for cell in next(source, ())]
            while header and not header[-1]:
                header.pop()
            if not header:
                raise ValueError("文件或所选工作表为空。")
            columns = _columns(header, {} if mapping is None else mapping)
            if kind == "auto":
                kind = "events" if "event" in columns else "orders"
            if kind == "events" and "event" not in columns:
                raise ValueError("行为明细需要事件列，请显式映射 event。")
            if kind == "orders" and "order_id" not in columns:
                raise ValueError("无法识别行为或订单表。请检查首行表头，并指定事件列或订单号列。")
            if kind == "orders" and "event" in columns:
                raise ValueError(
                    "请按行为事件分析，或在确认每行是订单快照后用 --map event= 忽略事件列。"
                )
            indexes = {field: header.index(col) for field, col in columns.items()}
            return _read_rows(
                source,
                header,
                indexes,
                kind,
                zone,
                aliases,
                unknown_users,
                {
                    **metadata,
                    "mapping": columns,
                    "source_fields": list(columns),
                    "timezone": timezone,
                },
            )
    except (BadZipFile, ParseError, UnicodeError, csv.Error, OSError) as exc:
        raise ValueError(f"文件读取失败，请检查路径、编码、表格格式与文件是否完整：{exc}") from exc


def _read_rows(source, header, indexes, kind, zone, aliases, unknown_users, quality):
    rows = []
    seen_ids = {}
    events = Counter()
    unknown = Counter()
    rejected = Counter()
    duplicates = invalid_amounts = no_event_id = rows_read = 0
    unknown_user_rows = unverified_currencies = 0
    bounds = []
    warnings = []
    for cells in source:
        rows_read += 1
        if len(cells) < len(header) or any(_text(cell) for cell in cells[len(header) :]):
            rejected["列数与表头不符"] += 1
            continue
        values = {field: cells[index] for field, index in indexes.items()}
        try:
            instant = _timestamp(values["time"], zone)
        except (ValueError, OverflowError):
            rejected["时间缺失、格式无效或本地时刻有歧义"] += 1
            continue
        record = {
            field: _text(values.get(field))
            for field in ("user_id", "item_id", "event_id", "order_id")
        }
        if "line_id" in indexes:
            record["line_id"] = _text(values["line_id"])
        raw_event = _text(values.get("event"))
        event = aliases.get(_key(raw_event), "other") if kind == "events" else "order"
        amount, symbol = _amount(values.get("amount"))
        currency, verified = _currency(values.get("currency"), symbol)
        record.update(time=instant, event=event, amount=amount, currency=currency)
        if kind == "events" and record["event_id"]:
            event_id = record["event_id"]
            signature = tuple(cells)
            if event_id in seen_ids:
                if seen_ids[event_id] != signature:
                    raise ValueError(
                        f"同一 event_id 在数据行 {rows_read} 出现冲突，需先核对源记录。"
                    )
                duplicates += 1
                continue
            seen_ids[event_id] = signature
        elif kind == "events":
            no_event_id += 1
        if amount is not None and not verified:
            record["amount"] = None
            unverified_currencies += 1
        elif amount is None and _text(values.get("amount")):
            invalid_amounts += 1
        if record["user_id"] in unknown_users:
            record["user_id"] = ""
            record["excluded_user"] = True
            unknown_user_rows += 1
        if event == "other" and _key(raw_event) not in aliases:
            unknown[raw_event or "（空）"] += 1
        rows.append(record)
        events[event] += 1
        day = instant.date()
        if not bounds:
            bounds = [day, day]
        else:
            bounds = [min(bounds[0], day), max(bounds[1], day)]
    if not rows:
        raise ValueError(f"没有可分析的数据行。读取 {rows_read} 行，跳过原因：{dict(rejected)}。")
    if no_event_id:
        warnings.append(f"{no_event_id} 行没有事件 ID，按原记录保留；可能存在重复上报。")
    if duplicates:
        warnings.append(f"移除 {duplicates} 行事件 ID 和内容均相同的重复记录。")
    if invalid_amounts:
        warnings.append(f"{invalid_amounts} 行金额无法解析，保留其余字段。")
    if unverified_currencies:
        warnings.append(
            f"{unverified_currencies} 行的货币符号与币种列无法核对，金额留空。"
            "请确认后提供明确的币种代码。"
        )
    if unknown_user_rows:
        warnings.append(
            f"{unknown_user_rows} 行命中已指定的匿名标识，行为次数保留，这些标识从去重人数中排除。"
        )
    if unknown:
        warnings.append(
            f"{sum(unknown.values())} 行事件未识别，请核对 unknown_events 或指定事件映射。"
        )
    if rejected:
        warnings.append(
            "部分行已排除：" + "、".join(f"{key} {count} 行" for key, count in rejected.items())
        )
    if kind == "orders":
        warnings.append("按映射的订单日期统计导出记录，包含文件中的所有订单状态。")
    quality.update(
        rows_read=rows_read,
        rows_rejected=sum(rejected.values()),
        duplicates=duplicates,
        anonymous_sentinels=unknown_user_rows,
        unverified_currencies=unverified_currencies,
        events_seen=dict(events),
        unknown_events=dict(unknown.most_common(12)),
        rejected_reasons=dict(rejected),
        date_min=bounds[0].isoformat(),
        date_max=bounds[1].isoformat(),
        warnings=warnings,
    )
    return kind, rows, quality
