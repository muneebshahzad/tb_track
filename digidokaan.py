"""DigiDokaan tracking and settlement client used by the Tick Bags portal."""
import asyncio
import os
import re
import ssl
import time
from datetime import datetime
from html import unescape

import certifi
from aiohttp import ClientError, ClientTimeout


_SSL = ssl.create_default_context(cafile=certifi.where())
_token = ""
_token_at = 0.0
_tracking_cache = {}
_payments_cache = (None, 0.0)


def configuration():
    config = {
        "base_url": (os.getenv("DIGIDOKAAN_API_URL") or "https://digidokaan.pk").rstrip("/"),
        "phone": (os.getenv("DIGIDOKAAN_PHONE") or "").strip(),
        "password": os.getenv("DIGIDOKAAN_PASSWORD") or "",
        "gateway_id": str(os.getenv("DIGIDOKAAN_GATEWAY_ID") or "5").strip(),
    }
    return config if config["phone"] and config["password"] else None


def is_digidokaan_shipment(value, company="", url=""):
    digits = re.sub(r"\D", "", str(value or ""))
    raw = re.sub(r"[^A-Z0-9]", "", str(value or "").upper())
    label = re.sub(r"[^a-z]", "", str(company or "").casefold())
    host = str(url or "").casefold()
    return (
        label in {"digidokaan", "digidokan", "trax"}
        or "digidokaan" in host
        or (len(digits) in {14, 15} and digits.startswith("223"))
    )


async def _access_token(session, config):
    global _token, _token_at
    if _token and time.monotonic() - _token_at < 6 * 60 * 60:
        return _token
    async with session.post(
        config["base_url"] + "/api/auth/login",
        json={"phone": config["phone"], "password": config["password"]},
        headers={"Accept": "application/json"}, timeout=ClientTimeout(total=20), ssl=_SSL,
    ) as response:
        body = await response.json(content_type=None)
    token = str(body.get("token") or "") if isinstance(body, dict) else ""
    if response.status != 200 or not token:
        raise RuntimeError("DigiDokaan authentication failed")
    _token, _token_at = token, time.monotonic()
    return token


async def _post(session, path, payload, timeout=25):
    config = configuration()
    if not config:
        raise RuntimeError("DigiDokaan credentials are not configured")
    token = await _access_token(session, config)
    async with session.post(
        config["base_url"] + "/api/" + path.lstrip("/"), json=payload,
        headers={"Accept": "application/json", "Authorization": "Bearer " + token},
        timeout=ClientTimeout(total=timeout), ssl=_SSL,
    ) as response:
        body = await response.json(content_type=None)
    if response.status != 200 or not isinstance(body, dict):
        raise RuntimeError("DigiDokaan is temporarily unavailable")
    return body


async def fetch_tracking_snapshot(session, tracking_number):
    cn = str(tracking_number or "").strip().upper()
    try:
        result = await _fetch_seller_tracking_snapshot(session, cn)
    except (RuntimeError, OSError, ValueError, asyncio.TimeoutError, ClientError):
        result = {"status": None, "history": [], "source": "DigiDokaan"}
    status = " ".join((result["status"] or "").casefold().split())
    if status not in {"", "booked", "new booked", "order is booked", "consignment booked"}:
        return result
    if not re.fullmatch(r"[A-Z0-9]{8,25}", cn):
        return result
    cache_key = ("public", cn)
    cached = _tracking_cache.get(cache_key)
    if cached and cached[1] > time.monotonic():
        return cached[0] or result
    try:
        async with session.get(
            f"https://digidokaan.pk/tracking-detail/{cn}",
            timeout=ClientTimeout(total=8), ssl=_SSL,
        ) as response:
            history = _public_tracking_history(await response.text()) if response.status == 200 else []
    except (OSError, ValueError, asyncio.TimeoutError, ClientError):
        history = []
    snapshot = {"status": history[-1]["Status"], "history": history, "source": "DigiDokaan"} if history else None
    _tracking_cache[cache_key] = (snapshot, time.monotonic() + 300)
    return snapshot or result


def _public_tracking_history(page):
    table = re.search(r"<table\b[^>]*\btracking-table\b[^>]*>(.*?)</table>", page, re.I | re.S)
    if not table:
        return []
    events = []
    for row in re.findall(r"<tr\b[^>]*>(.*?)</tr>", table[1], re.I | re.S):
        cells = re.findall(r"<td\b[^>]*>(.*?)</td>", row, re.I | re.S)
        if len(cells) != 2:
            continue
        date, status = (" ".join(unescape(re.sub(r"<[^>]+>", " ", cell)).split()) for cell in cells)
        try:
            timestamp = datetime.strptime(date, "%d-%m-%Y %H:%M:%S")
        except ValueError:
            continue
        if status:
            events.append((timestamp, {"Status": status, "Activity_Date": date}))
    return [event for _, event in sorted(events, key=lambda entry: entry[0])]


async def _fetch_seller_tracking_snapshot(session, tracking_number):
    digits = re.sub(r"\D", "", str(tracking_number or ""))
    if not digits or not configuration():
        return {"status": None, "history": [], "source": ""}
    cached = _tracking_cache.get(digits)
    if cached and cached[1] > time.monotonic():
        return cached[0]
    config = configuration()
    displayed = str(tracking_number or "").strip()
    payloads = []
    gateway_candidates = [None, config["gateway_id"]]
    if not digits.startswith("223"):
        gateway_candidates.extend(str(value) for value in range(1, 9))
    for search_value, gateway in (
        (search_value, gateway)
        for gateway in dict.fromkeys(gateway_candidates)
        for search_value in (displayed, digits)
    ):
        payload = {"phone": config["phone"], "search_value": search_value}
        if gateway:
            payload["gateway_id"] = gateway
        if payload not in payloads:
            payloads.append(payload)
    results = await asyncio.gather(*(
        _post(session, "orders/search-courier-order", payload) for payload in payloads
    ), return_exceptions=True)
    rows = []
    for search in results:
        if isinstance(search, dict) and isinstance(search.get("data"), list):
            rows.extend(search["data"])
    wanted = re.sub(r"\W", "", str(tracking_number or "")).casefold()
    row = next((item for item in rows if (
        re.sub(r"\W", "", str(item.get("tracking_no") or "")).casefold() == wanted
        or re.sub(r"\D", "", str(item.get("tracking_no") or "")) == digits
    )), rows[0] if rows else {})
    fallback = str(row.get("courier_status") or row.get("status") or "").strip()
    history = []
    order_id = str(row.get("order_id") or "").strip()
    if order_id:
        detail = await _post(session, "seller/order/get_single_order_detail", {
            "phone": config["phone"], "order_no": order_id,
        })
        data = detail.get("data") if isinstance(detail.get("data"), dict) else {}
        order = data.get("order_detail") if isinstance(data.get("order_detail"), dict) else {}
        tracking = data.get("tracking_response") if isinstance(data.get("tracking_response"), dict) else {}
        events = tracking.get("data") if isinstance(tracking.get("data"), list) else []
        for event in reversed(events):
            status = str(event.get("status") or "").strip()
            if status:
                reason = str(event.get("status_reason") or "").strip()
                history.append({
                    "Status": status + (f" - {reason}" if reason and "unsuccess" in status.casefold() else ""),
                    "Activity_Date": event.get("date_time") or "",
                    "Reason": reason,
                    "ConsigneeName": order.get("customer_name") or "",
                    "ConsigneeCity": order.get("customer_city") or "",
                })
        fallback = str(tracking.get("courier_status") or fallback).strip()
    status = history[-1]["Status"] if history else (fallback or None)
    result = {"status": status, "history": history, "source": "DigiDokaan"}
    terminal = status and any(word in status.casefold() for word in ("delivered", "returned", "cancelled"))
    _tracking_cache[digits] = (result, time.monotonic() + (86400 if terminal else 300))
    return result


def _money(value):
    try:
        return round(float(value or 0), 2)
    except (TypeError, ValueError):
        return 0.0


def _date(value):
    raw = str(value or "").strip()
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00")).isoformat(timespec="seconds")
    except ValueError:
        for date_format in ("%d-%m-%Y %I:%M %p", "%d-%m-%Y %H:%M:%S", "%d-%m-%Y"):
            try:
                return datetime.strptime(raw, date_format).isoformat(timespec="seconds")
            except ValueError:
                continue
    return raw


async def fetch_payment_records(session, force=False):
    """Return DigiDokaan's shipment payment ledger, as used by AL Karamat."""
    global _payments_cache
    if not force and _payments_cache[0] is not None and _payments_cache[1] > time.monotonic():
        return _payments_cache[0]
    config = configuration()
    if not config:
        raise RuntimeError("DigiDokaan credentials are not configured")
    prefixes = [x.strip() for x in os.getenv("DIGIDOKAAN_TRACKING_SEARCH_PREFIX", "223,173").split(",") if x.strip()]
    searches = await asyncio.gather(*(
        _post(session, "orders/search-courier-order", {
            "phone": config["phone"], "search_value": prefix, "gateway_id": config["gateway_id"],
        }, 30) for prefix in prefixes
    ))
    source_rows, seen = [], set()
    for response in searches:
        for row in response.get("data") if isinstance(response.get("data"), list) else []:
            key = str(row.get("tracking_no") or row.get("order_id") or "")
            if key and key not in seen:
                seen.add(key); source_rows.append(row)

    semaphore = asyncio.Semaphore(18)
    async def enrich(row):
        detail_body = {}
        order_id = str(row.get("order_id") or "")
        if order_id:
            try:
                async with semaphore:
                    detail_body = await _post(session, "seller/order/get_single_order_detail", {
                        "phone": config["phone"], "order_no": order_id,
                    }, 15)
            except Exception:
                pass
        data = detail_body.get("data") if isinstance(detail_body.get("data"), dict) else {}
        detail = data.get("order_detail") if isinstance(data.get("order_detail"), dict) else {}
        tracking = data.get("tracking_response") if isinstance(data.get("tracking_response"), dict) else {}
        events = tracking.get("data") if isinstance(tracking.get("data"), list) else []
        latest = next((e for e in events if isinstance(e, dict) and e.get("status")), {})
        status = str(latest.get("status") or row.get("courier_status") or row.get("status") or "Unknown")
        amount = _money(detail.get("amount") if detail else row.get("price"))
        delivery = _money(tracking.get("delivery_charges"))
        other = _money(tracking.get("other_charges"))
        reserve = _money(tracking.get("reserve_amount"))
        settlement_id = str(tracking.get("settlement_id") or "").strip()
        raw_payment = str(detail.get("payment_status") or "").strip().casefold()
        paid = bool(settlement_id) or raw_payment in {"1", "paid", "settled", "completed"}
        net = _money(tracking.get("total_cod_amount")) or max(amount - delivery - other - reserve, 0)
        return {
            "order_id": str(row.get("external_reference_no") or row.get("order_id") or ""),
            "tracking_number": str(row.get("tracking_no") or ""), "created_at": _date(row.get("created_at")),
            "shipment_status": status, "payment_status": "Settled" if paid else "Not paid",
            "order_amount": amount, "delivery_charges": delivery, "other_charges": other,
            "reserve_amount": reserve, "deductions": delivery + other + reserve,
            "net_cod": net, "amount_paid": _money(tracking.get("amount_paid")),
            "settlement_id": settlement_id,
        }
    records = await asyncio.gather(*(enrich(row) for row in source_rows))
    records.sort(key=lambda row: row["created_at"], reverse=True)
    _payments_cache = (records, time.monotonic() + 300)
    return records
