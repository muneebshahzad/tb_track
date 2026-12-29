from __future__ import annotations

import asyncio
import json
import os
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import quote, urlencode

import aiohttp
import requests
from flask import Blueprint, jsonify, render_template, request

from db import get_app_setting, set_app_setting
from shopify_protected_data import get_graphql_endpoint, get_graphql_token, get_shop_domain

abandoned_bp = Blueprint("abandoned", __name__)
abandoned_checkout_cache = {"rows": None, "expires_at": 0.0}
ABANDONED_VIEWED_SETTING_KEY = "abandoned_checkout_viewed_v1"

def parse_money(value, default=0.0):
    try:
        return float(value if value not in (None, "") else default)
    except (TypeError, ValueError):
        return float(default)

def shopify_admin_store_slug():
    configured = str(os.getenv("SHOPIFY_ADMIN_STORE_SLUG") or "").strip()
    if configured:
        return configured
    domain = get_shop_domain()
    return domain.split(".", 1)[0] if domain else "tick-bags-best-bean-bags-in-pakistan"

async def async_shopify_fetch(session, resource_path):
    domain = get_shop_domain()
    token = get_graphql_token()
    if not domain or not token:
        raise RuntimeError("Shopify connection is not configured.")
    version = os.getenv("SHOPIFY_GRAPHQL_API_VERSION", "2026-04")
    url = f"https://{domain}/admin/api/{version}/{str(resource_path).lstrip('/')}"
    async with session.get(url, headers={"X-Shopify-Access-Token": token, "Content-Type": "application/json"}, timeout=aiohttp.ClientTimeout(total=30)) as response:
        response.raise_for_status()
        return await response.json()

def parse_int(value, default=0):
    try:
        return int(float(value or default))
    except (TypeError, ValueError):
        return int(default)

def parse_date_for_sort(value):
    if not value:
        return datetime.min
    raw = str(value).replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(raw)
    except ValueError:
        pass
    for fmt in ("%Y-%m-%d %H:%M:%S %z", "%b %d, %Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(raw, fmt)
        except ValueError:
            continue
    return datetime.min

def parse_date_timestamp(value):
    parsed = parse_date_for_sort(value)
    if parsed == datetime.min:
        return 0.0
    try:
        return parsed.timestamp()
    except (OverflowError, OSError, ValueError):
        return 0.0

def normalize_customer_lookup_value(value):
    return str(value or "").strip().lower()

def normalize_customer_phone(value):
    if isinstance(value, dict):
        value = value.get("phone") or value.get("number") or ""
    digits = "".join(ch for ch in str(value or "") if ch.isdigit())
    if digits.startswith("00"):
        digits = digits[2:]
    if digits.startswith("92") and len(digits) > 10:
        digits = digits[2:]
    return digits[-10:] if len(digits) >= 10 else digits

def normalize_country_code(value):
    return str(value or "").strip().upper()

def infer_country_code(country):
    normalized = str(country or "").strip().lower()
    aliases = {
        "pakistan": "PK",
        "united states": "US",
        "usa": "US",
        "united kingdom": "GB",
        "uk": "GB",
        "united arab emirates": "AE",
        "uae": "AE",
        "saudi arabia": "SA",
    }
    return aliases.get(normalized, "")

def get_phone_country_prefix(country_code):
    prefixes = {
        "PK": "92",
        "US": "1",
        "CA": "1",
        "GB": "44",
        "AE": "971",
        "SA": "966",
    }
    return prefixes.get(normalize_country_code(country_code), "")

def format_customer_phone(phone, country_code=""):
    raw = str(phone or "").strip()
    if not raw:
        return ""
    digits = "".join(ch for ch in raw if ch.isdigit())
    if not digits:
        return raw
    if raw.startswith("+"):
        return f"+{digits}"
    if digits.startswith("00"):
        return f"+{digits[2:]}"
    prefix = get_phone_country_prefix(country_code)
    local = normalize_customer_phone(raw)
    if prefix and local:
        return f"+{prefix}{local}"
    return raw

def get_customer_phone_candidates(checkout, shipping, billing, customer):
    default_address = as_dict(checkout.get("default_address"))
    return [
        checkout.get("phone"),
        shipping.get("phone"),
        billing.get("phone"),
        customer.get("phone"),
        default_address.get("phone"),
    ]

def first_present(values):
    for value in values:
        if value:
            return value
    return ""

def format_currency_amount(value, currency="PKR"):
    amount = parse_money(value, 0)
    currency = str(currency or "PKR").upper()
    amount_text = f"{int(amount):,}" if amount == int(amount) else f"{amount:,.2f}"
    symbols = {
        "USD": "$",
        "GBP": "£",
        "EUR": "€",
    }
    if currency in symbols:
        return f"{symbols[currency]}{amount_text} ({currency})"
    if currency == "PKR":
        return f"PKR {amount_text}"
    return f"{amount_text} {currency}"

async def fetch_shopify_rest_resource(session, resource_path, params=None):
    query = f"?{urlencode(params)}" if params else ""
    return await async_shopify_fetch(session, f"{resource_path}{query}")

async def fetch_shopify_paginated_rest(session, resource_path, params=None, root_key=None, max_pages=10):
    collected = []
    since_id = None
    params = dict(params or {})
    for _ in range(max_pages):
        page_params = dict(params)
        if since_id:
            page_params["since_id"] = since_id
        payload = await fetch_shopify_rest_resource(session, resource_path, page_params)
        if not payload:
            break
        rows = payload.get(root_key) if root_key else None
        if rows is None:
            rows = payload.get(resource_path.split(".", 1)[0], [])
        rows = rows or []
        collected.extend(rows)
        if len(rows) < int(page_params.get("limit", 250)):
            break
        since_id = rows[-1].get("id")
        if not since_id:
            break
    return collected

def get_abandoned_created_at_min(days=30):
    return (datetime.now() - timedelta(days=days)).replace(microsecond=0).isoformat()

def as_dict(value):
    return value if isinstance(value, dict) else {}

def graphql_money_amount_and_currency(money_bag):
    money_bag = as_dict(money_bag)
    money = as_dict(money_bag.get("presentmentMoney")) or as_dict(money_bag.get("shopMoney"))
    return parse_money(money.get("amount"), 0), (money.get("currencyCode") or "PKR")

def graphql_checkout_address(address):
    address = as_dict(address)
    name = address.get("name") or " ".join(
        str(value).strip() for value in (address.get("firstName"), address.get("lastName")) if str(value or "").strip()
    )
    return {
        "name": name,
        "address1": address.get("address1") or "",
        "address2": address.get("address2") or "",
        "city": address.get("city") or "",
        "country": address.get("country") or "",
        "country_code": address.get("countryCodeV2") or address.get("countryCode") or "",
        "phone": address.get("phone") or "",
    }

def graphql_checkout_line_item(line_item):
    line_item = as_dict(line_item)
    unit_price, _ = graphql_money_amount_and_currency(
        line_item.get("discountedUnitPriceSet") or line_item.get("originalUnitPriceSet")
    )
    product = as_dict(line_item.get("product"))
    variant = as_dict(line_item.get("variant"))
    image = as_dict(line_item.get("image"))
    return {
        "id": line_item.get("id"),
        "title": line_item.get("title") or product.get("title") or "Product",
        "variant_title": line_item.get("variantTitle") or variant.get("title") or "",
        "quantity": line_item.get("quantity") or 0,
        "price": unit_price,
        "image_url": image.get("url") or image.get("src") or "",
        "product_id": product.get("legacyResourceId"),
        "variant_id": variant.get("legacyResourceId"),
    }

def graphql_abandoned_checkout_to_rest(node):
    node = as_dict(node)
    customer = as_dict(node.get("customer"))
    email = as_dict(customer.get("defaultEmailAddress")).get("emailAddress") or ""
    phone = as_dict(customer.get("defaultPhoneNumber")).get("phoneNumber") or ""
    default_address = graphql_checkout_address(customer.get("defaultAddress"))
    recent_orders = as_dict(customer.get("orders")).get("nodes") or []
    last_order = as_dict(recent_orders[0]) if recent_orders else {}
    total_price, currency = graphql_money_amount_and_currency(node.get("totalPriceSet"))
    subtotal_price, subtotal_currency = graphql_money_amount_and_currency(
        node.get("subtotalPriceSet") or node.get("totalLineItemsPriceSet")
    )
    return {
        "id": node.get("id"),
        "token": node.get("name") or node.get("id"),
        "cart_token": node.get("defaultCursor") or "",
        "created_at": node.get("createdAt") or "",
        "updated_at": node.get("updatedAt") or "",
        "completed_at": node.get("completedAt") or "",
        "abandoned_checkout_url": node.get("abandonedCheckoutUrl") or "",
        "email": email,
        "phone": phone,
        "customer": {
            "id": customer.get("legacyResourceId"),
            "first_name": customer.get("firstName") or "",
            "last_name": customer.get("lastName") or "",
            "email": email,
            "phone": phone,
            "number_of_orders": customer.get("numberOfOrders"),
            "last_order_at": last_order.get("createdAt") or "",
            "last_order_id": last_order.get("legacyResourceId"),
            "last_order_name": last_order.get("name") or "",
            "default_address": default_address,
        },
        "shipping_address": graphql_checkout_address(node.get("shippingAddress")),
        "billing_address": graphql_checkout_address(node.get("billingAddress")),
        "line_items": [
            graphql_checkout_line_item(item)
            for item in (as_dict(node.get("lineItems")).get("nodes") or [])
        ],
        "total_price": total_price,
        "subtotal_price": subtotal_price,
        "total_line_items_price": subtotal_price,
        "currency": currency or subtotal_currency or "PKR",
        "presentment_currency": currency or subtotal_currency or "PKR",
    }

def fetch_shopify_abandoned_checkouts_graphql(days=30):
    token = get_graphql_token()
    endpoint = get_graphql_endpoint()
    if not token or not endpoint:
        return []
    query_text = f"created_at:>={get_abandoned_created_at_min(days)}"
    query = """
    query AbandonedCheckouts($first: Int!, $after: String, $query: String) {
      abandonedCheckouts(first: $first, after: $after, query: $query, sortKey: CREATED_AT, reverse: true) {
        pageInfo { hasNextPage endCursor }
        nodes {
          id name defaultCursor abandonedCheckoutUrl completedAt createdAt updatedAt
          customer {
            legacyResourceId firstName lastName numberOfOrders
            defaultEmailAddress { emailAddress }
            defaultPhoneNumber { phoneNumber }
            defaultAddress { name address1 address2 city country countryCodeV2 phone }
            orders(first: 1, sortKey: CREATED_AT, reverse: true) {
              nodes { legacyResourceId name createdAt }
            }
          }
          shippingAddress { name address1 address2 city country countryCodeV2 phone }
          billingAddress { name address1 address2 city country countryCodeV2 phone }
          subtotalPriceSet { shopMoney { amount currencyCode } presentmentMoney { amount currencyCode } }
          totalLineItemsPriceSet { shopMoney { amount currencyCode } presentmentMoney { amount currencyCode } }
          totalPriceSet { shopMoney { amount currencyCode } presentmentMoney { amount currencyCode } }
          lineItems(first: 50) {
            nodes {
              id title variantTitle quantity image { url }
              discountedUnitPriceSet { shopMoney { amount currencyCode } presentmentMoney { amount currencyCode } }
              originalUnitPriceSet { shopMoney { amount currencyCode } presentmentMoney { amount currencyCode } }
              product { legacyResourceId title }
              variant { legacyResourceId title }
            }
          }
        }
      }
    }
    """
    headers = {"Content-Type": "application/json", "X-Shopify-Access-Token": token}
    rows, after = [], None
    for _ in range(10):
        response = requests.post(
            endpoint,
            json={"query": query, "variables": {"first": 100, "after": after, "query": query_text}},
            headers=headers,
            timeout=30,
        )
        response.raise_for_status()
        payload = response.json()
        errors = payload.get("errors") or []
        if errors:
            raise RuntimeError("; ".join(error.get("message", "Unknown Shopify GraphQL error") for error in errors))
        connection = as_dict(as_dict(payload.get("data")).get("abandonedCheckouts"))
        rows.extend(graphql_abandoned_checkout_to_rest(node) for node in (connection.get("nodes") or []))
        page_info = as_dict(connection.get("pageInfo"))
        if not page_info.get("hasNextPage"):
            break
        after = page_info.get("endCursor")
        if not after:
            break
    return rows

def get_checkout_image_url(line_item):
    image = line_item.get("image_url") or line_item.get("image") or ""
    if isinstance(image, dict):
        return image.get("src") or image.get("url") or ""
    return image or ""

def get_checkout_shipping_total(checkout):
    shipping_lines = checkout.get("shipping_lines") or []
    if isinstance(shipping_lines, dict):
        shipping_lines = [shipping_lines]
    shipping_total = sum(parse_money(as_dict(line).get("price"), 0) for line in shipping_lines)
    if shipping_total:
        return round(shipping_total, 2)

    for key in ("shipping_price", "shipping_rate"):
        value = checkout.get(key)
        if isinstance(value, dict):
            candidate = parse_money(value.get("price"), 0)
        else:
            candidate = parse_money(value, 0)
        if candidate:
            return candidate

    total = parse_money(checkout.get("total_price"), 0)
    subtotal = parse_money(checkout.get("subtotal_price"), 0)
    if total > subtotal:
        return round(total - subtotal, 2)
    return 0.0

async def get_checkout_line_item_image(session, line_item, product_cache):
    image_src = get_checkout_image_url(line_item)
    if image_src:
        return image_src

    product_id = line_item.get("product_id")
    variant_id = line_item.get("variant_id")
    if not product_id:
        return ""

    product_id_key = str(product_id)
    if product_id_key not in product_cache:
        product_cache[product_id_key] = None
        try:
            product_data = await async_shopify_fetch(session, f"products/{product_id}.json")
            product_cache[product_id_key] = as_dict(product_data.get("product") if product_data else {})
        except Exception as error:
            print(f"Could not fetch product image for abandoned checkout item {product_id}: {error}")

    product = as_dict(product_cache.get(product_id_key))
    if not product:
        return ""

    if variant_id:
        for variant in product.get("variants", []) or []:
            variant = as_dict(variant)
            if str(variant.get("id")) == str(variant_id) and variant.get("image_id"):
                for image in product.get("images", []) or []:
                    image = as_dict(image)
                    if str(image.get("id")) == str(variant.get("image_id")):
                        return image.get("src") or ""

    return as_dict(product.get("image")).get("src") or ""

async def preload_checkout_products(session, checkouts, product_cache):
    product_ids = {
        str(item.get("product_id"))
        for checkout in checkouts
        for item in ((checkout.get("line_items") or []) if isinstance(checkout.get("line_items") or [], list) else [])
        if item.get("product_id") and not get_checkout_image_url(item)
    }

    async def load(product_id):
        try:
            product_data = await async_shopify_fetch(session, f"products/{product_id}.json")
            product_cache[product_id] = as_dict(product_data.get("product") if product_data else {})
        except Exception as error:
            product_cache[product_id] = {}
            print(f"Could not preload abandoned checkout product {product_id}: {error}")

    await asyncio.gather(*(load(product_id) for product_id in product_ids))

def build_abandoned_whatsapp_url(phone, customer_name):
    phone = "".join(ch for ch in str(phone or "") if ch.isdigit())
    if not phone:
        return ""
    text = f"Hello {customer_name or ''}, you left items in your cart. Would you like help completing your order?"
    return f"https://wa.me/{phone}?{urlencode({'text': text})}"

def load_abandoned_viewed_tokens():
    try:
        return set(json.loads(get_app_setting(ABANDONED_VIEWED_SETTING_KEY, "[]")) or [])
    except (TypeError, ValueError, json.JSONDecodeError):
        return set()

def save_abandoned_viewed_tokens(tokens):
    cleaned = sorted({str(token) for token in tokens if token})
    return set_app_setting(ABANDONED_VIEWED_SETTING_KEY, json.dumps(cleaned))

def relative_time_label(value):
    created = parse_date_for_sort(value)
    now = datetime.now(created.tzinfo) if created.tzinfo else datetime.now()
    seconds = max(int((now - created).total_seconds()), 0)
    if seconds < 60:
        return "Just now"
    if seconds < 3600:
        minutes = seconds // 60
        return f"{minutes} minute{'s' if minutes != 1 else ''} ago"
    if seconds < 86400:
        hours = seconds // 3600
        return f"{hours} hour{'s' if hours != 1 else ''} ago"
    days = seconds // 86400
    return f"{days} day{'s' if days != 1 else ''} ago"

async def fetch_shopify_abandoned_checkouts(days=30):
    if days == 30 and abandoned_checkout_cache["rows"] is not None and abandoned_checkout_cache["expires_at"] > time.monotonic():
        return abandoned_checkout_cache["rows"]
    try:
        rows = fetch_shopify_abandoned_checkouts_graphql(days)
        if rows:
            if days == 30:
                abandoned_checkout_cache["rows"] = rows
                abandoned_checkout_cache["expires_at"] = time.monotonic() + 5 * 60
            return rows
    except Exception as error:
        print(f"Could not fetch abandoned checkouts through Shopify GraphQL: {error}")
    created_at_min = get_abandoned_created_at_min(days)
    seen = {}
    async with aiohttp.ClientSession() as session:
        for status in ("open", "closed"):
            rows = await fetch_shopify_paginated_rest(
                session,
                "checkouts.json",
                {
                    "limit": 250,
                    "created_at_min": created_at_min,
                    "status": status,
                },
                "checkouts",
            )
            for row in rows:
                row = as_dict(row)
                seen[str(row.get("id") or row.get("token") or row.get("cart_token"))] = row
    rows = list(seen.values())
    if days == 30:
        abandoned_checkout_cache["rows"] = rows
        abandoned_checkout_cache["expires_at"] = time.monotonic() + 5 * 60
    return rows

async def fetch_recent_shopify_orders_for_recovery(days=30):
    async with aiohttp.ClientSession() as session:
        return await fetch_shopify_paginated_rest(
            session,
            "orders.json",
            {
                "limit": 250,
                "status": "any",
                "created_at_min": get_abandoned_created_at_min(days),
                "fields": "id,name,created_at,email,phone,total_price,customer,checkout_token,cart_token",
            },
            "orders",
        )

def build_order_recovery_indexes(orders):
    by_checkout_token = {}
    by_cart_token = {}
    by_email = {}
    by_phone = {}

    for order in orders or []:
        customer = order.get("customer") or {}
        checkout_token = normalize_customer_lookup_value(order.get("checkout_token"))
        cart_token = normalize_customer_lookup_value(order.get("cart_token"))
        email = normalize_customer_lookup_value(order.get("email") or customer.get("email"))
        phone = normalize_customer_phone(order.get("phone") or customer.get("phone"))
        if checkout_token:
            by_checkout_token.setdefault(checkout_token, []).append(order)
        if cart_token:
            by_cart_token.setdefault(cart_token, []).append(order)
        if email:
            by_email.setdefault(email, []).append(order)
        if phone:
            by_phone.setdefault(phone, []).append(order)

    return {
        "checkout_token": by_checkout_token,
        "cart_token": by_cart_token,
        "email": by_email,
        "phone": by_phone,
    }

def find_recovered_order(checkout, indexes):
    checkout_created_at = parse_date_timestamp(checkout.get("created_at"))
    customer = checkout.get("customer") or {}
    token = normalize_customer_lookup_value(checkout.get("token"))
    cart_token = normalize_customer_lookup_value(checkout.get("cart_token"))
    email = normalize_customer_lookup_value(checkout.get("email") or customer.get("email"))
    phone = normalize_customer_phone(checkout.get("phone") or customer.get("phone"))
    candidates = []

    for key, index in (
        (token, indexes.get("checkout_token", {})),
        (cart_token, indexes.get("cart_token", {})),
        (email, indexes.get("email", {})),
        (phone, indexes.get("phone", {})),
    ):
        if key:
            candidates.extend(index.get(key, []))

    unique_candidates = {str(order.get("id")): order for order in candidates if order.get("id")}.values()
    dated_candidates = [
        order for order in unique_candidates
        if parse_date_timestamp(order.get("created_at")) >= checkout_created_at
    ]
    if not dated_candidates:
        return None
    return sorted(dated_candidates, key=lambda order: parse_date_timestamp(order.get("created_at")))[0]

def build_abandoned_checkout_customer_counts(recovery_orders):
    counts = {}
    for order in recovery_orders or []:
        customer = order.get("customer") or {}
        customer_id = str(customer.get("id") or "").strip()
        email = normalize_customer_lookup_value(order.get("email") or customer.get("email"))
        phone = normalize_customer_phone(order.get("phone") or customer.get("phone"))
        for key in (f"id:{customer_id}" if customer_id else "", f"email:{email}" if email else "", f"phone:{phone}" if phone else ""):
            if key:
                counts[key] = counts.get(key, 0) + 1
    return counts

def get_checkout_customer_total_orders(checkout, fallback_counts):
    customer = checkout.get("customer") or {}
    for field in ("orders_count", "order_count", "number_of_orders"):
        if customer.get(field) is not None:
            try:
                return int(customer.get(field) or 0)
            except (TypeError, ValueError):
                pass

    customer_id = str(customer.get("id") or "").strip()
    email = normalize_customer_lookup_value(checkout.get("email") or customer.get("email"))
    phone = normalize_customer_phone(checkout.get("phone") or customer.get("phone"))
    for key in (f"id:{customer_id}" if customer_id else "", f"email:{email}" if email else "", f"phone:{phone}" if phone else ""):
        if key and key in fallback_counts:
            return fallback_counts[key]
    return 0

def shopify_order_admin_link(order_id):
    if not order_id:
        return ""
    return f"https://admin.shopify.com/store/{shopify_admin_store_slug()}/orders/{order_id}"

def shopify_customer_orders_admin_link(customer_id):
    customer_id = str(customer_id or "").strip()
    if not customer_id:
        return ""
    query = quote(f'customer_id:"{customer_id}"', safe="")
    return f"https://admin.shopify.com/store/{shopify_admin_store_slug()}/orders?query={query}"

async def build_abandoned_checkouts_data(days=30):
    checkouts, recovery_orders = await asyncio.gather(
        fetch_shopify_abandoned_checkouts(days),
        fetch_recent_shopify_orders_for_recovery(max(days, 30)),
    )
    recovery_indexes = build_order_recovery_indexes(recovery_orders)
    fallback_counts = build_abandoned_checkout_customer_counts(recovery_orders)
    viewed_tokens = load_abandoned_viewed_tokens()
    today = datetime.now().date()
    rows = []
    product_cache = {}

    async with aiohttp.ClientSession() as session:
        await preload_checkout_products(session, checkouts, product_cache)
        for checkout in checkouts:
            checkout = as_dict(checkout)
            customer = as_dict(checkout.get("customer"))
            shipping = as_dict(checkout.get("shipping_address"))
            billing = as_dict(checkout.get("billing_address"))
            recovered_order = find_recovered_order(checkout, recovery_indexes)
            completed_at = checkout.get("completed_at")
            is_recovered = bool(completed_at or recovered_order)
            customer_name = (
                shipping.get("name")
                or billing.get("name")
                or " ".join(part for part in [customer.get("first_name"), customer.get("last_name")] if part)
                or checkout.get("email")
                or checkout.get("phone")
                or "No customer"
            )
            checkout_line_items = checkout.get("line_items", []) or []
            if isinstance(checkout_line_items, dict):
                checkout_line_items = [checkout_line_items]
            items = []
            for line_item in checkout_line_items:
                line_item = as_dict(line_item)
                quantity = parse_int(line_item.get("quantity"), 0)
                unit_price = parse_money(line_item.get("price", 0))
                title = line_item.get("title") or line_item.get("name") or "Product"
                variant_title = line_item.get("variant_title") or ""
                items.append(
                    {
                        "title": f"{title} - {variant_title}" if variant_title and variant_title != "Default Title" else title,
                        "quantity": quantity,
                        "unit_price": unit_price,
                        "line_total": round(unit_price * quantity, 2),
                        "image": await get_checkout_line_item_image(session, line_item, product_cache),
                    }
                )

            created_at = checkout.get("created_at", "")
            country = shipping.get("country") or billing.get("country") or ""
            country_code = normalize_country_code(shipping.get("country_code") or billing.get("country_code") or checkout.get("buyer_accepts_sms_marketing_country") or infer_country_code(country))
            raw_phone = first_present(get_customer_phone_candidates(checkout, shipping, billing, customer))
            customer_phone = format_customer_phone(raw_phone, country_code)
            currency = checkout.get("presentment_currency") or checkout.get("currency") or "PKR"
            total_price = parse_money(checkout.get("total_price", 0))
            subtotal_price = parse_money(checkout.get("subtotal_price", checkout.get("total_line_items_price", total_price)))
            shipping_total = get_checkout_shipping_total(checkout)
            for item in items:
                item["display_line_total"] = format_currency_amount(item.get("line_total"), currency)
                item["display_unit_price"] = format_currency_amount(item.get("unit_price"), currency)
            rows.append(
                {
                    "id": checkout.get("id"),
                    "token": checkout.get("token") or checkout.get("cart_token") or checkout.get("id"),
                    "created_at": created_at,
                    "customer_name": customer_name,
                    "customer_email": checkout.get("email") or customer.get("email") or "",
                    "customer_phone": customer_phone,
                    "customer_city": shipping.get("city") or billing.get("city") or "",
                    "customer_country": country,
                    "customer_country_code": country_code,
                    "customer_address": " ".join(part for part in [shipping.get("address1") or billing.get("address1") or "", shipping.get("address2") or billing.get("address2") or ""] if part),
                    "customer_orders_count": get_checkout_customer_total_orders(checkout, fallback_counts),
                    "customer_orders_link": shopify_customer_orders_admin_link(customer.get("id")),
                    "customer_last_order_at": customer.get("last_order_at") or "",
                    "customer_last_order_date": str(customer.get("last_order_at") or "")[:10],
                    "customer_last_order_age": relative_time_label(customer.get("last_order_at")) if customer.get("last_order_at") else "",
                    "total_price": total_price,
                    "subtotal_price": subtotal_price,
                    "shipping_charges": shipping_total,
                    "currency": currency,
                    "display_total": format_currency_amount(total_price, currency),
                    "display_subtotal": format_currency_amount(subtotal_price, currency),
                    "display_shipping": format_currency_amount(shipping_total, currency),
                    "viewed": str(checkout.get("token") or checkout.get("cart_token") or checkout.get("id")) in viewed_tokens,
                    "abandoned_checkout_url": checkout.get("abandoned_checkout_url") or "",
                    "recovered": is_recovered,
                    "recovered_order_name": (recovered_order or {}).get("name", ""),
                    "recovered_order_link": shopify_order_admin_link((recovered_order or {}).get("id")),
                    "completed_at": completed_at or (recovered_order or {}).get("created_at", ""),
                    "items": items,
                    "created_date": str(created_at or "")[:10],
                    "relative_age": relative_time_label(checkout.get("updated_at") or created_at),
                    "whatsapp_url": build_abandoned_whatsapp_url(customer_phone, customer_name),
                    "is_today": parse_date_for_sort(created_at).date() == today,
                }
            )

    rows = sorted(rows, key=lambda row: parse_date_timestamp(row.get("created_at")), reverse=True)
    summary = {
        "last_30_days": len(rows),
        "today": sum(1 for row in rows if row.get("is_today")),
        "recovered": sum(1 for row in rows if row.get("recovered")),
        "open": sum(1 for row in rows if not row.get("recovered")),
        "viewed": sum(1 for row in rows if row.get("viewed")),
        "not_viewed": sum(1 for row in rows if not row.get("viewed")),
        "value": round(sum(parse_money(row.get("total_price", 0)) for row in rows), 2),
    }
    return rows, summary

async def build_abandoned_checkouts_summary(days=30):
    checkouts = await fetch_shopify_abandoned_checkouts(days)
    viewed_tokens = load_abandoned_viewed_tokens()
    today = datetime.now().date()
    unviewed = [
        checkout for checkout in checkouts
        if str(checkout.get("token") or checkout.get("cart_token") or checkout.get("id")) not in viewed_tokens
    ]
    newest_unviewed = max(unviewed, key=lambda row: parse_date_timestamp(row.get("updated_at") or row.get("created_at")), default=None)
    return {
        "last_30_days": len(checkouts),
        "today": sum(1 for checkout in checkouts if parse_date_for_sort(checkout.get("created_at")).date() == today),
        "recovered": sum(1 for checkout in checkouts if checkout.get("completed_at")),
        "open": sum(1 for checkout in checkouts if not checkout.get("completed_at")),
        "viewed": len(checkouts) - len(unviewed),
        "not_viewed": len(unviewed),
        "newest_unviewed_age": relative_time_label(newest_unviewed.get("updated_at") or newest_unviewed.get("created_at")) if newest_unviewed else "",
        "value": round(sum(parse_money(checkout.get("total_price", 0)) for checkout in checkouts), 2),
    }

def get_abandoned_summary_safe():
    try:
        return asyncio.run(build_abandoned_checkouts_summary())
    except Exception as error:
        print(f"Could not fetch abandoned checkouts: {error}")
        return {"last_30_days": 0, "today": 0, "recovered": 0, "open": 0, "viewed": 0, "not_viewed": 0, "value": 0.0, "error": str(error)}

@abandoned_bp.route("/abandoned")
def abandoned_orders():
    try:
        abandoned_checkouts, summary = asyncio.run(build_abandoned_checkouts_data())
        error = None
    except Exception as fetch_error:
        print(f"Could not build abandoned checkouts page: {fetch_error}")
        abandoned_checkouts = []
        summary = {"last_30_days": 0, "today": 0, "recovered": 0, "open": 0, "viewed": 0, "not_viewed": 0, "value": 0.0}
        error = str(fetch_error)
    return render_template("abandoned.html", abandoned_checkouts=abandoned_checkouts, summary=summary, error=error)

@abandoned_bp.route("/abandoned/mark-viewed", methods=["POST"])
def mark_abandoned_viewed():
    data = request.get_json(silent=True) or {}
    token = str(data.get("token") or "").strip()
    if not token:
        return jsonify({"success": False, "error": "Missing checkout token"}), 400
    viewed_tokens = load_abandoned_viewed_tokens()
    viewed_tokens.add(token)
    saved = save_abandoned_viewed_tokens(viewed_tokens)
    return jsonify({"success": saved, "token": token, "viewed_count": len(viewed_tokens)})
