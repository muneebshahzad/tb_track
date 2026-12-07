import ast
from datetime import datetime, timedelta
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

SOURCE = ast.parse(Path("abandoned.py").read_text())
FUNCTION_NAMES = {
    "parse_money", "as_dict", "get_abandoned_created_at_min",
    "graphql_money_amount_and_currency", "graphql_checkout_address",
    "graphql_checkout_line_item", "graphql_abandoned_checkout_to_rest",
    "fetch_shopify_abandoned_checkouts_graphql",
}
FUNCTIONS = [
    node for node in SOURCE.body
    if isinstance(node, ast.FunctionDef) and node.name in FUNCTION_NAMES
]


def build_namespace(requests=Mock(), token="token", endpoint="https://shop.test/graphql.json"):
    namespace = {
        "datetime": datetime, "timedelta": timedelta, "requests": requests,
        "get_graphql_token": lambda: token, "get_graphql_endpoint": lambda: endpoint,
    }
    exec(compile(ast.Module(body=FUNCTIONS, type_ignores=[]), "abandoned.py", "exec"), namespace)
    return namespace


class AbandonedCheckoutTests(unittest.TestCase):
    def test_maps_checkout_customer_money_and_items(self):
        checkout = build_namespace()["graphql_abandoned_checkout_to_rest"]({
            "id": "gid://shopify/AbandonedCheckout/1",
            "name": "#123",
            "customer": {
                "legacyResourceId": "99",
                "firstName": "Ayesha",
                "lastName": "Khan",
                "defaultEmailAddress": {"emailAddress": "ayesha@example.com"},
                "defaultPhoneNumber": {"phoneNumber": "+923001234567"},
                "orders": {"nodes": [{"legacyResourceId": "88", "name": "#1001", "createdAt": "2026-12-01T12:00:00Z"}]},
            },
            "shippingAddress": {"name": "Ayesha Khan", "city": "Lahore", "countryCodeV2": "PK"},
            "totalPriceSet": {"presentmentMoney": {"amount": "4648.00", "currencyCode": "PKR"}},
            "lineItems": {"nodes": [{
                "id": "line-1", "title": "Bean Bag", "variantTitle": "Tan", "quantity": 1,
                "image": {"url": "https://cdn.example/item.jpg"},
                "discountedUnitPriceSet": {"presentmentMoney": {"amount": "4499.00", "currencyCode": "PKR"}},
                "product": {"legacyResourceId": "11"}, "variant": {"legacyResourceId": "22"},
            }]},
        })
        self.assertEqual(checkout["customer"]["first_name"], "Ayesha")
        self.assertEqual(checkout["customer"]["last_order_id"], "88")
        self.assertEqual(checkout["phone"], "+923001234567")
        self.assertEqual(checkout["total_price"], 4648.0)
        self.assertEqual(checkout["line_items"][0]["image_url"], "https://cdn.example/item.jpg")

    def test_graphql_pagination(self):
        post = Mock()
        first = Mock()
        first.raise_for_status.return_value = None
        first.json.return_value = {"data": {"abandonedCheckouts": {
            "nodes": [{"id": "one", "name": "#1"}],
            "pageInfo": {"hasNextPage": True, "endCursor": "cursor-1"},
        }}}
        second = Mock()
        second.raise_for_status.return_value = None
        second.json.return_value = {"data": {"abandonedCheckouts": {
            "nodes": [{"id": "two", "name": "#2"}],
            "pageInfo": {"hasNextPage": False, "endCursor": None},
        }}}
        post.side_effect = [first, second]
        rows = build_namespace(Mock(post=post))["fetch_shopify_abandoned_checkouts_graphql"](7)
        self.assertEqual([row["token"] for row in rows], ["#1", "#2"])
        self.assertEqual(post.call_args_list[1].kwargs["json"]["variables"]["after"], "cursor-1")

    def test_tickbags_links_and_recovery_controls_are_present(self):
        template = Path("templates/abandoned.html").read_text()
        self.assertIn("TickBags – Abandoned Orders", template)
        self.assertIn('href="{{ checkout.customer_orders_link }}"', template)
        self.assertIn("Last order {{ checkout.customer_last_order_age }}", template)
        self.assertIn("checkout.whatsapp_url", template)
        self.assertIn("/abandoned/mark-viewed", template)


if __name__ == "__main__":
    unittest.main()
