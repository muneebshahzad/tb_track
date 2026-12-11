from pathlib import Path
import unittest


class ExhibitionCityTests(unittest.TestCase):
    def test_city_is_persisted_validated_and_sent_to_shopify(self):
        db_source = Path('db.py').read_text()
        main_source = Path('main.py').read_text()
        form = Path('templates/exhibition.html').read_text()

        self.assertIn("delivery_city TEXT NOT NULL DEFAULT ''", db_source)
        self.assertIn('delivery_city: str = ""', db_source)
        self.assertIn("Delivery city is required for home delivery.", main_source)
        self.assertIn("if trailing_part.lower() in known_cities:", main_source)
        self.assertIn("'city': order.get('delivery_city')", main_source)
        self.assertNotIn("'city': 'Pakistan'", main_source)
        self.assertIn('id="deliveryCity"', form)
        self.assertNotIn('id="deliveryCityWrap" style="display:none;"', form)
        self.assertIn("delivery_city: document.getElementById('deliveryCity').value.trim()", form)
        self.assertIn("document.getElementById('deliveryCity').value = order.delivery_city || ''", form)


if __name__ == '__main__':
    unittest.main()
