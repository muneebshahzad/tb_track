import unittest

from digidokaan import is_digidokaan_shipment


class DigiDokaanIdentificationTests(unittest.TestCase):
    def test_identifies_trax_cn(self):
        self.assertTrue(is_digidokaan_shipment("22322660078220"))

    def test_identifies_shopify_company(self):
        self.assertTrue(is_digidokaan_shipment("173019564522", "DigiDokaan"))

    def test_does_not_steal_leopards_cn(self):
        self.assertFalse(is_digidokaan_shipment("LE7545162317", "Leopards Courier"))

    def test_digidokaan_booked_leopards_cn_uses_aggregator_search(self):
        self.assertTrue(is_digidokaan_shipment("LE7550910427", "DigiDokaan"))

    def test_does_not_treat_arbitrary_number_as_digidokaan(self):
        self.assertFalse(is_digidokaan_shipment("123456789"))


if __name__ == "__main__":
    unittest.main()
