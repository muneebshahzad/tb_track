import ast
import datetime as dt
from pathlib import Path
import unittest


SOURCE = ast.parse(Path('main.py').read_text())
FUNCTION = next(
    node for node in SOURCE.body
    if isinstance(node, ast.FunctionDef) and node.name == 'format_exhibition_invoice_time'
)
NAMESPACE = {
    'dt': dt,
    'KARACHI_TZ': dt.timezone(dt.timedelta(hours=5)),
}
exec(compile(ast.Module(body=[FUNCTION], type_ignores=[]), 'main.py', 'exec'), NAMESPACE)
format_invoice_time = NAMESPACE['format_exhibition_invoice_time']


class ExhibitionInvoiceTimezoneTests(unittest.TestCase):
    def test_converts_utc_database_time_to_pkt(self):
        created_at = dt.datetime(2026, 12, 11, 6, 42, tzinfo=dt.timezone.utc)
        self.assertEqual(format_invoice_time(created_at), '11 Dec 2026 11:42 AM PKT')

    def test_treats_naive_server_timestamp_as_utc(self):
        self.assertEqual(
            format_invoice_time('2026-12-11T06:42:00'),
            '11 Dec 2026 11:42 AM PKT',
        )


if __name__ == '__main__':
    unittest.main()
