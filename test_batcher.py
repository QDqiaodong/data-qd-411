import unittest
from demo import connection, main, running


class BatchTests(unittest.TestCase):
    def test_resize_on_live_connection(self):
        main()

    def test_flush_resets_generation_and_empty_flush(self):
        with running() as address, connection(address) as send:
            send('offer', sample=7)
            send('resize', expected=0, size=1)
            self.assertEqual(send('flush')['completed']['generation'], 0)
            self.assertIsNone(send('flush')['completed'])
            self.assertEqual(send('offer', sample=8)['completed']['generation'], 1)

    def test_partial_batches_are_independent(self):
        with running() as address, connection(address) as a, connection(address) as b:
            a('offer', sample=3)
            b('resize', expected=0, size=1)
            self.assertEqual(b('offer', sample=2)['completed']['samples'], [2])
            self.assertEqual(a('offer', sample=4)['pending'], 2)
            self.assertEqual(a('flush')['completed']['samples'], [3, 4])
