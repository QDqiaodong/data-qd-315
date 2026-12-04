import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import exercise, serve
from reservations import Pool, acquire, handler


class ReservationTests(unittest.TestCase):
    def test_rejection_compensates_in_reverse_order_and_frees_real_capacity(self):
        with TemporaryDirectory() as temp:
            failed, ready, holds = exercise(Path(temp))
            self.assertEqual(failed.state, 'compensated')
            self.assertEqual(failed.actions, (('compute', 'reserve', 204), ('network', 'reserve', 204),
                                              ('storage', 'reserve', 409), ('network', 'release', 204),
                                              ('compute', 'release', 204)))
            self.assertEqual(ready.state, 'committed')
            self.assertEqual(holds, (('job-b',),) * 3)

    def test_unknown_response_does_not_claim_rollback_or_release_confirmed_hold(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            first, second = Pool(root / 'a.db', 1), Pool(root / 'b.db', 1)

            class LostReply(handler(second)):
                def _reply(self, status):
                    self.close_connection = True

            with serve(handler(first)) as a, serve(LostReply) as b:
                result = acquire('job', [('a', a), ('b', b)])
            self.assertEqual(result.state, 'unknown')
            self.assertEqual(result.actions[-1], ('b', 'reserve', None))
            self.assertEqual(first.tickets(), ('job',))
            self.assertEqual(second.tickets(), ('job',))
