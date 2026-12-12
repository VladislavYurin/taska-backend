"""TAS-593. Reject a different REST problem even when the status code matches."""
import json
import unittest

import e2e as e
from issue_acl_e2e import require_lifetime_quota


class IssueQuotaContractTest(unittest.TestCase):
    @staticmethod
    def response(status=422, media='application/problem+json; charset=UTF-8', **overrides):
        problem = {'code': 'QUOTA_EXCEEDED',
                   'details': {'code': 'QUOTA_EXCEEDED', 'quotaKind': 'TASK_LIFETIME'},
                   'quota': {'kind': 'TASK_LIFETIME', 'limit': 50, 'used': 50}}
        problem.update(overrides)
        return e.Response(status, {'content-type': media}, json.dumps(problem).encode())

    def test_exact_refusal(self):
        require_lifetime_quota(self.response())

    def test_rejects_legacy_status_wrong_problem_and_inaccurate_counters(self):
        for changes in ({'status': 400}, {'status': 403}, {'media': 'application/json'},
                        {'media': 'application/problem+json-wrong'}, {'code': 'READ_ONLY'},
                        {'details': None}, {'details': {'code': 'QUOTA_EXCEEDED', 'quotaKind': 'STORAGE_BYTES'}},
                        {'quota': None}, {'quota': {'kind': 'TASK_LIFETIME', 'limit': 50, 'used': 49}},
                        {'quota': {'kind': 'TASK_LIFETIME', 'limit': 51, 'used': 50}}):
            with self.subTest(changes=changes), self.assertRaises(e.Failure):
                require_lifetime_quota(self.response(**changes))


if __name__ == '__main__':
    unittest.main()
