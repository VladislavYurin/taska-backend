"""TAS-600. Письма компании через REST/mTLS и собственный SMTP."""

import trusted_rpc_e2e as t
from tenant_deletion_e2e import TenantDeletionLocal


class PrivateCompanyMailLocal(TenantDeletionLocal):
    def before_closure(self, actor, clients):
        tenant, _ = clients[1]
        member = self.seed_notification_recipient()
        project = self.seed_notification_project(tenant, actor, member)
        self.notification_fixture = {
            'tenant_b': tenant,
            'project_b': project,
            'recipient': member,
        }
        self.delivery_report = self.delivery_scenarios()

    def scenarios(self):
        report = super().scenarios()
        report.update(self.delivery_report)
        return report


if __name__ == '__main__':
    t.main(description=__doc__, scenario='private-company-mail', local_cls=PrivateCompanyMailLocal)
