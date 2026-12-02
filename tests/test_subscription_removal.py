import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import subscription_manager as sm  # noqa: E402
from test_active_domains_api import (  # noqa: E402
    BASE_ENV,
    CALLBACK_HOST,
    CLOUD_ID,
    FOREIGN_CALLBACK_HOST,
    make_config,
    make_selection,
    make_subscription,
)


def own_subscriptions(domains):
    return [make_subscription(f"id-{domain}", domain, sm.SubscriptionModel.MESSAGE) for domain in domains]


def domains(count, prefix="Domain"):
    return [f"{prefix}{index:03d}" for index in range(count)]


class OwnershipTest(unittest.TestCase):

    def test_own_subscriptions_of_live_and_editable_cloud_id(self):
        live = make_subscription("1", "DomainA", sm.SubscriptionModel.MESSAGE)
        editable = make_subscription("2", "DomainA", sm.SubscriptionModel.MESSAGE_SESSION, cloud_id="CLOUD*")
        encoded_editable = make_subscription("3", "DomainA", sm.SubscriptionModel.MESSAGE, cloud_id="CLOUD%2A")

        for subscription in (live, editable, encoded_editable):
            with self.subTest(post_url=subscription.post_url):
                self.assertTrue(sm.is_own_subscription(subscription, make_config()))
                self.assertTrue(sm.is_own_subscription(subscription, make_config("CLOUD*")))

    def test_other_subscriptions_on_the_same_callback_host_are_not_own(self):
        other_cloud = make_subscription("1", "DomainA", sm.SubscriptionModel.MESSAGE, cloud_id="OTHER")
        prefixed_cloud = make_subscription("2", "DomainA", sm.SubscriptionModel.MESSAGE, cloud_id="CLOUD_X")
        foreign_host = make_subscription("3", "DomainA", sm.SubscriptionModel.MESSAGE, host=FOREIGN_CALLBACK_HOST)
        other_model = make_subscription("4", "DomainA", sm.SubscriptionModel.MESSAGE)
        other_model.model = sm.SubscriptionModel.OTHER
        domain_path = make_subscription("5", "DomainA", sm.SubscriptionModel.MESSAGE)
        domain_path.post_url = f"{CALLBACK_HOST}/netsapiens/callbacks/{CLOUD_ID}/domain/DomainA/message?password=x"

        for subscription in (other_cloud, prefixed_cloud, foreign_host, other_model, domain_path):
            with self.subTest(subscription=subscription.id):
                self.assertFalse(sm.is_own_subscription(subscription, make_config()))

    def test_review_and_report_ignore_subscriptions_of_other_cloud_ids(self):
        other_cloud = make_subscription("other", "DomainB", sm.SubscriptionModel.MESSAGE, cloud_id="OTHER")
        other_cloud_unknown_domain = make_subscription("gone", "DomainGone", sm.SubscriptionModel.MESSAGE, cloud_id="OTHER")
        domain_infos = [sm.DomainInfo("DomainA", "ResellerA"), sm.DomainInfo("DomainB", "ResellerB")]
        selection = make_selection(active=["DomainA"], available=["DomainA", "DomainB"])

        review = sm.review_subscriptions([other_cloud, other_cloud_unknown_domain], domain_infos, make_config(), selection)
        report = sm.build_status_report(
            [other_cloud, other_cloud_unknown_domain], domain_infos, make_config(), selection, "2026-01-01T00:00:00Z"
        ).to_dict()

        self.assertEqual(review.subscriptions_in_inactive_domains, [])
        self.assertEqual(review.subscriptions_in_unknown_domains, [])
        self.assertEqual(review.subscriptions_with_outdated_post_url, [])
        self.assertEqual(report["orphaned_subscriptions"], [])
        reported = {domain["domain"]: domain for domain in report["domains"]}
        self.assertIsNone(reported["DomainB"]["subscriptions"]["message"])

    def test_fetch_subscriptions_keeps_only_own_subscriptions(self):
        own = make_subscription("own", "DomainA", sm.SubscriptionModel.MESSAGE)
        other_cloud = make_subscription("other", "DomainA", sm.SubscriptionModel.MESSAGE, cloud_id="OTHER")
        with mock.patch.object(sm, "fetch_paginated", return_value=[own, other_cloud]):
            self.assertEqual([s.id for s in sm.fetch_subscriptions(mock.Mock(), owned_by=make_config())], ["own"])
            self.assertEqual([s.id for s in sm.fetch_subscriptions(mock.Mock())], ["own", "other"])


class RemovalDecisionTest(unittest.TestCase):

    def decide(self, managed_count, removed_count, allow_mass_removal=False):
        managed = domains(managed_count)
        active = managed[removed_count:]
        selection = make_selection(active=active, available=managed)
        return sm.evaluate_subscription_removal(own_subscriptions(managed), selection, allow_mass_removal)

    def test_limits(self):
        cases = [
            (3, 1, True),
            (5, 2, True),
            (4, 3, False),
            (100, 11, False),
            (100, 10, True),
            (12, 3, False),
            (15, 3, True),
            (20, 0, True),
        ]
        for managed_count, removed_count, allowed in cases:
            with self.subTest(managed=managed_count, removed=removed_count):
                decision = self.decide(managed_count, removed_count)

                self.assertEqual(decision.allowed, allowed)
                self.assertEqual(len(decision.domains_to_remove), removed_count)
                self.assertEqual(decision.managed_domains_count, managed_count)

    def test_empty_active_domains_block_removal_of_own_subscriptions(self):
        selection = make_selection(active=[], available=["DomainA"])

        decision = sm.evaluate_subscription_removal(own_subscriptions(["DomainA"]), selection, False)

        self.assertFalse(decision.allowed)
        self.assertEqual(decision.blocked_reason, "Messaging returned no active domains")

    def test_empty_active_domains_without_own_subscriptions_are_a_regular_run(self):
        selection = make_selection(active=[], available=["DomainA"])

        decision = sm.evaluate_subscription_removal([], selection, False)

        self.assertTrue(decision.allowed)
        self.assertIsNone(decision.blocked_reason)

    def test_domains_unknown_to_netsapiens_count_as_removed(self):
        managed = domains(11)
        selection = make_selection(active=managed, available=[])

        decision = sm.evaluate_subscription_removal(own_subscriptions(managed), selection, False)

        self.assertFalse(decision.allowed)
        self.assertEqual(decision.domains_to_remove, managed)

    def test_allow_mass_removal_overrides_the_block(self):
        decision = self.decide(4, 3, allow_mass_removal=True)

        self.assertTrue(decision.allowed)
        self.assertTrue(decision.overridden)

    def test_allow_mass_removal_does_not_mark_a_regular_removal_as_overridden(self):
        decision = self.decide(3, 1, allow_mass_removal=True)

        self.assertTrue(decision.allowed)
        self.assertFalse(decision.overridden)

    def test_decision_is_reported_to_the_callback_host(self):
        cases = [
            (self.decide(4, 3), "ERROR", "Subscription removal blocked"),
            (self.decide(4, 3, allow_mass_removal=True), "INFO", "confirmed with --allow-mass-removal"),
        ]
        for decision, level, fragment in cases:
            with self.subTest(level=level), mock.patch.object(sm, "send_script_log") as send:
                sm.report_subscription_removal_decision(mock.Mock(), decision)

                self.assertEqual(send.call_args.kwargs["level"], level)
                self.assertIn(fragment, send.call_args.kwargs["message"])
                self.assertIn("domainsToRemove count=3", send.call_args.kwargs["message"])
        with mock.patch.object(sm, "send_script_log") as send:
            sm.report_subscription_removal_decision(mock.Mock(), self.decide(3, 1))
        send.assert_not_called()


class MainFlowRemovalTest(unittest.TestCase):

    def setUp(self):
        env = mock.patch.dict(os.environ, BASE_ENV, clear=True)
        env.start()
        self.addCleanup(env.stop)
        self.managed = domains(12)
        self.patches = {}
        for name, kwargs in {
            "get_authenticated_api_client": {"return_value": sm.AuthResult(client=mock.Mock(), user_scope="Super User")},
            "get_domain_list": {"return_value": [sm.DomainInfo(domain, f"{domain}_reseller") for domain in self.managed + ["NewDomain"]]},
            "fetch_subscriptions": {"return_value": own_subscriptions(self.managed)},
            "fetch_failing_subscriptions": {"return_value": []},
            "delete_subscription": {"return_value": True},
            "update_subscription": {"return_value": True},
            "create_subscription": {"return_value": "new-id"},
            "send_status_report": {"return_value": True},
            "send_script_log": {"return_value": True},
            "mark_failing_subscription_deleted": {"return_value": True},
        }.items():
            patcher = mock.patch.object(sm, name, **kwargs)
            self.patches[name] = patcher.start()
            self.addCleanup(patcher.stop)

    def run_main(self, active, allow_mass_removal=False):
        active_domains = sm.ActiveDomains(active_domains=active, editable_domains=[])
        with mock.patch.object(sm, "fetch_active_domains", return_value=active_domains):
            sm.main(sm.ProcessingContext(), allow_mass_removal=allow_mass_removal)

    def error_messages(self):
        return [
            call.kwargs["message"] for call in self.patches["send_script_log"].call_args_list
            if call.kwargs.get("level") == "ERROR"
        ]

    def test_mass_removal_is_blocked_but_creates_continue(self):
        self.run_main(active=["NewDomain"])

        self.patches["delete_subscription"].assert_not_called()
        created = {call.args[2] for call in self.patches["create_subscription"].call_args_list}
        self.assertEqual(created, {"NewDomain"})
        self.patches["send_status_report"].assert_called_once()
        self.assertTrue(any("Subscription removal blocked" in message for message in self.error_messages()))

    def test_blocked_removal_keeps_failing_subscription_of_inactive_domain(self):
        self.patches["fetch_failing_subscriptions"].return_value = [sm.FailingSubscription(CLOUD_ID, "Domain000", "id-Domain000")]

        self.run_main(active=["NewDomain"])

        self.patches["delete_subscription"].assert_not_called()
        self.patches["mark_failing_subscription_deleted"].assert_not_called()

    def test_allow_mass_removal_removes_inactive_domains(self):
        self.run_main(active=["NewDomain"], allow_mass_removal=True)

        deleted = {call.args[1] for call in self.patches["delete_subscription"].call_args_list}
        self.assertEqual(deleted, {f"id-{domain}" for domain in self.managed})
        self.assertEqual(self.error_messages(), [])

    def test_small_removal_is_not_blocked(self):
        self.run_main(active=self.managed[1:])

        self.patches["delete_subscription"].assert_called_once_with(mock.ANY, "id-Domain000")
        self.assertEqual(self.error_messages(), [])

    def test_subscriptions_are_fetched_only_for_own_cloud_id(self):
        self.run_main(active=self.managed)

        owned_by = [call.kwargs.get("owned_by") for call in self.patches["fetch_subscriptions"].call_args_list]
        self.assertEqual(owned_by[:2], [sm.load_config_from_env()] * 2)


if __name__ == "__main__":
    unittest.main()
