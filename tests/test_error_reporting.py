import io
import json
import os
import sys
import unittest
import urllib.error
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import subscription_manager as sm  # noqa: E402
from test_active_domains_api import CALLBACK_PASSWORD, FakeResponse, make_callback_config  # noqa: E402

NS_HOST = "https://sipns.example.net"
OAUTH = sm.OAuthConfig(username="user@domain", password="ns-secret", client_id="client", client_secret="client-secret")


def http_error(code: int, body: str = "") -> urllib.error.HTTPError:
    return urllib.error.HTTPError(NS_HOST, code, "Unauthorized" if code == 401 else "Error", {}, io.BytesIO(body.encode("utf-8")))


class ApiClientErrorTest(unittest.TestCase):

    def request(self, outcome, secrets=()):
        client = sm.ApiClient(NS_HOST, secrets_to_mask=secrets)
        patch = {"side_effect": outcome} if isinstance(outcome, BaseException) else {"return_value": outcome}
        with mock.patch("urllib.request.urlopen", **patch), mock.patch("builtins.print"):
            result = client.get_with_status("/path")
        return client, result

    def test_cause_of_failed_request(self):
        cases = [
            (http_error(401, '{"error":"invalid_grant"}'), 'HTTP 401 Unauthorized, body: {"error":"invalid_grant"}'),
            (http_error(500), "HTTP 500 Error"),
            (urllib.error.URLError("Name or service not known"), "connection error: Name or service not known"),
            (TimeoutError("timed out"), "TimeoutError: timed out"),
            (ConnectionResetError("reset by peer"), "ConnectionResetError: reset by peer"),
        ]
        for outcome, expected in cases:
            with self.subTest(expected=expected):
                client, result = self.request(outcome)

                self.assertEqual(result, (False, None))
                self.assertEqual(client.last_error, expected)

    def test_cause_of_empty_or_invalid_successful_response(self):
        client, result = self.request(FakeResponse(""))
        self.assertEqual(result, (True, None))
        self.assertIn("empty response body", client.last_error)

        client, result = self.request(FakeResponse("not-json"))
        self.assertEqual(result, (True, None))
        self.assertIn("invalid JSON response", client.last_error)

        client, result = self.request(FakeResponse('{"ok": true}'))
        self.assertEqual(result, (True, {"ok": True}))
        self.assertIsNone(client.last_error)

    def test_long_body_is_shortened_and_secrets_are_masked(self):
        body = "secret: p@ss/word, encoded: p%40ss%2Fword " + "x" * 1000

        client, _ = self.request(http_error(400, body), secrets=("p@ss/word",))

        self.assertNotIn("p@ss/word", client.last_error)
        self.assertNotIn("p%40ss%2Fword", client.last_error)
        self.assertIn("****", client.last_error)
        self.assertLess(len(client.last_error), 600)


class OAuthTokenErrorTest(unittest.TestCase):

    def fetch(self, outcome):
        patch = {"side_effect": outcome} if isinstance(outcome, BaseException) else {"return_value": outcome}
        with mock.patch("urllib.request.urlopen", **patch) as urlopen, mock.patch("builtins.print"):
            with self.assertRaises(RuntimeError) as raised:
                sm._fetch_oauth_token(NS_HOST, OAUTH)
        return str(raised.exception), urlopen

    def test_message_carries_the_cause_without_credentials(self):
        message, urlopen = self.fetch(http_error(401, '{"error":"invalid_client","hint":"client-secret ns-secret"}'))

        self.assertIn(f"Failed to fetch OAuth token from {NS_HOST}: HTTP 401 Unauthorized", message)
        self.assertIn("invalid_client", message)
        self.assertNotIn("ns-secret", message)
        self.assertNotIn("client-secret", message)
        self.assertEqual(urlopen.call_args.kwargs["timeout"], 60.0)

    def test_empty_successful_response_keeps_the_known_message(self):
        message, _ = self.fetch(FakeResponse(""))

        self.assertIn("Empty response from token request (empty response body", message)

    def test_unreachable_server(self):
        message, _ = self.fetch(urllib.error.URLError("timed out"))

        self.assertIn("connection error: timed out", message)


class PaginatedFetchErrorTest(unittest.TestCase):

    def test_failed_page_raises_with_cause(self):
        responses = [FakeResponse(json.dumps([{"domain": "DomainA", "reseller": "R"}] * 2)), http_error(503)]
        client = sm.ApiClient(NS_HOST)
        with mock.patch("urllib.request.urlopen", side_effect=responses), mock.patch("builtins.print"):
            with self.assertRaises(RuntimeError) as raised:
                sm.fetch_paginated(client, "/ns-api/v2/domains", sm.extract_domain_list, "domains", page_size=2)

        self.assertEqual(str(raised.exception), "Failed to fetch domains (start=2): HTTP 503 Error")


class ActiveDomainsErrorTest(unittest.TestCase):

    def test_failure_carries_the_cause_without_the_password(self):
        failure = urllib.error.HTTPError("https://callback.example.com", 401, "Unauthorized", {}, io.BytesIO(b"bad password"))
        with mock.patch("urllib.request.urlopen", side_effect=failure), mock.patch("builtins.print"):
            with self.assertRaises(RuntimeError) as raised:
                sm.fetch_active_domains(make_callback_config())

        self.assertIn("HTTP 401 Unauthorized, body: bad password", str(raised.exception))
        self.assertNotIn(CALLBACK_PASSWORD, str(raised.exception))


class ScriptLogTest(unittest.TestCase):

    def send(self, level, outcomes, **kwargs):
        with mock.patch("urllib.request.urlopen", side_effect=outcomes) as urlopen, \
                mock.patch.object(sm.time, "sleep") as sleep, mock.patch("builtins.print"):
            result = sm.send_script_log(make_callback_config(), level=level, message="message", **kwargs)
        return result, urlopen, sleep

    def test_payload_carries_script_version_stage_and_error_code(self):
        result, urlopen, _ = self.send(
            "ERROR", [FakeResponse("")], stage="AUTH_FETCH_OAUTH_TOKEN", error_code="AUTH_TOKEN_RETRIEVAL_FAILURE",
        )

        self.assertTrue(result)
        payload = json.loads(urlopen.call_args.args[0].data)
        self.assertEqual(payload, {
            "level": "ERROR",
            "message": "message",
            "scriptVersion": sm.SCRIPT_VERSION,
            "stage": "AUTH_FETCH_OAUTH_TOKEN",
            "errorCode": "AUTH_TOKEN_RETRIEVAL_FAILURE",
        })
        self.assertEqual(urlopen.call_args.kwargs["timeout"], 30.0)

    def test_error_log_is_retried(self):
        result, urlopen, sleep = self.send("ERROR", [urllib.error.URLError("down"), FakeResponse("")])

        self.assertTrue(result)
        self.assertEqual(urlopen.call_count, 2)
        sleep.assert_called_once()

    def test_error_log_gives_up_after_three_attempts(self):
        result, urlopen, _ = self.send("ERROR", [urllib.error.URLError("down")] * 3)

        self.assertFalse(result)
        self.assertEqual(urlopen.call_count, 3)

    def test_info_log_is_sent_once(self):
        result, urlopen, sleep = self.send("INFO", [urllib.error.URLError("down")])

        self.assertFalse(result)
        self.assertEqual(urlopen.call_count, 1)
        sleep.assert_not_called()


if __name__ == "__main__":
    unittest.main()
