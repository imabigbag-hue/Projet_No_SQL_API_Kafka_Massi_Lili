import unittest
from unittest.mock import Mock, patch

import requests
from api_client import requete_api


def reponse(code, headers=None):
    resultat = Mock(status_code=code, headers=headers or {})
    resultat.json.return_value = {"results": []}
    if code >= 400:
        resultat.raise_for_status.side_effect = requests.HTTPError(str(code))
    return resultat


class TestAPI(unittest.TestCase):
    @patch("api_client.time.sleep")
    @patch("api_client.requests.get")
    def test_retry_429_et_503(self, get, sleep):
        get.side_effect = [reponse(429, {"Retry-After": "3"}), reponse(503), reponse(200)]
        self.assertEqual(requete_api("https://example.test", {}), {"results": []})
        self.assertEqual(get.call_count, 3)
        self.assertEqual([x.args[0] for x in sleep.call_args_list], [3, 2])

    @patch("api_client.time.sleep")
    @patch("api_client.requests.get")
    def test_pas_de_retry_401(self, get, sleep):
        get.return_value = reponse(401)
        with self.assertRaises(requests.HTTPError):
            requete_api("https://example.test", {})
        self.assertEqual(get.call_count, 1)
        sleep.assert_not_called()

    @patch("api_client.time.sleep")
    @patch("api_client.requests.get")
    def test_timeout_limite(self, get, sleep):
        get.side_effect = requests.Timeout()
        with self.assertRaises(requests.Timeout):
            requete_api("https://example.test", {})
        self.assertEqual(get.call_count, 5)


if __name__ == "__main__":
    unittest.main()
