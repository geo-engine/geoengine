"""Tests for the post-processing of the generated API client"""

import unittest

import geoengine_api_client


def sent_user_agents(api_client: geoengine_api_client.ApiClient) -> dict[str, str]:
    """Return the User-Agent headers of a request, in any spelling."""
    _, _, headers, _, _ = api_client.param_serialize("GET", "/info")
    return {name: value for name, value in headers.items() if name.lower() == "user-agent"}


class ApiClientTests(unittest.TestCase):
    """API client test runner."""

    def test_default_user_agent(self):
        api_client = geoengine_api_client.ApiClient(geoengine_api_client.Configuration())

        self.assertEqual(list(sent_user_agents(api_client)), ["User-Agent"])
        self.assertTrue(api_client.user_agent.startswith("geoengine/api-client/python/"))

    def test_keeps_user_agent_from_header_name(self):
        api_client = geoengine_api_client.ApiClient(
            geoengine_api_client.Configuration(),
            header_name="user-agent",
            header_value="custom",
        )

        self.assertEqual(sent_user_agents(api_client), {"user-agent": "custom"})

    def test_setter_replaces_user_agent(self):
        api_client = geoengine_api_client.ApiClient(
            geoengine_api_client.Configuration(),
            header_name="user-agent",
            header_value="custom",
        )

        api_client.user_agent = "other"

        self.assertEqual(sent_user_agents(api_client), {"User-Agent": "other"})
