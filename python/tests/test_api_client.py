"""Tests for the post-processing of the generated API client"""

import unittest

import geoengine_api_client


class ApiClientTests(unittest.TestCase):
    """API client test runner."""

    def test_default_user_agent(self):
        api_client = geoengine_api_client.ApiClient(geoengine_api_client.Configuration())

        self.assertTrue(api_client.user_agent.startswith("geoengine/api-client/python/"))

    def test_keeps_user_agent_from_header_name(self):
        api_client = geoengine_api_client.ApiClient(
            geoengine_api_client.Configuration(),
            header_name="user-agent",
            header_value="custom",
        )

        self.assertEqual(api_client.user_agent, "custom")
        self.assertEqual(api_client.default_headers, {"user-agent": "custom"})
