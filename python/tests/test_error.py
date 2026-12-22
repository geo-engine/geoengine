"""Tests for the errors of the backend"""

import json
import unittest

import geoengine_api_client
import requests
import requests_mock

import geoengine as ge
from geoengine.error import GeoEngineException, OperatorLevel, check_response_for_error, is_problem_details
from tests.util import REQUEST_ID, problem_details

from . import UrllibMocker

PROXY_HTML = "<html><body><h1>502 Bad Gateway</h1></body></html>"

NESTED_OPERATOR = {
    "name": "GdalSource",
    "path": [0, 0],
    "ancestors": [{"name": "RasterTypeConversion"}, {"name": "Expression"}],
}

AMBIGUOUS_OPERATOR = {
    "name": "GdalSource",
    "input": 1,
    "path": [1, 0],
    "ancestors": [{"name": "RasterStacker"}, {"name": "Expression", "input": 2}],
}


class GeoEngineExceptionTests(unittest.TestCase):
    """Tests for `GeoEngineException`"""

    def setUp(self) -> None:
        ge.reset(False)

    def test_reads_problem_details(self):
        problem = problem_details(400, "unknown-band", "Unknown band", "Operator error", ["Unknown band 'nir'"])
        problem["operator"] = NESTED_OPERATOR
        exception = GeoEngineException.from_http_response(400, ge_json(problem), reason="Bad Request")

        self.assertEqual(exception.type, "https://geoengine.io/errors/#unknown-band")
        self.assertEqual(exception.name, "unknown-band")
        self.assertEqual(exception.title, "Unknown band")
        self.assertEqual(exception.status, 400)
        self.assertEqual(exception.detail, "Operator error")
        self.assertEqual(exception.causes, ["Unknown band 'nir'"])
        self.assertFalse(exception.retryable)
        self.assertEqual(exception.request_id, REQUEST_ID)
        self.assertEqual(exception.operator_name, "GdalSource")
        self.assertIsNone(exception.operator_input)
        self.assertEqual(exception.operator_path, [0, 0])
        self.assertEqual(
            exception.operator_ancestors, [OperatorLevel("RasterTypeConversion"), OperatorLevel("Expression")]
        )
        self.assertEqual(
            str(exception),
            "Operator error (Unknown band)\nCaused by: Unknown band 'nir'\n"
            f"Operator: RasterTypeConversion → Expression → GdalSource\nRequest id: {REQUEST_ID}",
        )
        self.assertEqual(
            repr(exception),
            "GeoEngineException(type='https://geoengine.io/errors/#unknown-band', status=400, title='Unknown band', "
            "detail='Operator error', causes=[\"Unknown band 'nir'\"], operator_name='GdalSource', "
            "operator_input=None, operator_path=[0, 0], operator_ancestors=[OperatorLevel(name='RasterTypeConversion', "
            f"input=None), OperatorLevel(name='Expression', input=None)], request_id='{REQUEST_ID}')",
        )

    def test_names_the_root_operator_alone(self):
        problem = problem_details(400, "unknown-band", "Unknown band", "Operator error")
        problem["operator"] = {"name": "Expression", "path": [], "ancestors": []}
        exception = GeoEngineException.from_http_response(400, ge_json(problem))

        self.assertEqual(exception.operator_path, [])
        self.assertEqual(exception.operator_ancestors, [])
        self.assertEqual(
            str(exception), f"Operator error (Unknown band)\nOperator: Expression\nRequest id: {REQUEST_ID}"
        )

    def test_numbers_the_inputs_of_operators_with_ambiguous_names(self):
        problem = problem_details(400, "unknown-band", "Unknown band", "Operator error")
        problem["operator"] = AMBIGUOUS_OPERATOR
        exception = GeoEngineException.from_http_response(400, ge_json(problem))

        self.assertEqual(exception.operator_input, 1)
        self.assertEqual(
            exception.operator_breadcrumb,
            "RasterStacker → Expression (input 2) → GdalSource (input 1)",
        )

    def test_has_no_operator_without_one_in_the_problem(self):
        problem = problem_details(400, "unknown-band", "Unknown band", "Operator error")
        problem["operatorPath"] = "[0]"
        exception = GeoEngineException.from_http_response(400, ge_json(problem))

        self.assertIsNone(exception.operator_name)
        self.assertIsNone(exception.operator_path)
        self.assertIsNone(exception.operator_breadcrumb)
        self.assertNotIn("Operator:", str(exception))

    def test_internal_error_shows_the_request_id(self):
        problem = problem_details(
            500,
            "internal",
            "Internal server error",
            "An internal error occurred. Please report the request id to the administrator.",
        )
        exception = GeoEngineException.from_http_response(500, ge_json(problem))

        self.assertEqual(exception.name, "internal")
        self.assertEqual(
            str(exception),
            "An internal error occurred. Please report the request id to the administrator. (Internal server error)\n"
            f"Request id: {REQUEST_ID}",
        )

    def test_tolerates_non_problem_bodies(self):
        exception = GeoEngineException.from_http_response(
            502, PROXY_HTML.encode(), headers={"X-Request-Id": REQUEST_ID}, reason="Bad Gateway"
        )

        self.assertEqual(exception.type, "about:blank")
        self.assertIsNone(exception.name)
        self.assertEqual(exception.status, 502)
        self.assertEqual(exception.title, "Bad Gateway")
        self.assertEqual(exception.detail, "The server answered with HTTP 502 Bad Gateway")
        self.assertEqual(exception.causes, [])
        self.assertEqual(exception.request_id, REQUEST_ID)
        self.assertEqual(
            str(exception), f"The server answered with HTTP 502 Bad Gateway (Bad Gateway)\nRequest id: {REQUEST_ID}"
        )

        empty = GeoEngineException.from_http_response(503, None)
        self.assertEqual(str(empty), "The server answered with HTTP 503 (Error)")

    def test_reads_an_api_exception(self):
        api_exception = geoengine_api_client.ApiException(
            status=404,
            reason="Not Found",
            body=ge_json(
                problem_details(
                    404,
                    "unknown-dataset-name",
                    "Unknown dataset name",
                    "Dataset with name 'foo' does not exist or is not accessible",
                )
            ),
        )
        exception = GeoEngineException(api_exception)

        self.assertEqual(exception.name, "unknown-dataset-name")
        self.assertEqual(exception.status, 404)
        self.assertEqual(
            str(exception),
            "Dataset with name 'foo' does not exist or is not accessible (Unknown dataset name)\n"
            f"Request id: {REQUEST_ID}",
        )

    def test_api_exception_string(self):
        """The generated API client formats problem details the same way"""

        problem = problem_details(400, "unknown-band", "Unknown band", "Operator error", ["Unknown band 'nir'"])
        api_exception = geoengine_api_client.ApiException(status=400, reason="Bad Request", body=ge_json(problem))

        self.assertEqual(
            str(api_exception),
            f"Operator error (Unknown band)\nCaused by: Unknown band 'nir'\nRequest id: {REQUEST_ID}",
        )

        problem["operator"] = NESTED_OPERATOR
        api_exception = geoengine_api_client.ApiException(status=400, reason="Bad Request", body=ge_json(problem))
        self.assertEqual(
            str(api_exception),
            "Operator error (Unknown band)\nCaused by: Unknown band 'nir'\n"
            f"Operator: RasterTypeConversion → Expression → GdalSource\nRequest id: {REQUEST_ID}",
        )
        self.assertEqual(str(api_exception), str(GeoEngineException(api_exception)))

        for operator in [AMBIGUOUS_OPERATOR, {"name": "Expression", "path": [], "ancestors": []}]:
            problem["operator"] = operator
            api_exception = geoengine_api_client.ApiException(status=400, reason="Bad Request", body=ge_json(problem))
            self.assertEqual(str(api_exception), str(GeoEngineException(api_exception)))

        proxy_exception = geoengine_api_client.ApiException(status=502, reason="Bad Gateway", body=PROXY_HTML)
        self.assertIn("(502)", str(proxy_exception))
        self.assertIn(PROXY_HTML, str(proxy_exception))

    def test_is_problem_details(self):
        self.assertTrue(is_problem_details(problem_details(404, "not-found", "Not found", "Not found")))
        self.assertFalse(is_problem_details({"error": "NotFound", "message": "Not Found"}))
        self.assertFalse(is_problem_details("NotFound"))
        self.assertFalse(is_problem_details(None))

    def test_check_response_for_error(self):
        with requests_mock.Mocker() as m:
            m.get(
                "http://mock-instance/problem",
                status_code=409,
                json=problem_details(
                    409,
                    "dataset-name-already-exists",
                    "Dataset name already exists",
                    "Dataset name 'foo' already exists",
                ),
            )
            m.get("http://mock-instance/html", status_code=502, text=PROXY_HTML)
            m.get("http://mock-instance/ok", json={})

            check_response_for_error(requests.get("http://mock-instance/ok", timeout=1))

            with self.assertRaises(GeoEngineException) as ctx:
                check_response_for_error(requests.get("http://mock-instance/problem", timeout=1))
            self.assertEqual(ctx.exception.name, "dataset-name-already-exists")
            self.assertEqual(ctx.exception.status, 409)

            with self.assertRaises(requests.HTTPError):
                check_response_for_error(requests.get("http://mock-instance/html", timeout=1))

    def test_initialize_with_wrong_credentials(self):
        with UrllibMocker() as m:
            m.post(
                "http://mock-instance/login",
                status_code=401,
                json=problem_details(401, "login-failed", "Login failed", "User does not exist or password is wrong"),
            )

            with self.assertRaises(GeoEngineException) as ctx:
                ge.initialize("http://mock-instance", ("foo@bar.de", "wrong"))

            self.assertEqual(ctx.exception.name, "login-failed")
            self.assertEqual(ctx.exception.status, 401)
            self.assertEqual(
                str(ctx.exception), f"User does not exist or password is wrong (Login failed)\nRequest id: {REQUEST_ID}"
            )

    def test_initialize_behind_a_failing_proxy(self):
        with UrllibMocker() as m:
            m.post("http://mock-instance/anonymous", status_code=502, text=PROXY_HTML)

            with self.assertRaises(GeoEngineException) as ctx:
                ge.initialize("http://mock-instance")

            self.assertEqual(ctx.exception.status, 502)
            self.assertEqual(str(ctx.exception), "The server answered with HTTP 502 Bad Gateway (Bad Gateway)")

    def test_dataset_info_of_an_unknown_dataset(self):
        with UrllibMocker() as m:
            m.post(
                "http://mock-instance/anonymous",
                json={"id": "c4983c3e-9b53-47ae-bda9-382223bd5081", "project": None, "view": None},
            )
            m.get(
                "http://mock-instance/dataset/foo",
                status_code=404,
                json=problem_details(
                    404,
                    "unknown-dataset-name",
                    "Unknown dataset name",
                    "Dataset with name 'foo' does not exist or is not accessible",
                ),
            )
            m.get(
                "http://mock-instance/dataset/bar",
                status_code=403,
                json=problem_details(403, "permission-denied", "Permission denied", "Permission denied"),
            )

            ge.initialize("http://mock-instance")

            self.assertIsNone(ge.dataset_info_by_name("foo"))

            with self.assertRaises(geoengine_api_client.exceptions.ForbiddenException):
                ge.dataset_info_by_name("bar")


def ge_json(problem: dict) -> str:
    """The JSON body of a problem"""
    return json.dumps(problem)


if __name__ == "__main__":
    unittest.main()
