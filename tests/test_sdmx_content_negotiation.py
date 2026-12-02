"""Tests for SDMX 2.1 content negotiation (.Stat Suite + Fusion Registry),
negative caching of 404 hierarchical codelists, and packaging of sdmx_utils.
"""

import tomllib
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import sdmx_utils
import server


class TestPackaging(unittest.TestCase):
    def test_pyproject_includes_sdmx_utils_module(self) -> None:
        pyproject = Path(__file__).resolve().parent.parent / "pyproject.toml"
        data = tomllib.loads(pyproject.read_text(encoding="utf-8"))
        py_modules = data["tool"]["setuptools"]["py-modules"]
        self.assertIn("sdmx_utils", py_modules)
        self.assertTrue(hasattr(sdmx_utils, "element_text"))


class TestContentNegotiation(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        server._data_request_form.clear()
        self.addCleanup(server._data_request_form.clear)
        self._base_patch = patch.object(server, "BASE", "https://sdmx.example/rest")
        self._base_patch.start()
        self.addCleanup(self._base_patch.stop)

    def test_structure_urls_omit_format_query_param_and_trailing_slash(self) -> None:
        for url in (
            server._dataflow_url(),
            server._structure_url("FCSA,DF_QGDP_CON,1.8.0"),
            server._codelist_url("FCSA,CL_AREA,1.6.0"),
        ):
            self.assertNotIn("format=sdmx-json", url)
            self.assertNotIn("/?", url)

    def test_data_csv_accept_header_variants(self) -> None:
        self.assertEqual(
            server._data_csv_accept("id"),
            "application/vnd.sdmx.data+csv;labels=id, text/csv;q=0.9",
        )
        self.assertEqual(
            server._data_csv_accept("name"),
            "application/vnd.sdmx.data+csv;labels=name, text/csv;q=0.9",
        )
        self.assertEqual(
            server._data_csv_accept("both"),
            "application/vnd.sdmx.data+csv;labels=both, text/csv;q=0.9",
        )
        self.assertEqual(
            server._data_csv_accept(None),
            "application/vnd.sdmx.data+csv, text/csv;q=0.9",
        )

    async def test_get_json_sends_fusion_and_stat_suite_structure_accept(self) -> None:
        fake_response = MagicMock()
        fake_response.raise_for_status = MagicMock()
        fake_response.json = MagicMock(return_value={"data": {}})
        fake_client = MagicMock()
        fake_client.get = AsyncMock(return_value=fake_response)

        with patch.object(server, "_client", return_value=fake_client):
            result = await server._get_json("https://sdmx.example/rest/dataflow/all/all/latest")

        self.assertEqual(result, {"data": {}})
        fake_client.get.assert_awaited_once()
        sent_headers = fake_client.get.call_args.kwargs["headers"]
        self.assertIn("application/vnd.sdmx.structure+json;version=1.0.0", sent_headers["Accept"])
        self.assertIn("application/vnd.sdmx.structure+json;version=1.0;q=0.9", sent_headers["Accept"])

    async def test_unit_probe_parses_combined_sdmx_csv_columns(self) -> None:
        # `labels=both` asked for through the Accept header: one `CODE: Label` cell per
        # coded column. Fusion Registry prefixes STRUCTURE,STRUCTURE_ID,ACTION as below;
        # .Stat Suite prefixes a single DATAFLOW column. Both are found by column prefix.
        combined_csv = (
            "STRUCTURE,STRUCTURE_ID,ACTION,REF_AREA:Geographic area,INDICATOR:Indicator,"
            "SEX:Sex,TIME_PERIOD:Time period,OBS_VALUE:Observation Value,"
            "UNIT_MULTIPLIER:Unit multiplier,UNIT_MEASURE:Unit of measure\n"
            "dataflow,UNICEF:GLOBAL_DATAFLOW(1.0): Cross-sector indicators,I,"
            "ARE: United Arab Emirates,CME_MRM0: Neonatal mortality rate,_T: Total,"
            '2024,2.36079230858571,0: Units,"D_PER_1000_B: Deaths per 1,000 live births"\n'
            "dataflow,UNICEF:GLOBAL_DATAFLOW(1.0): Cross-sector indicators,I,"
            "ARE: United Arab Emirates,DM_POP_TOT: Total population,_T: Total,"
            "2024,9500,3: Thousands,PS: Persons\n"
        )
        parsed = server._parse_unit_rows(combined_csv)
        self.assertEqual(parsed["CME_MRM0"]["unit"], "Deaths per 1,000 live births")
        self.assertEqual(parsed["CME_MRM0"]["unitCode"], "D_PER_1000_B")
        self.assertNotIn("unitMultiplier", parsed["CME_MRM0"])
        self.assertEqual(parsed["DM_POP_TOT"]["unit"], "Persons")
        self.assertEqual(parsed["DM_POP_TOT"]["unitCode"], "PS")
        self.assertEqual(parsed["DM_POP_TOT"]["unitMultiplier"], "Thousands")

        structure = {
            "data": {
                "dataStructures": [
                    {
                        "dataStructureComponents": {
                            "dimensionList": {
                                "dimensions": [
                                    {"id": "REF_AREA", "position": 0},
                                    {"id": "INDICATOR", "position": 1},
                                ]
                            }
                        }
                    }
                ]
            }
        }
        with (
            patch.object(server, "_data_path_for_query", AsyncMock(return_value="UNICEF,GLOBAL_DATAFLOW,1.0")),
            patch.object(server, "_get_flow_structure", AsyncMock(return_value=structure)),
            patch.object(server, "_get_text_with_status", AsyncMock(return_value=(200, combined_csv))) as fetch,
        ):
            units = await server._probe_indicator_units("UNICEF/GLOBAL_DATAFLOW/1.0", ["CME_MRM0"])

        self.assertEqual(units["CME_MRM0"]["unit"], "Deaths per 1,000 live births")
        # A registry not yet known to refuse them gets the query parameters.
        self.assertTrue(fetch.call_args.args[0].endswith("?lastNObservations=1&format=csv&labels=both"))


_STAT_SUITE_REFUSAL = (
    "Unknown query parameter  'labels' allowed parameters [startPeriod, endPeriod, updatedAfter, "
    "firstNObservations, lastNObservations, dimensionAtObservation, detail, includeHistory, asOf]"
)
_CSV = "REF_AREA,TIME_PERIOD,OBS_VALUE\nAE,2026,44532.82974\n"
_BARE = "https://sdmx.example/rest/data/FCSA,DF_QGDP_CON,1.8.0/AE?lastNObservations=1"
_ACCEPT_NAME = {"Accept": "application/vnd.sdmx.data+csv;labels=name, text/csv;q=0.9"}


class TestDataRequestForm(unittest.IsolatedAsyncioTestCase):
    """CSV data is asked for through the URL first, and through Accept only on refusal.

    Fusion Registry keys its response cache on the URL. With labels moved into the
    Accept header, labels=id and labels=name share one cached body per URL, so what a
    caller gets back depends on which was asked first (measured on UNICEF, 2 Dec 2026).
    .Stat Suite refuses the query parameters outright, which is what tells them apart.
    """

    def setUp(self) -> None:
        server._data_request_form.clear()
        server._area_indicator_cache.clear()
        self.addCleanup(server._data_request_form.clear)
        self.addCleanup(server._area_indicator_cache.clear)
        self._base_patch = patch.object(server, "BASE", "https://sdmx.example/rest")
        self._base_patch.start()
        self.addCleanup(self._base_patch.stop)

    async def _fetch(self, responses, labels="name", url=_BARE):
        fetch = AsyncMock(side_effect=responses)
        with patch.object(server, "_get_text_with_status", fetch):
            result = await server._fetch_data_csv(url, labels)
        return result, fetch

    async def test_unknown_registry_gets_query_parameters_and_no_accept_header(self) -> None:
        (status, text, used_url, used_headers), fetch = await self._fetch([(200, _CSV)])

        self.assertEqual((status, text), (200, _CSV))
        self.assertEqual(used_url, f"{_BARE}&format=csv&labels=name")
        self.assertEqual(used_headers, {})
        fetch.assert_awaited_once_with(f"{_BARE}&format=csv&labels=name", headers=None)
        self.assertEqual(server._data_request_form["https://sdmx.example/rest"], "query")

    async def test_url_without_a_query_string_gets_one(self) -> None:
        bare = "https://sdmx.example/rest/data/FCSA,DF_QGDP_CON,1.8.0/AE"
        (_, _, used_url, _), _ = await self._fetch([(200, _CSV)], labels="id", url=bare)
        self.assertEqual(used_url, f"{bare}?format=csv&labels=id")

    async def test_refused_parameters_fall_back_to_accept_and_are_remembered(self) -> None:
        (status, text, used_url, used_headers), fetch = await self._fetch(
            [(403, _STAT_SUITE_REFUSAL), (200, _CSV)]
        )

        self.assertEqual((status, text), (200, _CSV))
        self.assertEqual(used_url, _BARE)
        self.assertEqual(used_headers, _ACCEPT_NAME)
        self.assertEqual(fetch.await_count, 2)
        self.assertEqual(fetch.await_args_list[1].args, (_BARE,))
        self.assertEqual(fetch.await_args_list[1].kwargs, {"headers": _ACCEPT_NAME})

        # The next request goes straight to the Accept form: one call, not two.
        (_, _, used_url, used_headers), fetch = await self._fetch([(200, _CSV)])
        self.assertEqual(used_url, _BARE)
        fetch.assert_awaited_once_with(_BARE, headers=_ACCEPT_NAME)

    async def test_refusal_status_differs_by_nsi_version(self) -> None:
        """ABS (NSI WS v10) refuses with 403, UAEStat (v8.19.7) with 422, same wording."""
        for refusal_status in (400, 403, 406, 422):
            server._data_request_form.clear()
            (status, _, used_url, used_headers), fetch = await self._fetch(
                [(refusal_status, _STAT_SUITE_REFUSAL), (200, _CSV)]
            )
            self.assertEqual(status, 200, refusal_status)
            self.assertEqual(used_url, _BARE)
            self.assertEqual(used_headers, _ACCEPT_NAME)
            self.assertEqual(server._data_request_form["https://sdmx.example/rest"], "accept")

    async def test_not_found_or_throttle_naming_a_parameter_is_not_a_refusal(self) -> None:
        for response in ((404, "No data for parameter set"), (429, "Rate limit parameter exceeded")):
            server._data_request_form.clear()
            (status, _, _, _), fetch = await self._fetch([response])
            self.assertEqual(status, response[0])
            self.assertEqual(fetch.await_count, 1)

    async def test_406_naming_the_format_parameter_falls_back(self) -> None:
        refusal = "acceptable query values for parameter 'format ': structure, xml-structure-3.0.0"
        (status, _, _, used_headers), fetch = await self._fetch([(406, refusal), (200, _CSV)])
        self.assertEqual(status, 200)
        self.assertEqual(used_headers, _ACCEPT_NAME)

    async def test_parameters_silently_ignored_fall_back(self) -> None:
        """An older NSI web service ignores the parameters and answers 200 with XML."""
        xml = '<?xml version="1.0" encoding="utf-8"?><message:GenericData/>'
        (status, text, _, used_headers), fetch = await self._fetch([(200, xml), (200, _CSV)])
        self.assertEqual((status, text), (200, _CSV))
        self.assertEqual(used_headers, _ACCEPT_NAME)
        self.assertEqual(server._data_request_form["https://sdmx.example/rest"], "accept")

    async def test_a_throttle_or_plain_403_is_not_a_refusal(self) -> None:
        for response in ((403, "Forbidden"), (429, "Too many requests"), (503, "no healthy upstream")):
            server._data_request_form.clear()
            (status, text, used_url, _), fetch = await self._fetch([response])
            self.assertEqual((status, text), response)
            self.assertEqual(fetch.await_count, 1)
            self.assertIn("format=csv", used_url)
            self.assertNotIn("https://sdmx.example/rest", server._data_request_form)

    async def test_no_data_404_is_not_a_refusal(self) -> None:
        body = "<com:Text>No data for data query against the dataflow: urn:x</com:Text>"
        (status, _, _, _), fetch = await self._fetch([(404, body)])
        self.assertEqual(status, 404)
        self.assertEqual(fetch.await_count, 1)

    async def test_a_registry_known_to_take_parameters_is_never_switched(self) -> None:
        await self._fetch([(200, _CSV)])
        (status, text, used_url, _), fetch = await self._fetch([(403, _STAT_SUITE_REFUSAL)])
        self.assertEqual((status, text), (403, _STAT_SUITE_REFUSAL))
        self.assertEqual(fetch.await_count, 1)
        self.assertEqual(server._data_request_form["https://sdmx.example/rest"], "query")

    async def test_failed_accept_attempt_is_not_remembered(self) -> None:
        (status, _, _, _), fetch = await self._fetch([(403, _STAT_SUITE_REFUSAL), (503, "Unavailable")])
        self.assertEqual(status, 503)
        self.assertNotIn("https://sdmx.example/rest", server._data_request_form)

    async def test_no_data_through_accept_is_returned_but_not_remembered(self) -> None:
        (status, text, _, _), _ = await self._fetch([(403, _STAT_SUITE_REFUSAL), (404, "No Results Found")])
        self.assertEqual((status, text), (404, "No Results Found"))
        self.assertNotIn("https://sdmx.example/rest", server._data_request_form)

    async def test_a_bad_labels_value_cannot_teach_the_accept_form(self) -> None:
        """Fusion refuses labels=code; the Accept builder drops it, so that retry would pass."""
        refusal = "Unsupported value 'code' for parameter labels"
        (status, _, _, _), _ = await self._fetch([(400, refusal), (200, _CSV)], labels="code")
        self.assertEqual(status, 200)
        self.assertNotIn("https://sdmx.example/rest", server._data_request_form)

    async def _plan(self, labels="name"):
        with (
            patch.object(server, "_resolved_flow_details",
                         AsyncMock(return_value={"resolvedFlowRef": "FCSA/DF_QGDP_CON/1.8.0"})),
            patch.object(server, "_dimension_order_for_flow", AsyncMock(return_value=["REF_AREA"])),
        ):
            return await server._query_plan(
                flowRef="FCSA,DF_QGDP_CON,1.8.0", key="AE", filters=None, startPeriod=None, endPeriod=None,
                lastNObservations=1, format="csv", labels=labels, resultShape=None,
            )

    async def test_query_plan_reports_the_url_that_will_be_requested(self) -> None:
        plan = await self._plan()
        self.assertEqual(plan["dataURL"], _BARE)
        self.assertEqual(plan["queryURL"], f"{_BARE}&format=csv&labels=name")
        self.assertEqual(plan["headers"], {})

        server._data_request_form["https://sdmx.example/rest"] = "accept"
        plan = await self._plan()
        self.assertEqual(plan["queryURL"], _BARE)
        self.assertEqual(plan["headers"], _ACCEPT_NAME)

    async def test_execute_query_data_reports_the_url_actually_used(self) -> None:
        with (
            patch.object(server, "_resolved_flow_details",
                         AsyncMock(return_value={"resolvedFlowRef": "FCSA/DF_QGDP_CON/1.8.0"})),
            patch.object(server, "_dimension_order_for_flow", AsyncMock(return_value=["REF_AREA"])),
            patch.object(server, "_get_text_with_status",
                         AsyncMock(side_effect=[(403, _STAT_SUITE_REFUSAL), (200, _CSV)])),
        ):
            out = await server._execute_query_data(
                flowRef="FCSA,DF_QGDP_CON,1.8.0", key="AE", labels="name", lastNObservations=1
            )

        self.assertEqual(out["status"], "resolved")
        self.assertEqual(out["raw_csv"], _CSV)
        self.assertEqual(out["provenance"]["queryURL"], _BARE)

    async def _held(self, responses):
        structure = {"data": {"dataStructures": []}}
        fetch = AsyncMock(side_effect=responses)
        with (
            patch.object(server, "_get_flow_structure", AsyncMock(return_value=structure)),
            patch.object(server, "_dimension_order_for_flow", AsyncMock(return_value=["REF_AREA", "INDICATOR"])),
            patch.object(server, "_policy_for_role", return_value=None),
            patch.object(server, "_area_code_in_structure", return_value="AE"),
            patch.object(server, "_get_text_with_status", fetch),
        ):
            return await server._indicators_held_for_area("FCSA/DF_X/1.0", "AE"), fetch

    async def test_header_only_series_keys_through_accept_is_not_no_data(self) -> None:
        """.Stat Suite answers detail=serieskeysonly in CSV with the header alone, even
        for an area that has series (measured on ABS, 2 Dec 2026)."""
        header_only = "DATAFLOW,REF_AREA,INDICATOR,TIME_PERIOD,OBS_VALUE\r\n"
        held, fetch = await self._held([(403, _STAT_SUITE_REFUSAL), (200, header_only)])
        self.assertIsNone(held)
        self.assertEqual(fetch.await_count, 2)
        self.assertNotIn(("FCSA/DF_X/1.0", "ae"), server._area_indicator_cache)

    async def test_series_keys_through_query_parameters_are_read_as_before(self) -> None:
        held, fetch = await self._held([(200, "REF_AREA,INDICATOR\nAE,I1\nAE,I2\n")])
        self.assertEqual(held, {"I1", "I2"})
        self.assertTrue(fetch.await_args.args[0].endswith("?detail=serieskeysonly&format=csv&labels=id"))


class TestNegativeCacheHierarchicalCodelists(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        server._hierarchical_catalog_cache.clear()
        server._hierarchical_codelist_cache.clear()
        self.addCleanup(server._hierarchical_catalog_cache.clear)
        self.addCleanup(server._hierarchical_codelist_cache.clear)
        self._base_patch = patch.object(server, "BASE", "https://sdmx.example/rest")
        self._base_patch.start()
        self.addCleanup(self._base_patch.stop)

    async def test_404_hierarchical_catalog_is_negative_cached(self) -> None:
        fetch = AsyncMock(return_value=(404, "Not Found"))
        with patch.object(server, "_get_text_with_status", fetch):
            first = await server._list_hierarchical_codelists_for_agency("FCSA")
            second = await server._list_hierarchical_codelists_for_agency("FCSA")

        self.assertEqual(first, [])
        self.assertEqual(second, [])
        self.assertEqual(fetch.await_count, 1)

    async def test_transient_429_and_503_are_not_negative_cached(self) -> None:
        fetch = AsyncMock(side_effect=[(429, "Too Many Requests"), (503, "Unavailable")])
        with patch.object(server, "_get_text_with_status", fetch):
            first = await server._list_hierarchical_codelists_for_agency("FCSA")
            second = await server._list_hierarchical_codelists_for_agency("FCSA")

        self.assertEqual(first, [])
        self.assertEqual(second, [])
        self.assertEqual(fetch.await_count, 2)

    async def test_404_hierarchical_edges_is_negative_cached(self) -> None:
        fetch = AsyncMock(return_value=(404, "Not Found"))
        with patch.object(server, "_get_text_with_status", fetch):
            first = await server._get_hierarchical_edges("FCSA/HCL_AREA/1.0")
            second = await server._get_hierarchical_edges("FCSA/HCL_AREA/1.0")

        self.assertEqual(first, {})
        self.assertEqual(second, {})
        self.assertEqual(fetch.await_count, 1)


if __name__ == "__main__":
    unittest.main()
