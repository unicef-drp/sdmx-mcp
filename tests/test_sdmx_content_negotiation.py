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

    async def test_execute_query_data_sends_csv_accept_header_without_labels_param(self) -> None:
        plan = {
            "flowDetails": {"resolvedFlowRef": "FCSA/DF_QGDP_CON/1.8.0", "id": "DF_QGDP_CON"},
            "dimensionOrder": ["REF_AREA"],
            "normalizedFilters": {"REF_AREA": "AE"},
            "appliedDefaults": {},
            "wildcardDimensions": [],
            "key": "AE",
            "format": "csv",
            "labels": "id",
            "headers": {"Accept": server._data_csv_accept("id")},
            "resultShape": None,
            "queryURL": "https://sdmx.example/rest/data/FCSA,DF_QGDP_CON,1.8.0/AE?lastNObservations=1",
            "startPeriod": None,
            "endPeriod": None,
            "lastNObservations": 1,
            "allowUnboundedTime": False,
        }
        csv_body = "REF_AREA,TIME_PERIOD,OBS_VALUE\nAE,2026,44532.82974\n"
        with (
            patch.object(server, "_query_plan", AsyncMock(return_value=plan)),
            patch.object(server, "_get_text_with_status", AsyncMock(return_value=(200, csv_body))) as fetch,
        ):
            out = await server._execute_query_data(flowRef="FCSA,DF_QGDP_CON,1.8.0", key="AE", labels="id")

        self.assertEqual(out["status"], "resolved")
        fetch.assert_awaited_once_with(
            plan["queryURL"],
            headers={"Accept": "application/vnd.sdmx.data+csv;labels=id, text/csv;q=0.9"},
        )

    async def test_unit_probe_uses_accept_header_and_parses_combined_sdmx_csv_columns(self) -> None:
        # Standard SDMX-CSV `labels=both` emitted by both Fusion Registry and .Stat Suite.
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
        called_url = fetch.call_args.args[0]
        self.assertNotIn("labels=", called_url)
        self.assertNotIn("format=", called_url)
        self.assertEqual(
            fetch.call_args.kwargs["headers"],
            {"Accept": "application/vnd.sdmx.data+csv;labels=both, text/csv;q=0.9"},
        )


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
