import unittest
import os
from unittest.mock import patch

import server


def _payload_with_subject_geo_and_time() -> dict:
    return {
        "structure": {
            "dataStructures": {
                "dataStructure": {
                    "TEST_DSD": {
                        "dataStructureComponents": {
                            "dimensionList": {
                                "dimensions": [
                                    {
                                        "id": "REF_AREA",
                                        "position": 1,
                                        "name": {"en": "Reference Area"},
                                        "localRepresentation": {"enumeration": {"id": "CL_GEO"}},
                                    },
                                    {
                                        "id": "SUBJECT",
                                        "position": 2,
                                        "name": {"en": "Subject"},
                                        "localRepresentation": {"enumeration": {"id": "CL_SUBJECT"}},
                                    },
                                    {
                                        "id": "TIME_PERIOD",
                                        "position": 3,
                                        "name": {"en": "Time Period"},
                                    },
                                ]
                            }
                        }
                    }
                }
            },
            "codelists": {
                "codelist": {
                    "CL_GEO": {
                        "id": "CL_GEO",
                        "name": {"en": "Geographic Areas"},
                        "codes": [
                            {"id": "AFG", "name": {"en": "Afghanistan"}},
                            {"id": "IND", "name": {"en": "India"}},
                            {"id": "PAK", "name": {"en": "Pakistan"}},
                        ],
                    },
                    "CL_SUBJECT": {
                        "id": "CL_SUBJECT",
                        "name": {"en": "Subjects"},
                        "codes": [
                            {"id": "U5MR", "name": {"en": "Under-five mortality rate"}},
                            {"id": "NMR", "name": {"en": "Neonatal mortality rate"}},
                        ],
                    },
                }
            },
        }
    }


def _payload_with_total_dimensions() -> dict:
    return {
        "structure": {
            "dataStructures": {
                "dataStructure": {
                    "TEST_DSD": {
                        "dataStructureComponents": {
                            "dimensionList": {
                                "dimensions": [
                                    {
                                        "id": "REF_AREA",
                                        "position": 1,
                                        "localRepresentation": {"enumeration": {"id": "CL_GEO"}},
                                    },
                                    {
                                        "id": "INDICATOR",
                                        "position": 2,
                                        "localRepresentation": {"enumeration": {"id": "CL_INDICATOR"}},
                                    },
                                    {
                                        "id": "SEX",
                                        "position": 3,
                                        "localRepresentation": {"enumeration": {"id": "CL_SEX"}},
                                    },
                                    {
                                        "id": "AGE",
                                        "position": 4,
                                        "localRepresentation": {"enumeration": {"id": "CL_AGE"}},
                                    },
                                    {
                                        "id": "RESIDENCE",
                                        "position": 5,
                                        "localRepresentation": {"enumeration": {"id": "CL_RESIDENCE"}},
                                    },
                                    {"id": "TIME_PERIOD", "position": 6},
                                ]
                            }
                        }
                    }
                }
            },
            "codelists": {
                "codelist": {
                    "CL_GEO": {"id": "CL_GEO", "codes": [{"id": "GAB"}]},
                    "CL_INDICATOR": {"id": "CL_INDICATOR", "codes": [{"id": "NT_STUNT"}]},
                    "CL_SEX": {"id": "CL_SEX", "codes": [{"id": "_T"}, {"id": "F"}, {"id": "M"}]},
                    "CL_AGE": {"id": "CL_AGE", "codes": [{"id": "_T"}, {"id": "Y0T4"}]},
                    "CL_RESIDENCE": {"id": "CL_RESIDENCE", "codes": [{"id": "R"}, {"id": "U"}]},
                }
            },
        }
    }


class QueryDimensionPolicyTests(unittest.IsolatedAsyncioTestCase):
    def test_policy_file_is_auto_discovered_when_env_not_set(self) -> None:
        server._query_dimension_policy_config.cache_clear()
        with patch.dict(
            os.environ,
            {
                "SDMX_QUERY_DIMENSION_POLICY_FILE": "",
                "SDMX_QUERY_DIMENSION_POLICY_JSON": "",
            },
            clear=False,
        ):
            policy = server._query_dimension_policy_config()
        server._query_dimension_policy_config.cache_clear()
        self.assertTrue(any(entry.name == "location" for entry in policy.default_query_dimensions))

    async def test_query_plan_defaults_to_csv_name_labels_and_latest_observation(self) -> None:
        with patch.dict(os.environ, {"SDMX_DEFAULT_LAST_N_OBSERVATIONS": "TRUE"}, clear=False), patch(
            "server._resolved_flow_details", return_value={"resolvedFlowRef": "UNICEF/TEST_FLOW/1.0"}
        ), patch(
            "server._sdmx_base", return_value="https://example.org/rest"
        ), patch(
            "server._data_path_for", return_value="UNICEF,TEST_FLOW,1.0"
        ), patch("server._dimension_order_for_flow", return_value=["REF_AREA", "SUBJECT"]), patch(
            "server._normalize_filters_to_code_ids", return_value={"REF_AREA": "IND"}
        ), patch(
            "server._query_dimension_policy_config", return_value=server._default_query_dimension_policy()
        ):
            plan = await server._query_plan(
                flowRef="UNICEF,TEST_FLOW,1.0",
                filters={"REF_AREA": "IND"},
                key=None,
                startPeriod=None,
                endPeriod=None,
                lastNObservations=None,
                format="csv",
                labels=None,
                resultShape=None,
            )

        self.assertEqual(plan["format"], "csv")
        self.assertEqual(plan["labels"], "name")
        self.assertEqual(plan["lastNObservations"], 1)
        self.assertIn("lastNObservations=1", plan["queryURL"])
        self.assertIn("format=csv", plan["queryURL"])
        self.assertIn("labels=name", plan["queryURL"])
        self.assertEqual(plan["headers"], {})

    def test_dimension_order_excludes_time_period_key_dimension(self) -> None:
        payload = _payload_with_subject_geo_and_time()

        self.assertEqual(server._dimension_order_from_structure(payload), ["REF_AREA", "SUBJECT"])

    def test_compact_source_exposes_applied_defaults(self) -> None:
        source = server._compact_source(
            {
                "provenance": {
                    "resolvedFlowRef": "UNICEF/NUTRITION/1.0",
                    "key": "GAB.NT_STUNT._T",
                    "queryURL": "https://example.org/query",
                    "filters": {"REF_AREA": "GAB", "INDICATOR": "NT_STUNT", "SEX": "_T"},
                    "appliedDefaults": {"SEX": "_T"},
                }
            }
        )

        self.assertEqual(source["appliedDefaults"], {"SEX": "_T"})
        # The URL form needs no headers, so none are reported.
        self.assertNotIn("requestHeaders", source)

    def test_compact_source_carries_accept_headers_when_used(self) -> None:
        headers = {"Accept": "application/vnd.sdmx.data+csv;labels=id, text/csv;q=0.9"}
        source = server._compact_source(
            {
                "provenance": {
                    "resolvedFlowRef": "ABS/CPI/2.0.0",
                    "key": "1.10001.10.50.Q",
                    "queryURL": "https://example.org/data/ABS,CPI,2.0.0/1.10001.10.50.Q",
                    "requestHeaders": headers,
                }
            }
        )

        self.assertEqual(source["requestHeaders"], headers)

    def test_auto_apply_total_policy_defaults_to_disabled(self) -> None:
        policy = server._policy_config_from_dict(
            {
                "default_query_dimensions": [
                    {
                        "name": "subject",
                        "role": "subject",
                        "required_for_retrieval": True,
                        "priority": 1,
                    }
                ]
            }
        )

        self.assertFalse(policy.auto_apply_total.enabled)
        self.assertEqual(policy.auto_apply_total.dimensions, [])
        self.assertEqual(policy.auto_apply_total.never_apply, ["TIME_PERIOD"])

    async def test_auto_apply_total_adds_only_eligible_codelist_totals(self) -> None:
        policy = server.QueryDimensionPolicyConfig(
            default_query_dimensions=[
                server.QueryDimensionPolicyEntry(
                    name="subject",
                    role="subject",
                    required_for_retrieval=True,
                    priority=1,
                )
            ],
            auto_apply_total=server.AutoApplyTotalPolicy(
                enabled=True,
                dimensions=["AGE", "RESIDENCE", "SEX", "TIME_PERIOD"],
                never_apply=["AGE", "INDICATOR", "REF_AREA"],
            ),
        )

        with patch("server._query_dimension_policy_config", return_value=policy), patch(
            "server._get_flow_structure", return_value=_payload_with_total_dimensions()
        ):
            filters, applied = await server._apply_auto_total_filters(
                "UNICEF/NUTRITION/1.0",
                ["REF_AREA", "INDICATOR", "SEX", "AGE", "RESIDENCE"],
                {"REF_AREA": "GAB", "INDICATOR": "NT_STUNT"},
            )

        self.assertEqual(filters, {"REF_AREA": "GAB", "INDICATOR": "NT_STUNT", "SEX": "_T"})
        self.assertEqual(applied, {"SEX": "_T"})

    async def test_auto_apply_total_never_overrides_explicit_filter(self) -> None:
        policy = server.QueryDimensionPolicyConfig(
            default_query_dimensions=[
                server.QueryDimensionPolicyEntry(
                    name="subject",
                    role="subject",
                    required_for_retrieval=True,
                    priority=1,
                )
            ],
            auto_apply_total=server.AutoApplyTotalPolicy(enabled=True, dimensions=["SEX"], never_apply=[]),
        )

        with patch("server._query_dimension_policy_config", return_value=policy), patch(
            "server._get_flow_structure", return_value=_payload_with_total_dimensions()
        ):
            filters, applied = await server._apply_auto_total_filters(
                "UNICEF/NUTRITION/1.0",
                ["REF_AREA", "INDICATOR", "SEX"],
                {"REF_AREA": "GAB", "INDICATOR": "NT_STUNT", "SEX": "F"},
            )

        self.assertEqual(filters["SEX"], "F")
        self.assertEqual(applied, {})

    async def test_query_plan_reports_applied_defaults(self) -> None:
        policy = server.QueryDimensionPolicyConfig(
            default_query_dimensions=[
                server.QueryDimensionPolicyEntry(
                    name="subject",
                    role="subject",
                    required_for_retrieval=True,
                    priority=1,
                )
            ],
            auto_apply_total=server.AutoApplyTotalPolicy(enabled=True, dimensions=["SEX"], never_apply=[]),
        )

        with patch("server._resolved_flow_details", return_value={"resolvedFlowRef": "UNICEF/NUTRITION/1.0"}), patch(
            "server._sdmx_base", return_value="https://example.org/rest"
        ), patch("server._data_path_for", return_value="UNICEF,NUTRITION,1.0"), patch(
            "server._dimension_order_for_flow", return_value=["REF_AREA", "INDICATOR", "SEX"]
        ), patch(
            "server._normalize_filters_to_code_ids",
            return_value={"REF_AREA": "GAB", "INDICATOR": "NT_STUNT"},
        ), patch("server._query_dimension_policy_config", return_value=policy), patch(
            "server._get_flow_structure", return_value=_payload_with_total_dimensions()
        ):
            plan = await server._query_plan(
                flowRef="UNICEF/NUTRITION/1.0",
                filters={"REF_AREA": "GAB", "INDICATOR": "NT_STUNT"},
                key=None,
                startPeriod="2020",
                endPeriod="2020",
                lastNObservations=None,
                format="csv",
                labels=None,
                resultShape=None,
            )

        self.assertEqual(plan["normalizedFilters"]["SEX"], "_T")
        self.assertEqual(plan["appliedDefaults"], {"SEX": "_T"})
        self.assertEqual(plan["wildcardDimensions"], [])

    async def test_explicit_null_filter_prevents_auto_total_and_remains_wildcard(self) -> None:
        policy = server.QueryDimensionPolicyConfig(
            default_query_dimensions=[
                server.QueryDimensionPolicyEntry(
                    name="subject",
                    role="subject",
                    required_for_retrieval=True,
                    priority=1,
                )
            ],
            auto_apply_total=server.AutoApplyTotalPolicy(enabled=True, dimensions=["SEX"], never_apply=[]),
        )

        with patch("server._resolved_flow_details", return_value={"resolvedFlowRef": "UNICEF/NUTRITION/1.0"}), patch(
            "server._sdmx_base", return_value="https://example.org/rest"
        ), patch("server._data_path_for", return_value="UNICEF,NUTRITION,1.0"), patch(
            "server._dimension_order_for_flow", return_value=["REF_AREA", "INDICATOR", "SEX"]
        ), patch(
            "server._normalize_filters_to_code_ids",
            return_value={"REF_AREA": "GAB", "INDICATOR": "NT_STUNT", "SEX": None},
        ), patch("server._query_dimension_policy_config", return_value=policy), patch(
            "server._get_flow_structure", return_value=_payload_with_total_dimensions()
        ):
            plan = await server._query_plan(
                flowRef="UNICEF/NUTRITION/1.0",
                filters={"REF_AREA": "GAB", "INDICATOR": "NT_STUNT", "SEX": None},
                key=None,
                startPeriod="2020",
                endPeriod="2020",
                lastNObservations=None,
                format="csv",
                labels=None,
                resultShape=None,
            )

        self.assertIsNone(plan["normalizedFilters"]["SEX"])
        self.assertEqual(plan["appliedDefaults"], {})
        self.assertEqual(plan["wildcardDimensions"], ["SEX"])

    async def test_query_plan_skips_default_last_n_when_env_disabled(self) -> None:
        with patch.dict(os.environ, {"SDMX_DEFAULT_LAST_N_OBSERVATIONS": "FALSE"}, clear=False), patch(
            "server._resolved_flow_details", return_value={"resolvedFlowRef": "UNICEF/TEST_FLOW/1.0"}
        ), patch(
            "server._sdmx_base", return_value="https://example.org/rest"
        ), patch("server._data_path_for", return_value="UNICEF,TEST_FLOW,1.0"), patch(
            "server._dimension_order_for_flow", return_value=["REF_AREA", "SUBJECT"]
        ), patch("server._normalize_filters_to_code_ids", return_value={"REF_AREA": "IND"}), patch(
            "server._query_dimension_policy_config", return_value=server._default_query_dimension_policy()
        ):
            plan = await server._query_plan(
                flowRef="UNICEF,TEST_FLOW,1.0",
                filters={"REF_AREA": "IND"},
                key=None,
                startPeriod=None,
                endPeriod=None,
                lastNObservations=None,
                format="csv",
                labels=None,
                resultShape=None,
            )

        self.assertEqual(plan["lastNObservations"], None)
        self.assertNotIn("lastNObservations=", plan["queryURL"])

    async def test_query_plan_allows_unbounded_time_for_compact_series(self) -> None:
        with patch("server._resolved_flow_details", return_value={"resolvedFlowRef": "UNICEF/TEST_FLOW/1.0"}), patch(
            "server._sdmx_base", return_value="https://example.org/rest"
        ), patch(
            "server._data_path_for", return_value="UNICEF,TEST_FLOW,1.0"
        ), patch("server._dimension_order_for_flow", return_value=["REF_AREA", "SUBJECT"]), patch(
            "server._normalize_filters_to_code_ids", return_value={"REF_AREA": "IND"}
        ), patch(
            "server._query_dimension_policy_config", return_value=server._default_query_dimension_policy()
        ):
            plan = await server._query_plan(
                flowRef="UNICEF,TEST_FLOW,1.0",
                filters={"REF_AREA": "IND"},
                key=None,
                startPeriod=None,
                endPeriod=None,
                lastNObservations=None,
                format="csv",
                labels=None,
                resultShape="compact_series",
            )

        self.assertEqual(plan["lastNObservations"], None)
        self.assertNotIn("lastNObservations=", plan["queryURL"])

    async def test_coded_dimension_resolution_uses_policy_codelist_source(self) -> None:
        payload = _payload_with_subject_geo_and_time()
        policy = server.QueryDimensionPolicyEntry(
            name="subject",
            role="subject",
            required_for_retrieval=True,
            priority=2,
            preferred_sources=[server.QueryDimensionSource(type="codelist", id="UNICEF/CL_SUBJECT/1.0")],
        )

        resolved = await server._resolve_coded_dimension_value("UNICEF,TEST_FLOW,1.0", payload, "Under-five mortality rate", policy)

        self.assertEqual(resolved["dimension_id"], "SUBJECT")
        self.assertEqual(resolved["values"], ["U5MR"])
        self.assertEqual(resolved["matches"][0]["source"], {"type": "codelist", "id": "UNICEF/CL_SUBJECT/1.0"})

    def test_code_label_resolution_accepts_parenthetical_suffix(self) -> None:
        match = server._matching_code_label(
            [
                {"id": "UNICEF_ESA", "name": {"en": "Eastern and Southern Africa (UNICEF Rep.Regions)"}},
                {"id": "UNICEF_WCA", "name": {"en": "West and Central Africa (UNICEF Rep.Regions)"}},
            ],
            "Eastern and Southern Africa",
        )

        self.assertEqual(match, ("UNICEF_ESA", "Eastern and Southern Africa (UNICEF Rep.Regions)"))

    def test_compact_time_series_rejects_multiple_distinct_series(self) -> None:
        compact = server._compact_time_series(
            {
                "status": "resolved",
                "provenance": {"resolvedFlowRef": "UNICEF/CME/1.0", "filters": {"REF_AREA": "UNICEF_ESA"}},
                "shaped": {
                    "status": "resolved",
                    "timeColumn": "TIME_PERIOD",
                    "valueColumn": "OBS_VALUE",
                    "summary": {"distinctCounts": {"SEX": 2}},
                    "series": [
                        {"TIME_PERIOD": "2020", "OBS_VALUE": "1", "SEX": "_T"},
                        {"TIME_PERIOD": "2020", "OBS_VALUE": "2", "SEX": "F"},
                    ],
                },
            },
            max_observations=5,
        )

        self.assertEqual(compact["status"], "not_a_single_series")
        self.assertEqual(compact["distinctCounts"], {"SEX": 2})

    def test_compact_time_series_ignores_observation_attributes_for_series_identity(self) -> None:
        compact = server._compact_time_series(
            {
                "status": "resolved",
                "provenance": {
                    "resolvedFlowRef": "UNICEF/CME/1.0",
                    "dimensionOrder": ["REF_AREA", "INDICATOR", "SEX"],
                    "filters": {"REF_AREA": "UNICEF_ESA", "INDICATOR": "CME_MRY0T4", "SEX": "_T"},
                },
                "shaped": {
                    "status": "resolved",
                    "timeColumn": "TIME_PERIOD",
                    "valueColumn": "OBS_VALUE",
                    "series": [
                        {
                            "TIME_PERIOD": "2020",
                            "OBS_VALUE": "1",
                            "DATA_SOURCE": "Survey 1",
                            "LOWER_BOUND": "0",
                            "UPPER_BOUND": "2",
                            "Sex": "Total",
                        },
                        {
                            "TIME_PERIOD": "2021",
                            "OBS_VALUE": "3",
                            "DATA_SOURCE": "Survey 2",
                            "LOWER_BOUND": "2",
                            "UPPER_BOUND": "4",
                            "Sex": "Total",
                        },
                    ],
                },
            },
            max_observations=5,
        )

        self.assertEqual(compact["status"], "resolved")
        self.assertEqual(len(compact["series"]), 2)

    def test_compact_time_series_uses_unfiltered_dimensions_for_series_identity(self) -> None:
        compact = server._compact_time_series(
            {
                "status": "resolved",
                "provenance": {
                    "resolvedFlowRef": "UNICEF/CME/1.0",
                    "dimensionOrder": ["REF_AREA", "INDICATOR", "SEX"],
                    "filters": {"REF_AREA": "UNICEF_ESA", "INDICATOR": "CME_MRY0T4"},
                },
                "shaped": {
                    "status": "resolved",
                    "timeColumn": "TIME_PERIOD",
                    "valueColumn": "OBS_VALUE",
                    "summary": {"distinctCounts": {"Sex": 2, "DATA_SOURCE": 2}},
                    "series": [
                        {"TIME_PERIOD": "2020", "OBS_VALUE": "1", "Sex": "Total", "DATA_SOURCE": "Survey 1"},
                        {"TIME_PERIOD": "2020", "OBS_VALUE": "2", "Sex": "Female", "DATA_SOURCE": "Survey 2"},
                    ],
                },
            },
            max_observations=5,
        )

        self.assertEqual(compact["status"], "not_a_single_series")

    async def test_location_resolution_expands_hierarchy_members_when_enabled(self) -> None:
        payload = _payload_with_subject_geo_and_time()
        policy = server.QueryDimensionPolicyEntry(
            name="location",
            role="geography",
            required_for_retrieval=True,
            priority=1,
            preferred_sources=[
                server.QueryDimensionSource(type="codelist", id="UNICEF/CL_GEO/1.0"),
                server.QueryDimensionSource(type="hierarchical_codelist", id="UNICEF/UNICEF_REPORTING_REGIONS"),
            ],
            allow_hierarchy_resolution=True,
            allow_member_expansion=True,
        )
        hierarchy = {
            "id": "UNICEF_REPORTING_REGIONS",
            "nodes": [
                {"id": "SA", "name": "South Asia", "parent_id": None, "children": ["AFG", "IND", "PAK"]},
                {"id": "AFG", "name": "Afghanistan", "parent_id": "SA", "children": []},
                {"id": "IND", "name": "India", "parent_id": "SA", "children": []},
                {"id": "PAK", "name": "Pakistan", "parent_id": "SA", "children": []},
            ],
        }

        with patch("server._get_hierarchical_codelist_detail", return_value=hierarchy):
            resolved = await server._resolve_coded_dimension_value("UNICEF,TEST_FLOW,1.0", payload, "South Asia", policy)

        self.assertEqual(resolved["dimension_id"], "REF_AREA")
        self.assertEqual(resolved["values"], ["AFG", "IND", "PAK"])
        self.assertEqual(resolved["matches"][0]["match_type"], "hierarchy_node")

    async def test_location_resolution_can_keep_hierarchy_node_without_member_expansion(self) -> None:
        payload = _payload_with_subject_geo_and_time()
        policy = server.QueryDimensionPolicyEntry(
            name="location",
            role="geography",
            required_for_retrieval=True,
            priority=1,
            preferred_sources=[
                server.QueryDimensionSource(type="codelist", id="UNICEF/CL_GEO/1.0"),
                server.QueryDimensionSource(type="hierarchical_codelist", id="UNICEF/UNICEF_REPORTING_REGIONS"),
            ],
            allow_hierarchy_resolution=True,
            allow_member_expansion=False,
        )
        hierarchy = {
            "id": "UNICEF_REPORTING_REGIONS",
            "nodes": [
                {"id": "SA", "name": "South Asia", "parent_id": None, "children": ["AFG", "IND"]},
                {"id": "AFG", "name": "Afghanistan", "parent_id": "SA", "children": []},
                {"id": "IND", "name": "India", "parent_id": "SA", "children": []},
            ],
        }

        with patch("server._get_hierarchical_codelist_detail", return_value=hierarchy):
            resolved = await server._resolve_coded_dimension_value("UNICEF,TEST_FLOW,1.0", payload, "SA", policy)

        self.assertEqual(resolved["values"], ["SA"])
        self.assertEqual(resolved["matches"][0]["id"], "SA")

    async def test_resolution_order_follows_policy_priority_not_hardcoded_names(self) -> None:
        payload = _payload_with_subject_geo_and_time()
        policy = server.QueryDimensionPolicyConfig(
            default_query_dimensions=[
                server.QueryDimensionPolicyEntry(
                    name="location",
                    role="geography",
                    required_for_retrieval=True,
                    priority=1,
                    preferred_sources=[server.QueryDimensionSource(type="codelist", id="UNICEF/CL_GEO/1.0")],
                ),
                server.QueryDimensionPolicyEntry(
                    name="subject",
                    role="subject",
                    required_for_retrieval=True,
                    priority=2,
                    preferred_sources=[server.QueryDimensionSource(type="codelist", id="UNICEF/CL_SUBJECT/1.0")],
                ),
                server.QueryDimensionPolicyEntry(
                    name="time",
                    role="time",
                    required_for_retrieval=True,
                    priority=3,
                ),
            ]
        )

        with patch("server._get_flow_structure", return_value=payload), patch(
            "server._query_dimension_policy_config", return_value=policy
        ):
            resolved = await server._resolve_query_dimension_inputs(
                "UNICEF,TEST_FLOW,1.0",
                {
                    "geography": "India",
                    "subject": "U5MR",
                    "time_range": "2020",
                },
            )

        self.assertEqual(resolved["_resolution_order"], ["location", "subject", "time"])
        self.assertEqual(resolved["location"]["dimension_id"], "REF_AREA")
        self.assertEqual(resolved["subject"]["dimension_id"], "SUBJECT")
        self.assertEqual(resolved["time"]["dimension_id"], "TIME_PERIOD")

    async def test_latest_time_range_maps_to_latest_observation_mode(self) -> None:
        payload = _payload_with_subject_geo_and_time()
        policy = server.QueryDimensionPolicyEntry(
            name="time",
            role="time",
            required_for_retrieval=True,
            priority=3,
        )

        resolved = await server._resolve_time_value("UNICEF,TEST_FLOW,1.0", payload, "latest", policy)

        self.assertIsNone(resolved["startPeriod"])
        self.assertIsNone(resolved["endPeriod"])
        self.assertTrue(resolved["useLatestObservation"])

    async def test_chart_time_range_maps_to_all_observations_mode(self) -> None:
        payload = _payload_with_subject_geo_and_time()
        policy = server.QueryDimensionPolicyEntry(
            name="time",
            role="time",
            required_for_retrieval=True,
            priority=3,
        )

        resolved = await server._resolve_time_value("UNICEF,TEST_FLOW,1.0", payload, "chart", policy)

        self.assertIsNone(resolved["startPeriod"])
        self.assertIsNone(resolved["endPeriod"])
        self.assertTrue(resolved["useAllObservations"])
        self.assertFalse(resolved["useLatestObservation"])

    async def test_time_range_uses_query_parameter_when_time_dimension_absent(self) -> None:
        payload = _payload_with_subject_geo_and_time()
        dimensions = payload["structure"]["dataStructures"]["dataStructure"]["TEST_DSD"]["dataStructureComponents"][
            "dimensionList"
        ]["dimensions"]
        payload["structure"]["dataStructures"]["dataStructure"]["TEST_DSD"]["dataStructureComponents"]["dimensionList"][
            "dimensions"
        ] = [dimension for dimension in dimensions if dimension["id"] != "TIME_PERIOD"]
        policy = server.QueryDimensionPolicyEntry(
            name="time",
            role="time",
            required_for_retrieval=True,
            priority=3,
        )

        resolved = await server._resolve_time_value("UNICEF,CME,1.0", payload, "1990:2024", policy)

        self.assertEqual(resolved["dimension_id"], "TIME_PERIOD")
        self.assertEqual(resolved["startPeriod"], "1990")
        self.assertEqual(resolved["endPeriod"], "2024")
        self.assertEqual(resolved["source"], {"type": "query_parameter", "id": "TIME_PERIOD"})

    async def test_compact_query_args_merges_filters_with_resolved_text_inputs(self) -> None:
        resolved = {
            "subject": {
                "role": "subject",
                "dimension_id": "INDICATOR",
                "values": ["CME_MRY0T4"],
            },
            "location": {
                "role": "geography",
                "dimension_id": "REF_AREA",
                "values": ["UNICEF_ESA"],
            },
            "time": {
                "role": "time",
                "startPeriod": "1990",
                "endPeriod": "2024",
                "useLatestObservation": False,
                "useAllObservations": False,
            },
            "_resolution_order": ["subject", "location", "time"],
        }

        with patch("server._resolve_query_dimension_inputs", return_value=resolved):
            filters, start_period, end_period, last_n, allow_unbounded = await server._compact_query_args(
                flowRef="UNICEF/CME/1.0",
                filters={"SEX": "_T"},
                subject="under-five mortality rate",
                location="Eastern and Southern Africa",
                time="1990:2024",
                extraFilters={"WEALTH_QUINTILE": "_T"},
            )

        self.assertEqual(
            filters,
            {
                "INDICATOR": ["CME_MRY0T4"],
                "REF_AREA": ["UNICEF_ESA"],
                "SEX": "_T",
                "WEALTH_QUINTILE": "_T",
            },
        )
        self.assertEqual(start_period, "1990")
        self.assertEqual(end_period, "2024")
        self.assertIsNone(last_n)
        self.assertFalse(allow_unbounded)

    async def test_compact_query_args_keeps_filters_only_path(self) -> None:
        filters, start_period, end_period, last_n, allow_unbounded = await server._compact_query_args(
            flowRef="UNICEF/CME/1.0",
            filters={"REF_AREA": "UNICEF_ESA", "INDICATOR": "CME_MRY0T4"},
            subject=None,
            location=None,
            time="latest",
            extraFilters={"SEX": "_T"},
        )

        self.assertEqual(filters, {"REF_AREA": "UNICEF_ESA", "INDICATOR": "CME_MRY0T4", "SEX": "_T"})
        self.assertIsNone(start_period)
        self.assertIsNone(end_period)
        self.assertEqual(last_n, 1)
        self.assertFalse(allow_unbounded)

    def test_codelist_key_supports_agency_id_version_format(self) -> None:
        self.assertEqual(server._codelist_key("UNICEF/CL_GEO/1.0"), "CL_GEO")

    def test_legacy_default_last_n_env_name_is_supported(self) -> None:
        with patch.dict(
            os.environ,
            {
                "SDMX_DEFAULT_LAST_N_OBSERVATIONS": "",
                "defaultLastNobservations": "FALSE",
            },
            clear=False,
        ):
            self.assertFalse(server._default_last_n_observations_enabled())


class TestSpellingEquivalents(unittest.TestCase):
    """BrE/AmE pairs collapse to the same match in _match_score."""

    def test_immunization_matches_immunisation_corpus(self) -> None:
        # AmE input, BrE corpus
        self.assertGreater(server._match_score("Immunisation coverage", "immunization"), 0)
        # And the reverse, just in case
        self.assertGreater(server._match_score("Immunization coverage", "immunisation"), 0)

    def test_practicing_open_defecation_matches_practising_phrase(self) -> None:
        text = "Proportion of population practising open defecation"
        self.assertGreater(server._match_score(text, "practicing open defecation"), 0)

    def test_defense_matches_defence(self) -> None:
        self.assertGreater(server._match_score("Ministry of Defence indicator", "defense"), 0)

    def test_unrelated_terms_still_score_zero(self) -> None:
        # Guardrail against false positives.
        self.assertEqual(server._match_score("Maternal mortality ratio", "immunisation"), 0)


class TestAmbiguousDimensionFallback(unittest.IsolatedAsyncioTestCase):
    """When no exact match, the resolver raises AmbiguousDimensionError carrying
    scored candidates instead of a hard ValueError."""

    def _subject_policy(self) -> "server.QueryDimensionPolicyEntry":
        return server.QueryDimensionPolicyEntry(
            name="subject",
            role="subject",
            required_for_retrieval=True,
            priority=2,
            preferred_sources=[
                server.QueryDimensionSource(type="codelist", id="UNICEF/CL_SUBJECT/1.0")
            ],
        )

    async def test_fuzzy_input_raises_ambiguous_with_candidates(self) -> None:
        payload = _payload_with_subject_geo_and_time()
        policy = self._subject_policy()

        with self.assertRaises(server.AmbiguousDimensionError) as ctx:
            await server._resolve_coded_dimension_value(
                "UNICEF,TEST_FLOW,1.0", payload, "mortality", policy
            )

        exc = ctx.exception
        self.assertEqual(exc.role, "subject")
        self.assertEqual(exc.dimension_id, "SUBJECT")
        self.assertEqual(exc.token, "mortality")
        # Both U5MR and NMR mention "mortality"; should be ranked, deduped by id.
        ids = [c["id"] for c in exc.candidates]
        self.assertIn("U5MR", ids)
        self.assertIn("NMR", ids)
        for cand in exc.candidates:
            self.assertIn("score", cand)
            self.assertGreater(cand["score"], 0)

    async def test_zero_candidate_input_still_raises_hard_valueerror(self) -> None:
        payload = _payload_with_subject_geo_and_time()
        policy = self._subject_policy()

        # Nothing in the CL_SUBJECT codelist contains "yoga" — no candidates,
        # the resolver falls through to ValueError as before.
        with self.assertRaises(ValueError) as ctx:
            await server._resolve_coded_dimension_value(
                "UNICEF,TEST_FLOW,1.0", payload, "yoga", policy
            )
        self.assertIn("Unable to resolve", str(ctx.exception))
        # Critically: must not be the ambiguous subclass.
        self.assertNotIsInstance(ctx.exception, server.AmbiguousDimensionError)


class TestFuzzyCandidatesHelper(unittest.TestCase):
    """_fuzzy_candidates_for_token gathers ranked, deduped candidates across
    a policy's flat sources."""

    def test_gathers_and_ranks_candidates(self) -> None:
        payload = _payload_with_subject_geo_and_time()
        policy = server.QueryDimensionPolicyEntry(
            name="subject",
            role="subject",
            required_for_retrieval=True,
            priority=2,
            preferred_sources=[
                server.QueryDimensionSource(type="codelist", id="UNICEF/CL_SUBJECT/1.0")
            ],
        )
        dim_id, candidates = server._fuzzy_candidates_for_token(payload, policy, "mortality")
        self.assertEqual(dim_id, "SUBJECT")
        self.assertGreaterEqual(len(candidates), 1)
        scores = [c["score"] for c in candidates]
        self.assertEqual(scores, sorted(scores, reverse=True))

    def test_returns_empty_when_nothing_scores(self) -> None:
        payload = _payload_with_subject_geo_and_time()
        policy = server.QueryDimensionPolicyEntry(
            name="subject",
            role="subject",
            required_for_retrieval=True,
            priority=2,
            preferred_sources=[
                server.QueryDimensionSource(type="codelist", id="UNICEF/CL_SUBJECT/1.0")
            ],
        )
        dim_id, candidates = server._fuzzy_candidates_for_token(payload, policy, "yoga")
        # dim_id may still resolve since the source exists; candidates must be empty.
        self.assertEqual(candidates, [])


class TestCompactToolAmbiguousResponse(unittest.IsolatedAsyncioTestCase):
    """The compact tool wrappers must convert AmbiguousDimensionError into a
    structured soft-fail response instead of letting it propagate as a tool error."""

    async def test_get_single_observation_returns_structured_candidates(self) -> None:
        from unittest.mock import AsyncMock, patch as _patch
        exc = server.AmbiguousDimensionError(
            policy_name="subject",
            role="subject",
            dimension_id="INDICATOR",
            token="mortality",
            candidates=[
                {"id": "U5MR", "name": "Under-five mortality rate", "score": 3},
                {"id": "NMR", "name": "Neonatal mortality rate", "score": 2},
            ],
        )
        with _patch("server._compact_query_args", new=AsyncMock(side_effect=exc)):
            result = await server.get_single_observation(
                flowRef="UNICEF/CME/1.0", subject="mortality"
            )
        self.assertEqual(result["status"], "ambiguous_subject")
        self.assertEqual(result["shape"], "single_observation")
        self.assertEqual(result["dimension"], "INDICATOR")
        self.assertEqual(result["input"], "mortality")
        self.assertEqual([c["id"] for c in result["candidates"]], ["U5MR", "NMR"])
        # Guidance must reference the disambiguation pattern so the model knows the next step.
        self.assertIn("filters=", result["assistant_guidance"])
        self.assertIn("INDICATOR", result["assistant_guidance"])


def _policy_subject_indicator_location_geo() -> "server.QueryDimensionPolicyConfig":
    """Policy whose subject maps to INDICATOR and location to REF_AREA."""
    return server.QueryDimensionPolicyConfig(
        auto_apply_total=server.AutoApplyTotalPolicy(enabled=False),
        default_query_dimensions=[
            server.QueryDimensionPolicyEntry(
                name="subject",
                role="subject",
                required_for_retrieval=True,
                priority=1,
                preferred_sources=[server.QueryDimensionSource(type="codelist", id="CL_INDICATOR")],
            ),
            server.QueryDimensionPolicyEntry(
                name="time",
                role="time",
                required_for_retrieval=True,
                priority=2,
            ),
            server.QueryDimensionPolicyEntry(
                name="location",
                role="geography",
                required_for_retrieval=True,
                priority=3,
                preferred_sources=[server.QueryDimensionSource(type="codelist", id="CL_GEO")],
            ),
        ],
    )


class TestPinnedFilterSatisfiesPolicy(unittest.IsolatedAsyncioTestCase):
    """Following the ambiguous-subject guidance must actually work.

    _compact_ambiguous tells callers to re-call with filters={'INDICATOR': '<id>'}.
    Doing so used to raise "subject must not be empty", because an omitted subject
    was still pushed through policy resolution as an empty string. See issue #84.
    """

    async def _compact_args(self, **kwargs):
        payload = _payload_with_total_dimensions()

        async def _fake_resolve_coded(flow_ref, structure, raw_value, policy):
            # Mirror the real resolver's empty-input guard (server.py), so a blank
            # value reaching it fails here exactly as it does in production.
            tokens = [part.strip() for part in str(raw_value).replace("+", ",").split(",") if part.strip()]
            if not tokens:
                raise ValueError(f"{policy.name} must not be empty.")
            # Only location should ever reach the resolver in these tests.
            return {
                "role": policy.role,
                "dimension_id": "REF_AREA",
                "value": "KEN",
                "values": None,
            }

        async def _fake_resolve_time(flow_ref, structure, raw_value, policy):
            return {"role": "time", "startPeriod": None, "endPeriod": None, "useLatestObservation": True}

        with patch(
            "server._query_dimension_policy_config",
            return_value=_policy_subject_indicator_location_geo(),
        ), patch("server._get_flow_structure", return_value=payload), patch(
            "server._resolve_coded_dimension_value", side_effect=_fake_resolve_coded
        ), patch("server._resolve_time_value", side_effect=_fake_resolve_time):
            return await server._compact_query_args(
                flowRef="UNICEF/IMMUNISATION/1.0",
                extraFilters=None,
                **kwargs,
            )

    async def test_pinned_indicator_with_location_text_does_not_raise(self) -> None:
        """The exact call the guidance tells callers to make."""
        filters, _, _, _, _ = await self._compact_args(
            filters={"INDICATOR": "IM_DTP3"},
            subject=None,
            location="Kenya",
            time="latest",
        )
        self.assertEqual(filters["INDICATOR"], "IM_DTP3")
        self.assertEqual(filters["REF_AREA"], "KEN")

    async def test_pinned_indicator_is_not_overwritten_by_resolution(self) -> None:
        filters, _, _, _, _ = await self._compact_args(
            filters={"INDICATOR": "IM_DTP3"},
            subject=None,
            location="Kenya",
            time="latest",
        )
        self.assertEqual(filters["INDICATOR"], "IM_DTP3")

    async def test_blank_subject_is_treated_as_absent(self) -> None:
        """Whitespace-only subject must not reach the coded resolver."""
        filters, _, _, _, _ = await self._compact_args(
            filters={"INDICATOR": "IM_DTP3"},
            subject="   ",
            location="Kenya",
            time="latest",
        )
        self.assertEqual(filters["INDICATOR"], "IM_DTP3")

    async def test_missing_required_input_without_pin_still_raises(self) -> None:
        """Dropping the subject entirely is still an error when nothing pins it."""
        with self.assertRaises(ValueError) as ctx:
            await self._compact_args(
                filters=None,
                subject=None,
                location="Kenya",
                time="latest",
            )
        self.assertIn("subject", str(ctx.exception))

    async def test_unrelated_pinned_filter_does_not_satisfy_subject(self) -> None:
        """A filter on some other dimension must not mask a missing subject."""
        with self.assertRaises(ValueError) as ctx:
            await self._compact_args(
                filters={"SEX": "_T"},
                subject=None,
                location="Kenya",
                time="latest",
            )
        self.assertIn("subject", str(ctx.exception))



if __name__ == "__main__":
    unittest.main()
