import json
from types import SimpleNamespace
from unittest.mock import Mock, patch

import httpx
import openai
from django.test import SimpleTestCase, override_settings

from entsoe_api.agent import run_energy_agent
from entsoe_api.llm import EnergyModelClient, _response_input


def text_item(text="Done."):
    return SimpleNamespace(type="message", content=[SimpleNamespace(type="output_text", text=text)])


def tool_item(arguments='{"countries": ["PL"]}', name="render_chart", call_id="call_1"):
    return SimpleNamespace(type="function_call", arguments=arguments, name=name, call_id=call_id)


def response(*items, status="completed", reason=None):
    return SimpleNamespace(output=list(items), status=status, incomplete_details=SimpleNamespace(reason=reason))


@override_settings(OPENAI_API_KEY="test-key", OPENAI_CHAT_MODEL="gpt-6-luna", OPENAI_CHAT_REASONING_EFFORT="low")
class EnergyModelClientTests(SimpleTestCase):
    def setUp(self):
        patcher = patch("entsoe_api.llm.openai.OpenAI")
        self.sdk_class = patcher.start()
        self.addCleanup(patcher.stop)
        self.sdk = self.sdk_class.return_value
        self.sdk.responses.create.return_value = response(text_item())

    def test_requests_luna_without_server_storage(self):
        client = EnergyModelClient()
        result = client.create(system="Be concise", messages=[{"role": "user", "content": "Hi"}], max_tokens=4096)
        request = self.sdk.responses.create.call_args.kwargs
        self.assertEqual(request["model"], "gpt-6-luna")
        self.assertEqual(request["reasoning"], {"effort": "low"})
        self.assertEqual(request["max_output_tokens"], 4096)
        self.assertFalse(request["store"])
        self.assertEqual(request["include"], ["reasoning.encrypted_content"])
        self.assertEqual(result.content[0].text, "Done.")
        self.assertEqual(result.stop_reason, "end_turn")
        client.close()
        self.sdk.close.assert_called_once()

    def test_tool_schema_keeps_optional_arguments_and_forces_named_tool(self):
        tool = {"name": "analyze", "description": "Analyze", "input_schema": {
            "type": "object", "properties": {"country": {"type": "string"}},
        }}
        self.sdk.responses.create.return_value = response(tool_item(name="analyze"))
        result = EnergyModelClient().create(
            system="Analyze", messages=[{"role": "user", "content": "PL"}], max_tokens=4096,
            tools=[tool], tool_choice={"type": "tool", "name": "analyze"},
        )
        request = self.sdk.responses.create.call_args.kwargs
        self.assertEqual(request["tools"][0]["parameters"], tool["input_schema"])
        self.assertFalse(request["tools"][0]["strict"])
        self.assertEqual(request["tool_choice"], {"type": "function", "name": "analyze"})
        self.assertEqual(result.content[0].input, {"countries": ["PL"]})
        self.assertEqual(result.stop_reason, "tool_use")

    def test_cached_anthropic_conversation_is_translated(self):
        history = [
            {"role": "user", "content": "Plot PL solar"},
            {"role": "assistant", "content": [
                {"type": "text", "text": "Fetching"},
                {"type": "tool_use", "id": "toolu_old", "name": "render_chart", "input": {"countries": ["PL"]}},
            ]},
            {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "toolu_old", "content": '{"status":"chart_queued"}'}]},
        ]
        items = _response_input(history)
        self.assertEqual(items[1], {"role": "assistant", "content": "Fetching"})
        self.assertEqual(items[2]["call_id"], "toolu_old")
        self.assertEqual(json.loads(items[2]["arguments"]), {"countries": ["PL"]})
        self.assertEqual(items[3]["type"], "function_call_output")
        self.assertEqual(items[3]["call_id"], "toolu_old")

    def test_reasoning_replayed_with_function_results_and_retained_in_history(self):
        raw_reasoning = {"type": "reasoning", "id": "rs_1", "summary": [], "encrypted_content": "encrypted"}
        reasoning = Mock(type="reasoning")
        reasoning.model_dump.return_value = raw_reasoning
        self.sdk.responses.create.side_effect = [
            response(reasoning, tool_item(arguments='{"data_type":"generation","countries":["PL"],"start_utc":"2026-12-01T00:00:00Z","end_utc":"2026-12-02T00:00:00Z"}')),
            response(text_item("Here is your chart.")),
        ]
        result = run_energy_agent("Plot PL generation yesterday")
        self.assertEqual(len(result.charts), 1)
        self.assertEqual(result.text, "Here is your chart.")
        items = self.sdk.responses.create.call_args_list[1].kwargs["input"]
        self.assertEqual(items[1], raw_reasoning)
        self.assertEqual(items[2]["type"], "function_call")
        self.assertEqual(items[3]["type"], "function_call_output")
        self.assertEqual(result.new_messages[1]["content"][0]["item"], raw_reasoning)
        self.sdk.close.assert_called_once()

    def test_parallel_tool_calls_keep_matching_outputs(self):
        self.sdk.responses.create.side_effect = [response(
            tool_item(name="unknown_tool", call_id="call_1"),
            tool_item(name="another_unknown_tool", call_id="call_2"),
        ), response(text_item("Those tools are unsupported."))]
        run_energy_agent("Show data")
        items = self.sdk.responses.create.call_args_list[1].kwargs["input"]
        outputs = [item for item in items if item.get("type") == "function_call_output"]
        self.assertEqual([item["call_id"] for item in outputs], ["call_1", "call_2"])
        self.assertTrue(all("error" in json.loads(item["output"]) for item in outputs))

    def test_malformed_tool_arguments_are_not_executed(self):
        for arguments in ("invalid json", "[]", "null"):
            with self.subTest(arguments=arguments), patch("entsoe_api.agent.execute_tool") as execute:
                self.sdk.responses.create.return_value = response(tool_item(arguments=arguments))
                with self.assertRaisesMessage(ValueError, "arguments"):
                    run_energy_agent("Plot data")
                execute.assert_not_called()
        self.assertEqual(self.sdk.close.call_count, 3)

    def test_incomplete_output_raises_instead_of_returning_partial_tool_call(self):
        self.sdk.responses.create.return_value = response(tool_item(), status="incomplete", reason="max_output_tokens")
        with self.assertRaisesMessage(ValueError, "max_output_tokens"), patch("entsoe_api.agent.execute_tool") as execute:
            run_energy_agent("Plot data")
        execute.assert_not_called()
        self.sdk.close.assert_called_once()

    def test_refusal_is_returned_as_text(self):
        item = SimpleNamespace(type="message", content=[SimpleNamespace(type="refusal", refusal="Cannot help.")])
        self.sdk.responses.create.return_value = response(item)
        self.assertEqual(run_energy_agent("Request").text, "Cannot help.")

    def test_api_errors_are_safe_and_client_is_closed(self):
        request = httpx.Request("POST", "https://api.openai.com/v1/responses")
        errors = [
            openai.APIConnectionError(request=request),
            openai.RateLimitError("rate limit", response=httpx.Response(429, request=request), body=None),
            openai.AuthenticationError("invalid credential", response=httpx.Response(401, request=request), body=None),
        ]
        for error in errors:
            with self.subTest(error=type(error).__name__):
                self.sdk.responses.create.side_effect = error
                with self.assertRaisesMessage(ValueError, "OpenAI request failed"):
                    run_energy_agent("Hello")
        self.assertEqual(self.sdk.close.call_count, 3)

    @override_settings(OPENAI_API_KEY="")
    def test_missing_key_fails_before_network_request(self):
        with self.assertRaisesMessage(ValueError, "OPENAI_API_KEY"):
            run_energy_agent("Hello")
        self.sdk_class.assert_not_called()
