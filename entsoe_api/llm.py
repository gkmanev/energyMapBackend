"""OpenAI Responses integration with compatibility for cached chat/tool messages."""

import json
from types import SimpleNamespace

import openai
from django.conf import settings


def _response_input(messages):
    """Translate stored messages, including conversations created before migration."""
    items = []
    for message in messages:
        role, content = message["role"], message["content"]
        if isinstance(content, str):
            items.append({"role": role, "content": content})
            continue
        for block in content:
            kind = block.get("type")
            if kind == "text":
                items.append({"role": role, "content": block["text"]})
            elif kind == "reasoning":
                items.append(block["item"])
            elif kind == "tool_use":
                items.append({
                    "type": "function_call", "call_id": block["id"],
                    "name": block["name"], "arguments": json.dumps(block["input"]),
                })
            elif kind == "tool_result":
                items.append({
                    "type": "function_call_output", "call_id": block["tool_use_id"],
                    "output": block["content"],
                })
    return items


class EnergyModelClient:
    """Keep the application message contract independent of the provider wire format."""

    def __init__(self):
        api_key = getattr(settings, "OPENAI_API_KEY", "")
        if not api_key:
            raise ValueError("OPENAI_API_KEY is not configured.")
        self.client = openai.OpenAI(
            api_key=api_key,
            timeout=float(getattr(settings, "OPENAI_CHAT_TIMEOUT", 60)),
            max_retries=1,
        )

    def close(self):
        self.client.close()

    def create(self, *, system, messages, max_tokens, tools=None, tool_choice=None):
        request = {
            "model": getattr(settings, "OPENAI_CHAT_MODEL", "gpt-6-luna"),
            "instructions": system,
            "input": _response_input(messages),
            "max_output_tokens": max_tokens,
            "reasoning": {"effort": getattr(settings, "OPENAI_CHAT_REASONING_EFFORT", "low")},
            "store": False,
            # Stateless requests must replay encrypted reasoning with tool results.
            "include": ["reasoning.encrypted_content"],
        }
        if tools:
            request["tools"] = [{
                "type": "function", "name": tool["name"],
                "description": tool["description"], "parameters": tool["input_schema"],
                # Preserve optional tool arguments; handlers validate them locally.
                "strict": False,
            } for tool in tools]
        if tool_choice:
            request["tool_choice"] = {"type": "function", "name": tool_choice["name"]}
        try:
            response = self.client.responses.create(**request)
        except openai.APIConnectionError as exc:
            raise ValueError("OpenAI request failed (connection error).") from exc
        except openai.RateLimitError as exc:
            raise ValueError("OpenAI request failed (rate limit).") from exc
        except openai.APIStatusError as exc:
            raise ValueError(f"OpenAI request failed (HTTP {exc.status_code}).") from exc

        if response.status != "completed":
            reason = getattr(response.incomplete_details, "reason", None) or response.status
            raise ValueError(f"OpenAI response was not completed ({reason}).")
        blocks = []
        for item in response.output:
            if item.type == "reasoning":
                blocks.append(SimpleNamespace(
                    type="reasoning", item=item.model_dump(mode="json", exclude_none=True),
                ))
            elif item.type == "function_call":
                try:
                    arguments = json.loads(item.arguments)
                except (ValueError, TypeError) as exc:
                    raise ValueError(f"OpenAI returned invalid arguments for {item.name}.") from exc
                if not isinstance(arguments, dict):
                    raise ValueError(f"OpenAI returned non-object arguments for {item.name}.")
                blocks.append(SimpleNamespace(type="tool_use", id=item.call_id, name=item.name, input=arguments))
            elif item.type == "message":
                for content in item.content:
                    if content.type == "output_text":
                        blocks.append(SimpleNamespace(type="text", text=content.text))
                    elif content.type == "refusal":
                        blocks.append(SimpleNamespace(type="text", text=content.refusal))
        if not blocks:
            raise ValueError("OpenAI returned no usable response.")
        return SimpleNamespace(
            content=blocks,
            stop_reason="tool_use" if any(block.type == "tool_use" for block in blocks) else "end_turn",
        )
