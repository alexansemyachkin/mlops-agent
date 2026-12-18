# Клиент LLM (OpenAI-совместимый API: vLLM локально или внешний провайдер).
# Отдаёт поток событий: ("token", текст) / ("tool_call", {...}) / ("usage", {...}).
import asyncio
import json

import openai

from app import settings


class LLMRetryable(Exception):
    """429 / 5xx / таймаут / обрыв соединения — можно повторить."""


class LLMFatal(Exception):
    """4xx кроме 429 — повтор не поможет."""


class OpenAILLM:
    def __init__(self):
        self.client = openai.AsyncOpenAI(base_url=settings.LLM_BASE_URL, api_key=settings.LLM_API_KEY, max_retries=0)

    async def stream(self, model, messages, tools, gen, timeout):
        kwargs = dict(model=model, messages=messages, stream=True, timeout=timeout,
                      stream_options={"include_usage": True},
                      temperature=gen["temperature"], top_p=gen["top_p"], max_tokens=gen["max_tokens"])
        if gen.get("seed") is not None:
            kwargs["seed"] = gen["seed"]
        if tools:
            kwargs["tools"] = tools
            kwargs["tool_choice"] = "auto"
        calls = {}
        try:
            stream = await self.client.chat.completions.create(**kwargs)
            async with stream:
                async for chunk in stream:
                    if chunk.usage:
                        yield "usage", {"in": chunk.usage.prompt_tokens, "out": chunk.usage.completion_tokens}
                    if not chunk.choices:
                        continue
                    delta = chunk.choices[0].delta
                    if delta.content:
                        yield "token", delta.content
                    for tc in delta.tool_calls or []:
                        c = calls.setdefault(tc.index, {"id": None, "name": "", "arguments": ""})
                        if tc.id:
                            c["id"] = tc.id
                        if tc.function and tc.function.name:
                            c["name"] += tc.function.name
                        if tc.function and tc.function.arguments:
                            c["arguments"] += tc.function.arguments
                        yield "tool_delta", None
        except (openai.RateLimitError, openai.APITimeoutError, openai.APIConnectionError, openai.InternalServerError) as e:
            raise LLMRetryable(f"{type(e).__name__}: {str(e)[:200]}")
        except openai.APIStatusError as e:
            if e.status_code >= 500:
                raise LLMRetryable(f"status {e.status_code}")
            raise LLMFatal(f"status {e.status_code}: {str(e)[:200]}")
        for i in sorted(calls):
            c = calls[i]
            yield "tool_call", {"id": c["id"] or f"call_{i}", "name": c["name"], "arguments": c["arguments"]}

    async def ping(self):
        r = await self.client.models.list(timeout=5)
        return [m.id for m in r.data]


_llm = None
_sem = None


def get_llm():
    global _llm
    if _llm is None:
        _llm = OpenAILLM()
    return _llm


def set_llm(llm):
    # для тестов: подмена провайдера имитатором
    global _llm
    _llm = llm


def get_semaphore(n):
    global _sem
    if _sem is None:
        _sem = asyncio.Semaphore(n)
    return _sem


def dumps(x):
    return json.dumps(x, ensure_ascii=False)
