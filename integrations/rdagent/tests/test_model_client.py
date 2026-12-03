"""模型客户端的代理、凭据边界和流式完成合同。"""
import json
import os

import httpx
import pytest

from quantwitness_rdagent import model_client


def config(tmp_path):
    path = tmp_path / "model.env"
    path.write_text("MODEL=test-model\nAPI_KEY=test-secret\nBASE_URL=https://model.example/v1\nPROXY_URL=http://127.0.0.1:7890\n", encoding="utf-8")
    return path


def test_explicit_env_file_does_not_change_environment(tmp_path):
    path = config(tmp_path)
    before = dict(os.environ)
    assert model_client.public_config(path) == {"model": "test-model", "base_url": "https://model.example/v1"}
    assert dict(os.environ) == before
    path.write_text("MODEL=test\nAPI_KEY=test\nBASE_URL=https://model.example/v1\n", encoding="utf-8")
    with pytest.raises(model_client.ModelCallError, match="fields_missing"):
        model_client.public_config(path)


def test_proxy_stream_usage_and_no_automatic_retry(tmp_path, monkeypatch):
    seen = []
    factory = httpx.Client
    def handler(request):
        seen.append(request)
        payload = json.loads(request.content)
        assert payload["stream"] and not payload["store"]
        assert payload["max_output_tokens"] == 512
        assert request.headers["authorization"] == "Bearer test-secret"
        response = {"status": "completed", "model": "test-model", "usage": {"output_tokens": 8},
                    "output": [{"type": "message", "content": [{"type": "output_text", "text": "x = 1"}]}]}
        event = {"type": "response.completed", "response": response}
        return httpx.Response(200, headers={"content-type": "text/event-stream"},
                              text="data: " + json.dumps(event) + "\n\n")
    def client(**kwargs):
        assert kwargs["proxy"] == "http://127.0.0.1:7890"
        assert kwargs["trust_env"] is False
        assert kwargs["follow_redirects"] is False
        return factory(transport=httpx.MockTransport(handler), trust_env=False)
    monkeypatch.setattr(httpx, "Client", client)
    result = model_client._http_generate(model_client._config(config(tmp_path)), "只输出代码", 512)
    assert result == {"text": "x = 1", "usage": {"output_tokens": 8}, "model": "test-model"}
    assert len(seen) == 1


@pytest.mark.parametrize("kind", ["http_error", "incomplete", "disconnect"])
def test_errors_do_not_expose_credentials_or_partial_code(tmp_path, monkeypatch, kind):
    factory = httpx.Client
    count = []
    def handler(request):
        count.append(1)
        if kind == "http_error":
            return httpx.Response(401, text="test-secret")
        event = {"type": "response.incomplete" if kind == "incomplete" else "response.output_text.delta", "delta": "partial"}
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, text="data: " + json.dumps(event) + "\n\n")
    monkeypatch.setattr(httpx, "Client", lambda **kw: factory(transport=httpx.MockTransport(handler), trust_env=False))
    with pytest.raises(model_client.ModelCallError) as error:
        model_client._http_generate(model_client._config(config(tmp_path)), "prompt", 512)
    assert "test-secret" not in str(error.value)
    assert "partial" not in str(error.value)
    assert len(count) == 1

@pytest.mark.parametrize("maximum", [0, -1, 8193, True])
def test_reject_output_budget_before_config_or_network(maximum, monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("不应读取凭据或发送请求")
    monkeypatch.setattr(model_client, "_config", forbidden)
    with pytest.raises(model_client.ModelCallError, match="budget_invalid"):
        model_client.generate("unused.env", "prompt", maximum)

@pytest.mark.parametrize("explicit", [False, True])
def test_request_instructions_reach_http_without_environment_changes(tmp_path, monkeypatch, explicit):
    from types import SimpleNamespace
    path = config(tmp_path)
    with path.open("a", encoding="utf-8") as handle:
        handle.write("INSTRUCTIONS=env-must-not-control-task\n")
    monkeypatch.setattr(model_client, "os", SimpleNamespace(name="nt"))
    factory = httpx.Client
    seen = []
    instructions = "仅返回带出处的公式规格JSON，保留歧义。"
    def handler(request):
        payload = json.loads(request.content)
        seen.append(payload)
        assert payload["instructions"] == (instructions if explicit else model_client._CODE_INSTRUCTIONS)
        return httpx.Response(200, json={"status": "completed", "model": "test-model", "usage": {"output_tokens": 2},
            "output": [{"type": "message", "content": [{"type": "output_text", "text": "{}"}]}]})
    def client(**kwargs):
        assert kwargs["proxy"] == "http://127.0.0.1:7890"
        assert kwargs["trust_env"] is False
        return factory(transport=httpx.MockTransport(handler), trust_env=False)
    monkeypatch.setattr(httpx, "Client", client)
    before = dict(os.environ)
    if explicit:
        result = model_client.request_text(path, "归档材料", 512, instructions=instructions)
    else:
        result = model_client.generate(path, "固定公式", 512)
    assert result == {"text": "{}", "usage": {"output_tokens": 2}, "model": "test-model"}
    assert len(seen) == 1 and dict(os.environ) == before


def test_explicit_instructions_cross_windows_bridge_stdin(tmp_path, monkeypatch):
    from types import SimpleNamespace
    path = config(tmp_path)
    with path.open("a", encoding="utf-8") as handle:
        handle.write("WINDOWS_PYTHON=I:/env/python.exe\nWINDOWS_REPO=I:/repo\n")
    monkeypatch.setattr(model_client, "os", SimpleNamespace(name="posix"))
    calls = []
    instructions = "仅提取材料规则，不生成compute.py。"
    def run(argv, **kwargs):
        calls.append((argv, kwargs))
        request = json.loads(kwargs["input"])
        assert request["instructions"] == instructions
        assert request["prompt"] == "物理页4，第1行"
        assert request["max_output_tokens"] == 512
        assert "test-secret" not in kwargs["input"]
        assert argv[0] == "/mnt/i/env/python.exe"
        assert "env" not in kwargs
        return SimpleNamespace(returncode=0, stdout=json.dumps({"model": "test-model", "text": "{}", "usage": {}}))
    monkeypatch.setattr(model_client.subprocess, "run", run)
    before = dict(os.environ)
    assert model_client.request_text(path, "物理页4，第1行", 512, instructions=instructions)["text"] == "{}"
    assert len(calls) == 1 and dict(os.environ) == before


@pytest.mark.parametrize("instructions", [None, "", "  ", 1])
def test_invalid_task_instructions_stop_before_credentials(instructions, monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("任务指令无效时不得读取配置")
    monkeypatch.setattr(model_client, "_config", forbidden)
    with pytest.raises(model_client.ModelCallError, match="instructions_invalid"):
        model_client.request_text("unused.env", "prompt", 512, instructions=instructions)


@pytest.mark.parametrize("explicit", [False, True])
def test_windows_bridge_main_preserves_optional_instruction_default(monkeypatch, capsys, explicit):
    from io import StringIO
    request = {"env_path": "I:/private/model.env", "prompt": "prompt", "max_output_tokens": 512}
    if explicit:
        request["instructions"] = "输出规格JSON"
    seen = []
    def request_text(env_path, prompt, maximum, *, instructions):
        seen.append(instructions)
        return {"text": "{}", "model": "test-model", "usage": {}}
    monkeypatch.setattr(model_client, "request_text", request_text)
    monkeypatch.setattr(model_client.sys, "stdin", StringIO(json.dumps(request)))
    model_client.main()
    assert seen == [request.get("instructions", model_client._CODE_INSTRUCTIONS)]
    assert json.loads(capsys.readouterr().out)["text"] == "{}"


@pytest.mark.parametrize("maximum", [0, -1, 8193, True])
def test_text_request_rejects_invalid_budget_before_config(maximum, monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("预算无效不得读取配置")
    monkeypatch.setattr(model_client, "_config", forbidden)
    with pytest.raises(model_client.ModelCallError, match="budget_invalid"):
        model_client.request_text("unused.env", "prompt", maximum, instructions="输出JSON")


@pytest.mark.parametrize("standalone", [False, True])
def test_windows_bootstrap_accepts_both_source_layouts(tmp_path, monkeypatch, standalone):
    from types import SimpleNamespace
    import subprocess
    import sys
    root = tmp_path / "repo"
    module = root / ("integrations/rdagent/src/quantwitness_rdagent" if standalone else "research_pipeline/integrations/rdagent/src/quantwitness_rdagent")
    module.mkdir(parents=True)
    (module / "__init__.py").write_text("", encoding="utf-8")
    (module / "model_client.py").write_text('import json; print(json.dumps({"model":"test-model","text":"ok"}))', encoding="utf-8")
    monkeypatch.setattr(model_client, "os", SimpleNamespace(name="posix"))
    monkeypatch.setattr(model_client, "_config", lambda p: {"WINDOWS_PYTHON": sys.executable, "WINDOWS_REPO": str(root), "TIMEOUT_SECONDS": "5"})
    monkeypatch.setattr(model_client, "_linux_path", lambda p: p)
    assert model_client.request_text("fixture.env", "prompt", 10, instructions="仅测试导入")["text"] == "ok"
