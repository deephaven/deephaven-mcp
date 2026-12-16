import asyncio
import importlib
import os
import sys
import types
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from mcp.server.mcpserver import Context
from starlette.requests import Request


def test_all_exports(monkeypatch):
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    assert hasattr(mcp_mod, "mcp_server")
    assert "mcp_server" in mcp_mod.__all__


def test_env_var_required(monkeypatch):
    # Remove INKEEP_API_KEY if present
    monkeypatch.delenv("INKEEP_API_KEY", raising=False)
    # Remove module from sys.modules to force reload
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    with pytest.raises(RuntimeError) as excinfo:
        importlib.import_module("deephaven_mcp.mcp_docs_server._mcp")
    assert "INKEEP_API_KEY environment variable must be set" in str(excinfo.value)


def test_mcp_server_and_docs_chat(monkeypatch):
    # Set INKEEP_API_KEY so import works
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    mod = importlib.import_module("deephaven_mcp.mcp_docs_server._mcp")
    from mcp.server.mcpserver import MCPServer

    assert hasattr(mod, "mcp_server")
    assert isinstance(mod.mcp_server, MCPServer)
    # Check __all__
    assert hasattr(mod, "__all__")
    assert "mcp_server" in mod.__all__


import asyncio


class DummyOpenAIClient:
    def __init__(self, response=None, exc=None):
        self.response = response
        self.exc = exc
        self.last_system_prompts = None

    async def chat(self, prompt, history=None, system_prompts=None, **kwargs):
        self.last_system_prompts = system_prompts
        if self.exc:
            raise self.exc
        return self.response

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        pass  # No cleanup needed for dummy client


def create_mock_context(inkeep_client):
    """Create a mock context that matches MCPServer's context.request_context.lifespan_context structure."""

    class MockLifespanContext:
        def __init__(self, data):
            self._data = data

        def __getitem__(self, key):
            return self._data[key]

    class MockRequestContext:
        def __init__(self, lifespan_data):
            self.lifespan_context = MockLifespanContext(lifespan_data)

    class MockContext:
        def __init__(self, lifespan_data):
            self.request_context = MockRequestContext(lifespan_data)

    return MockContext({"inkeep_client": inkeep_client})


@pytest.mark.asyncio
async def test_docs_chat_programming_language(monkeypatch):
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    dummy_client = DummyOpenAIClient(response="lang!")

    # Mock OpenAI client creation to return our dummy client
    with patch(
        "deephaven_mcp.mcp_docs_server._mcp.OpenAIClient", return_value=dummy_client
    ):
        result = await mcp_mod.docs_chat(
            context={}, prompt="language?", history=None, programming_language="groovy"
        )
        assert result == {"success": True, "response": "lang!"}
        prompts = dummy_client.last_system_prompts
        assert any(
            "Worker environment: Programming language: groovy" in p for p in prompts
        )


@pytest.mark.asyncio
async def test_docs_chat_programming_language_invalid(monkeypatch):
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    dummy_client = DummyOpenAIClient(response="should not matter")

    # Mock OpenAI client creation (though it won't be called due to early validation error)
    with patch(
        "deephaven_mcp.mcp_docs_server._mcp.OpenAIClient", return_value=dummy_client
    ):
        result = await mcp_mod.docs_chat(
            context={}, prompt="language?", history=None, programming_language="java"
        )
        assert result["success"] is False
        assert "Unsupported programming language: java" in result["error"]
        assert result["isError"] is True


@pytest.mark.asyncio
async def test_docs_chat_success(monkeypatch):
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    # Create mock client
    mock_client = DummyOpenAIClient(response="Hello from docs!")

    # Mock OpenAI client creation to return our mock client
    with patch(
        "deephaven_mcp.mcp_docs_server._mcp.OpenAIClient", return_value=mock_client
    ):
        result = await mcp_mod.docs_chat(
            context={},
            prompt="hi",
            history=[{"role": "user", "content": "hi"}],
            programming_language=None,
        )
        assert result == {"success": True, "response": "Hello from docs!"}


@pytest.mark.asyncio
async def test_docs_chat_with_core_version(monkeypatch):
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    dummy_client = DummyOpenAIClient(response="core!")

    with patch(
        "deephaven_mcp.mcp_docs_server._mcp.OpenAIClient", return_value=dummy_client
    ):
        result = await mcp_mod.docs_chat(
            context={},
            prompt="core version?",
            history=None,
            deephaven_core_version="0.39.0",
            programming_language=None,
        )
        assert result == {"success": True, "response": "core!"}
        prompts = dummy_client.last_system_prompts
        assert any("Deephaven Community Core version: 0.39.0" in p for p in prompts)
        assert any("helpful assistant" in p for p in prompts)


@pytest.mark.asyncio
async def test_docs_chat_with_enterprise_version(monkeypatch):
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    dummy_client = DummyOpenAIClient(response="enterprise!")

    with patch(
        "deephaven_mcp.mcp_docs_server._mcp.OpenAIClient", return_value=dummy_client
    ):
        result = await mcp_mod.docs_chat(
            context={},
            prompt="enterprise version?",
            history=None,
            deephaven_enterprise_version="1.2.3",
            programming_language=None,
        )
        assert result == {"success": True, "response": "enterprise!"}
        prompts = dummy_client.last_system_prompts
        assert any("Deephaven Core+ (Enterprise) version: 1.2.3" in p for p in prompts)
        assert any("helpful assistant" in p for p in prompts)


@pytest.mark.asyncio
async def test_docs_chat_with_both_versions(monkeypatch):
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    dummy_client = DummyOpenAIClient(response="both!")

    with patch(
        "deephaven_mcp.mcp_docs_server._mcp.OpenAIClient", return_value=dummy_client
    ):
        result = await mcp_mod.docs_chat(
            context={},
            prompt="both?",
            history=None,
            deephaven_core_version="0.39.0",
            deephaven_enterprise_version="1.2.3",
            programming_language=None,
        )
        assert result == {"success": True, "response": "both!"}
        prompts = dummy_client.last_system_prompts
        assert any("Deephaven Community Core version: 0.39.0" in p for p in prompts)
        assert any("Deephaven Core+ (Enterprise) version: 1.2.3" in p for p in prompts)
        assert any("helpful assistant" in p for p in prompts)


@pytest.mark.asyncio
async def test_docs_chat_with_neither_version(monkeypatch):
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    dummy_client = DummyOpenAIClient(response="no version!")

    with patch(
        "deephaven_mcp.mcp_docs_server._mcp.OpenAIClient", return_value=dummy_client
    ):
        result = await mcp_mod.docs_chat(
            context={}, prompt="no version?", history=None, programming_language=None
        )
        assert result == {"success": True, "response": "no version!"}
        prompts = dummy_client.last_system_prompts
        # Only the base system prompt should be present
        assert any("helpful assistant" in p for p in prompts)
        assert not any(
            "Core version" in p or "Core+ (Enterprise) version" in p for p in prompts
        )


@pytest.mark.asyncio
async def test_health_check_direct(monkeypatch):
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    mod = importlib.import_module("deephaven_mcp.mcp_docs_server._mcp")
    # Minimal ASGI scope for Request
    scope = {"type": "http", "method": "GET", "path": "/health"}
    req = Request(scope)
    resp = await mod.health_check(req)
    assert resp.status_code == 200
    assert resp.body == b'{"status":"ok"}'


@pytest.mark.asyncio
async def test_docs_chat_error(monkeypatch):
    from deephaven_mcp.openai import OpenAIClientError

    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    # Create dummy client that raises
    dummy_client = DummyOpenAIClient(exc=OpenAIClientError("fail!"))

    with patch(
        "deephaven_mcp.mcp_docs_server._mcp.OpenAIClient", return_value=dummy_client
    ):
        result = await mcp_mod.docs_chat(
            context={}, prompt="fail", history=None, programming_language=None
        )
        assert result["success"] is False
        assert "OpenAIClientError: fail!" in result["error"]
        assert result["isError"] is True


@pytest.mark.asyncio
async def test_docs_chat_generic_exception(monkeypatch):
    """Test docs_chat handles generic (non-OpenAIClientError) exceptions."""
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    # Create dummy client that raises a generic exception
    dummy_client = DummyOpenAIClient(exc=ValueError("Generic error!"))

    with patch(
        "deephaven_mcp.mcp_docs_server._mcp.OpenAIClient", return_value=dummy_client
    ):
        result = await mcp_mod.docs_chat(
            context={}, prompt="fail", history=None, programming_language=None
        )
        assert result["success"] is False
        assert "ValueError: Generic error!" in result["error"]
        assert result["isError"] is True


@pytest.mark.asyncio
async def test_app_lifespan_cleanup_exception(monkeypatch):
    """Test app_lifespan context manager yields empty context and handles startup/shutdown."""
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    with patch("deephaven_mcp.mcp_docs_server._mcp._LOGGER") as mock_logger:
        # Test the app_lifespan context manager
        async with mcp_mod.app_lifespan(None) as context:
            # Context should be empty since we create clients per-request
            assert context == {}

        # Verify startup and shutdown logging
        mock_logger.info.assert_called()


@pytest.mark.asyncio
async def test_app_lifespan_successful_cleanup(monkeypatch):
    """Test app_lifespan logs startup and shutdown messages."""
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    with patch("deephaven_mcp.mcp_docs_server._mcp._LOGGER") as mock_logger:
        # Test the app_lifespan context manager
        async with mcp_mod.app_lifespan(None) as context:
            # Context should be empty since we create clients per-request
            assert context == {}

        # Verify that startup and shutdown logging occurred
        mock_logger.info.assert_called()


def test_log_asyncio_runtime_error_handling(monkeypatch):
    """Test _log_asyncio_and_thread_state RuntimeError handling for coverage."""
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    # Mock asyncio.get_running_loop to raise RuntimeError (no event loop)
    with patch("asyncio.get_running_loop", side_effect=RuntimeError("No event loop")):
        with patch("deephaven_mcp.mcp_docs_server._mcp._LOGGER") as mock_logger:
            # Call the helper function that should handle the RuntimeError
            mcp_mod._log_asyncio_and_thread_state("test")

            # Verify info message was logged for no event loop
            mock_logger.info.assert_any_call(
                "[mcp_docs_server:_log_asyncio_and_thread_state] No asyncio event loop running during test"
            )


def test_log_asyncio_shutdown_non_daemon_thread_warning(monkeypatch):
    """Test _log_asyncio_and_thread_state warns about non-daemon threads at shutdown."""
    import threading

    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    # Create a real non-daemon thread that stays alive during the call
    barrier = threading.Barrier(2)
    done = threading.Event()

    def _worker():
        barrier.wait()
        done.wait()

    t = threading.Thread(target=_worker, name="LeakedThread", daemon=False)
    t.start()
    try:
        barrier.wait(timeout=5)  # ensure thread is running before we log
        assert not barrier.broken, "Barrier timed out; worker thread did not start"
        with patch("deephaven_mcp.mcp_docs_server._mcp._LOGGER") as mock_logger:
            mcp_mod._log_asyncio_and_thread_state("shutdown")
        warning_calls = [str(c) for c in mock_logger.warning.call_args_list]
        assert any(
            "LeakedThread" in c and "potential resource leak" in c
            for c in warning_calls
        )
    finally:
        done.set()
        t.join(timeout=5)
        assert (
            not t.is_alive()
        ), "Worker thread did not terminate; may leak into subsequent tests"


@pytest.mark.asyncio
async def test_app_lifespan_exception_in_context(monkeypatch):
    """Test app_lifespan exception handling during context execution."""
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    with patch("deephaven_mcp.mcp_docs_server._mcp._LOGGER") as mock_logger:
        # Test exception handling in the context manager
        # With except* syntax, individual exceptions are wrapped in ExceptionGroup
        with pytest.raises(ExceptionGroup) as exc_info:
            async with mcp_mod.app_lifespan(None) as context:
                # Raise an exception inside the context
                raise ValueError("Test exception in context")

        # Verify the ExceptionGroup contains our ValueError
        assert len(exc_info.value.exceptions) == 1
        assert isinstance(exc_info.value.exceptions[0], ValueError)
        assert str(exc_info.value.exceptions[0]) == "Test exception in context"

        # Verify exception was logged with new exception group format
        mock_logger.error.assert_any_call(
            "[mcp_docs_server:app_lifespan] Unexpected exception type ValueError: Test exception in context"
        )


@pytest.mark.asyncio
async def test_app_lifespan_anyio_closed_resource_error(monkeypatch):
    """Test app_lifespan handling of anyio.ClosedResourceError."""
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import anyio

    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    with patch("deephaven_mcp.mcp_docs_server._mcp._LOGGER") as mock_logger:
        with pytest.raises(ExceptionGroup) as exc_info:
            async with mcp_mod.app_lifespan(None) as context:
                raise anyio.ClosedResourceError("Stream closed")

        # Verify the ExceptionGroup contains our ClosedResourceError
        assert len(exc_info.value.exceptions) == 1
        assert isinstance(exc_info.value.exceptions[0], anyio.ClosedResourceError)

        # Verify ClosedResourceError is logged at DEBUG level (client disconnect)
        mock_logger.debug.assert_any_call(
            "[mcp_docs_server:app_lifespan] This indicates a client disconnected early (expected behavior)"
        )


@pytest.mark.asyncio
async def test_app_lifespan_cancelled_error_handling(monkeypatch):
    """Test app_lifespan handling of CancelledError via except* asyncio.CancelledError.

    anyio wraps exceptions from task groups in BaseExceptionGroup, which can contain
    CancelledError. The except* asyncio.CancelledError handler catches this, logs at
    WARNING, and re-raises. A bare CancelledError raised inside the lifespan context
    is wrapped by the except* machinery into a BaseExceptionGroup on re-raise.
    """
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    with patch("deephaven_mcp.mcp_docs_server._mcp._LOGGER") as mock_logger:
        with pytest.raises(BaseExceptionGroup) as exc_info:
            async with mcp_mod.app_lifespan(None) as context:
                raise asyncio.CancelledError("Task canceled")

        # Verify the BaseExceptionGroup contains a CancelledError
        assert any(
            isinstance(e, asyncio.CancelledError) for e in exc_info.value.exceptions
        )

        # Verify logged at WARNING (not error) by the except* asyncio.CancelledError handler
        calls = [str(c) for c in mock_logger.warning.call_args_list]
        assert any("canceled" in c.lower() for c in calls)


@pytest.mark.asyncio
async def test_app_lifespan_connection_error(monkeypatch):
    """Test app_lifespan handling of ConnectionError."""
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    with patch("deephaven_mcp.mcp_docs_server._mcp._LOGGER") as mock_logger:
        with pytest.raises(ExceptionGroup) as exc_info:
            async with mcp_mod.app_lifespan(None) as context:
                raise ConnectionError("Connection failed")

        # Verify the ExceptionGroup contains our ConnectionError
        assert len(exc_info.value.exceptions) == 1
        assert isinstance(exc_info.value.exceptions[0], ConnectionError)

        # Verify specific error message for ConnectionError (line 380-382)
        mock_logger.error.assert_any_call(
            "[mcp_docs_server:app_lifespan] This indicates a connection or system-level error during server operation"
        )


@pytest.mark.asyncio
async def test_app_lifespan_os_error(monkeypatch):
    """Test app_lifespan handling of OSError."""
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    with patch("deephaven_mcp.mcp_docs_server._mcp._LOGGER") as mock_logger:
        with pytest.raises(ExceptionGroup) as exc_info:
            async with mcp_mod.app_lifespan(None) as context:
                raise OSError("System error")

        # Verify the ExceptionGroup contains our OSError
        assert len(exc_info.value.exceptions) == 1
        assert isinstance(exc_info.value.exceptions[0], OSError)

        # Verify specific error message for OSError (line 380-382)
        mock_logger.error.assert_any_call(
            "[mcp_docs_server:app_lifespan] This indicates a connection or system-level error during server operation"
        )


@pytest.mark.asyncio
async def test_app_lifespan_timeout_error_handling(monkeypatch):
    """Test app_lifespan handling of TimeoutError (line 384)."""
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    # Now that TimeoutError is checked before OSError, we can test it properly
    with patch("deephaven_mcp.mcp_docs_server._mcp._LOGGER") as mock_logger:
        with pytest.raises(ExceptionGroup) as exc_info:
            async with mcp_mod.app_lifespan(None) as context:
                # Raise a real TimeoutError
                raise TimeoutError("Operation timed out")

        # Verify the ExceptionGroup contains our TimeoutError
        assert len(exc_info.value.exceptions) == 1
        assert isinstance(exc_info.value.exceptions[0], TimeoutError)

        # Check that the specific TimeoutError message was logged (line 379-381)
        mock_logger.error.assert_any_call(
            "[mcp_docs_server:app_lifespan] This indicates an operation timed out during server operation"
        )


@pytest.mark.asyncio
async def test_app_lifespan_diagnostic_logging_exception(monkeypatch):
    """Test app_lifespan handling when diagnostic logging fails (lines 405-406)."""
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    with patch("deephaven_mcp.mcp_docs_server._mcp._LOGGER") as mock_logger:
        # Mock log_process_state to raise an exception during diagnostic logging in except* block only
        with (
            patch("deephaven_mcp._logging.log_process_state") as mock_log_process,
            patch(
                "deephaven_mcp.mcp_docs_server._mcp._log_asyncio_and_thread_state"
            ) as mock_log_asyncio,
        ):
            # Set up the mock to work during startup and shutdown, but fail during exception handling
            def side_effect_func(*args, **kwargs):
                # Check if 'exception_group_time' is in any of the arguments
                if (
                    "exception_group_time" in args
                    or "exception_group_time" in kwargs.values()
                ):
                    raise Exception("Diagnostic failed")
                return None  # Work normally for startup and shutdown

            mock_log_process.side_effect = side_effect_func
            mock_log_asyncio.side_effect = side_effect_func

            with pytest.raises(ExceptionGroup) as exc_info:
                async with mcp_mod.app_lifespan(None) as context:
                    raise ValueError("Test exception")

            # Verify the ExceptionGroup contains our ValueError
            assert len(exc_info.value.exceptions) == 1
            assert isinstance(exc_info.value.exceptions[0], ValueError)

            # Check that diagnostic logging failure was handled (lines 405-406)
            mock_logger.error.assert_any_call(
                "[mcp_docs_server:app_lifespan] Failed to log diagnostic state: Diagnostic failed"
            )


@pytest.mark.asyncio
async def test_dependency_version_logging_exception(monkeypatch):
    """Test dependency version logging exception handling for coverage."""
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    # Mock the import statement inside the try block to raise an exception (lines 279-280)
    original_import = __builtins__["__import__"]

    def mock_import(name, *args, **kwargs):
        if name == "uvicorn":
            raise ImportError("Uvicorn module not found")
        return original_import(name, *args, **kwargs)

    with patch("builtins.__import__", side_effect=mock_import):
        with patch("deephaven_mcp.mcp_docs_server._mcp._LOGGER") as mock_logger:
            # Test the lifespan function which contains the dependency version logging
            async with mcp_mod.app_lifespan(None) as context:
                assert context == {}

            # Verify warning was logged for dependency version failure
            mock_logger.warning.assert_any_call(
                "[mcp_docs_server:app_lifespan] Could not get dependency versions: Uvicorn module not found"
            )


@pytest.mark.asyncio
async def test_docs_chat_cancelled_error(monkeypatch):
    """Test docs_chat handles CancelledError (client disconnect) with WARNING log and re-raise."""
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    dummy_client = DummyOpenAIClient(exc=asyncio.CancelledError())

    with (
        patch("deephaven_mcp.mcp_docs_server._mcp._LOGGER") as mock_logger,
        patch(
            "deephaven_mcp.mcp_docs_server._mcp.OpenAIClient", return_value=dummy_client
        ),
    ):
        with pytest.raises(asyncio.CancelledError):
            await mcp_mod.docs_chat(context={}, prompt="test", history=None)

        # Verify logged at WARNING (not error/exception) with elapsed time
        calls = mock_logger.warning.call_args_list
        cancel_calls = [c for c in calls if "canceled" in c.args[0].lower()]
        assert len(cancel_calls) == 1
        assert "after" in cancel_calls[0].args[0]
        assert "client disconnected" in cancel_calls[0].args[0]


@pytest.mark.asyncio
async def test_docs_chat_closed_resource_error(monkeypatch):
    """Test docs_chat handles ClosedResourceError wrapped in OpenAIClientError with WARNING log.

    OpenAIClient.chat() wraps all non-BaseException errors (including ClosedResourceError)
    into OpenAIClientError. docs_chat detects this via __cause__ and logs at WARNING.
    """
    import anyio

    from deephaven_mcp.openai import OpenAIClientError

    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    # Simulate how OpenAIClient actually wraps ClosedResourceError
    cause = anyio.ClosedResourceError()
    wrapped = OpenAIClientError(f"Unexpected error: {cause}")
    wrapped.__cause__ = cause
    dummy_client = DummyOpenAIClient(exc=wrapped)

    with (
        patch("deephaven_mcp.mcp_docs_server._mcp._LOGGER") as mock_logger,
        patch(
            "deephaven_mcp.mcp_docs_server._mcp.OpenAIClient", return_value=dummy_client
        ),
    ):
        result = await mcp_mod.docs_chat(context={}, prompt="test", history=None)

        assert result["success"] is False
        assert result["error"].startswith("OpenAIClientError:")
        assert result["isError"] is True

        # Verify logged at WARNING (closed-resource cause detected via __cause__)
        calls = mock_logger.warning.call_args_list
        closed_calls = [c for c in calls if "transport closed" in c.args[0].lower()]
        assert len(closed_calls) == 1
        assert "after" in closed_calls[0].args[0]


@pytest.mark.asyncio
async def test_docs_chat_timeout_error(monkeypatch):
    """Test docs_chat handles TimeoutError wrapped in OpenAIClientError with ERROR log.

    OpenAIClient.chat() wraps all non-BaseException errors (including TimeoutError)
    into OpenAIClientError. docs_chat detects this via __cause__ and logs at ERROR.
    """
    from deephaven_mcp.openai import OpenAIClientError

    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    # Simulate how OpenAIClient actually wraps TimeoutError
    cause = TimeoutError("Request timed out")
    wrapped = OpenAIClientError(f"Unexpected error: {cause}")
    wrapped.__cause__ = cause
    dummy_client = DummyOpenAIClient(exc=wrapped)

    with (
        patch("deephaven_mcp.mcp_docs_server._mcp._LOGGER") as mock_logger,
        patch(
            "deephaven_mcp.mcp_docs_server._mcp.OpenAIClient", return_value=dummy_client
        ),
    ):
        result = await mcp_mod.docs_chat(context={}, prompt="test", history=None)

        assert result["success"] is False
        assert result["error"].startswith("OpenAIClientError:")
        assert result["isError"] is True

        # Verify logged at ERROR level (timeout cause detected via __cause__)
        calls = mock_logger.error.call_args_list
        timeout_calls = [c for c in calls if "timed out" in c.args[0]]
        assert len(timeout_calls) == 1
        assert "after" in timeout_calls[0].args[0]


@pytest.mark.asyncio
async def test_docs_chat_session_id_exception(monkeypatch):
    """Test docs_chat handles session ID exceptions with special logging (line 858)."""
    monkeypatch.setenv("INKEEP_API_KEY", "dummy-key")
    sys.modules.pop("deephaven_mcp.mcp_docs_server._mcp", None)
    import deephaven_mcp.mcp_docs_server._mcp as mcp_mod

    session_error = Exception("No valid session ID provided")
    dummy_client = DummyOpenAIClient(exc=session_error)

    with (
        patch("deephaven_mcp.mcp_docs_server._mcp._LOGGER") as mock_logger,
        patch(
            "deephaven_mcp.mcp_docs_server._mcp.OpenAIClient", return_value=dummy_client
        ),
    ):
        result = await mcp_mod.docs_chat(context={}, prompt="test", history=None)

        assert not result["success"]
        assert "No valid session ID provided" in result["error"]

        # Check that the special log message was recorded and also that the generic one was called right after.
        # Messages now include elapsed time so we match on content rather than exact string.
        calls = mock_logger.exception.call_args_list
        assert len(calls) == 2
        assert "SESSION ERROR" in calls[0].args[0]
        assert "No valid session ID provided" in calls[0].args[0]
        assert "shared session store" in calls[0].args[0]
        assert "Unexpected error" in calls[1].args[0]
        assert "No valid session ID provided" in calls[1].args[0]
