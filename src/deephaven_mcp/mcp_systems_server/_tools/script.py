"""Script Execution MCP Tools - Run Python Scripts and Manage Packages.

Provides MCP tools for executing code and managing packages in sessions:
- session_script_run: Execute Python scripts in a session
- session_pip_list: List installed Python packages

These tools work with both Community and Enterprise sessions.
"""

import logging
from typing import Annotated

import aiofiles
from mcp.server.mcpserver import Context, MCPServer
from pydantic import Field

from deephaven_mcp import queries
from deephaven_mcp._exception_utils import exception_summary
from deephaven_mcp._exceptions import BlockingDeadlineExceeded
from deephaven_mcp.mcp_systems_server._tools.shared import (
    get_session_from_context,
)

_LOGGER = logging.getLogger(__name__)


async def session_script_run(
    context: Context,
    id: str,
    script: str | None = None,
    script_path: str | None = None,
    timeout_seconds: Annotated[float | None, Field(gt=0)] = None,
) -> dict[str, object]:
    r"""
    MCP Tool: Execute a script on a specified Deephaven session.

    Executes a script on the specified Deephaven session and returns execution status. The script
    can be provided either as a string in the 'script' parameter or as a file path in the 'script_path'
    parameter. Exactly one of these parameters must be provided.

    Terminology Note:
    - 'Session' and 'worker' are interchangeable terms - both refer to a running Deephaven instance
    - 'Deephaven Community' and 'Deephaven Core' are interchangeable names for the same product
    - 'Deephaven Enterprise', 'Deephaven Core+', and 'Deephaven CorePlus' are interchangeable names for the same product
    - In Deephaven, "schema" and "meta table" refer to the same concept - the table's column definitions including names, types, and properties.
    - In Deephaven, "catalog" and "database" are interchangeable terms - the catalog is the database of available tables.
    - 'DHC' is shorthand for Deephaven Community (also called 'Core')
    - 'DHE' is shorthand for Deephaven Enterprise (also called 'Core+')

    AI Agent Usage:
    - Use 'script' parameter for inline script execution
    - Use 'script_path' parameter to execute scripts from files. The path is
      resolved on the machine running this MCP server (a relative path resolves
      against the server process's working directory) — if your file lives
      elsewhere, read it yourself and pass its contents via 'script'
    - Check 'success' field in response to verify execution completed without errors
    - Script executes in the session's environment with access to session state
    - Any tables or variables created will persist in the session for future use
    - Script language depends on the session's configured programming language
    - Set 'timeout_seconds' for scripts that might run long (e.g. reading a large table) so the
      call returns instead of blocking. A timeout only stops the wait: Deephaven cannot cancel a
      running script, so it keeps running on the server and later calls on that session may wait
      behind it. It ends only when it finishes or its worker is shut down

    Args:
        context (Context): The MCP context object.
        id (str): Fully qualified id of the session on which to execute the script
            ('type:system:name', as returned by sessions_list). This argument is required.
        script (str | None, optional): The script to execute. Defaults to None.
        script_path (str | None, optional): Path to a script file to execute. Defaults to None.
        timeout_seconds (float | None, optional): Seconds to wait for the script to finish
            (must be > 0). Covers script execution only, not connecting to the session.
            Defaults to None (wait indefinitely).

    Returns:
        dict: Structured result object with the following keys:
            - 'success' (bool): True if the script executed successfully, False otherwise.
            - 'id' (str, optional): The session id echoed back if successful.
            - 'error' (str, optional): Error message if execution failed. Omitted on success.
            - 'isError' (bool, optional): Present and True if this is an error response (i.e., success is False).

    Example Successful Response:
        {'success': True, 'id': 'community:community:local'}

    Example Error Responses:
        {'success': False, 'error': 'Must provide either script or script_path.', 'isError': True}
        {'success': False, 'error': 'Script execution failed: ...', 'isError': True}
        {'success': False, 'error': "Script on session 'community:community:local' did not finish within 30s. It is still running on the server: ...", 'isError': True}

    Example Usage:
        # Execute inline Python script
        Tool: session_script_run
        Parameters: {
            "id": "community:community:local",
            "script": "from deephaven import new_table\nfrom deephaven.column import int_col\nmy_table = new_table([int_col('ID', [1, 2, 3])])"
        }

        # Execute script from file
        Tool: session_script_run
        Parameters: {
            "id": "community:community:local",
            "script_path": "/path/to/analysis_script.py"
        }

        # Give up waiting after 30 seconds
        Tool: session_script_run
        Parameters: {
            "id": "enterprise:prod:analysis",
            "script": "t = db.historical_table('Market', 'Trades')",
            "timeout_seconds": 30
        }
    """
    _LOGGER.info(
        f"[mcp_systems_server:session_script_run] Invoked: id={id!r}, script={'<provided>' if script else None}, script_path={script_path!r}, timeout_seconds={timeout_seconds!r}"
    )
    result: dict[str, object] = {"success": False}
    try:
        _LOGGER.debug(
            f"[mcp_systems_server:session_script_run] Validating script parameters for session '{id}'"
        )
        if script is None:
            if script_path is None:
                _LOGGER.warning(
                    "[mcp_systems_server:session_script_run] No script or script_path provided. Returning error."
                )
                result["error"] = "Must provide either script or script_path."
                result["isError"] = True
                return result

            _LOGGER.info(
                f"[mcp_systems_server:session_script_run] Reading script from file: {script_path!r}"
            )
            _LOGGER.debug(
                f"[mcp_systems_server:session_script_run] Opening script file '{script_path}' for reading"
            )
            async with aiofiles.open(script_path) as f:
                script = await f.read()
            _LOGGER.debug(
                f"[mcp_systems_server:session_script_run] Successfully read {len(script)} characters from script file"
            )

        # Use helper to get session from context
        session = await get_session_from_context("session_script_run", context, id)
        _LOGGER.info(
            f"[mcp_systems_server:session_script_run] Session established for session: '{id}'"
        )

        _LOGGER.info(
            f"[mcp_systems_server:session_script_run] Executing script on session: '{id}'"
        )
        _LOGGER.debug(
            f"[mcp_systems_server:session_script_run] Script length: {len(script)} characters"
        )

        await session.run_script(script, timeout_seconds=timeout_seconds)

        _LOGGER.info(
            f"[mcp_systems_server:session_script_run] Script executed successfully on session: '{id}'"
        )
        result["success"] = True
        result["id"] = id
    except BlockingDeadlineExceeded:
        _LOGGER.warning(
            f"[mcp_systems_server:session_script_run] Script on session '{id}' exceeded timeout_seconds={timeout_seconds}; still running on the server"
        )
        result["error"] = (
            f"Script on session '{id}' did not finish within {timeout_seconds:g}s. "
            f"It is still running on the server: Deephaven cannot cancel a running "
            f"script, so it ends only when it finishes or the session's worker is "
            f"shut down. Until then, further scripts on this session may wait "
            f"behind it."
        )
        result["isError"] = True
    except Exception as e:
        _LOGGER.error(
            f"[mcp_systems_server:session_script_run] Failed for session: '{id}', error: {e!r}",
            exc_info=True,
        )
        result["error"] = (
            f"Script execution failed for session '{id}': {exception_summary(e)}"
        )
        result["isError"] = True
    return result


async def session_pip_list(context: Context, id: str) -> dict[str, object]:
    """MCP Tool: Retrieve installed pip packages as a TABULAR LIST from a Deephaven session.

    **Returns**: Package information formatted as TABULAR DATA with columns for package name and version.
    This tabular data should be displayed as a table to users for easy scanning of available libraries.

    Queries the specified Deephaven session for installed pip packages using importlib.metadata.
    Returns package names and versions for all Python packages available in the session's environment.

    Terminology Note:
    - 'Session' and 'worker' are interchangeable terms - both refer to a running Deephaven instance
    - 'Deephaven Community' and 'Deephaven Core' are interchangeable names for the same product
    - 'Deephaven Enterprise', 'Deephaven Core+', and 'Deephaven CorePlus' are interchangeable names for the same product
    - In Deephaven, "schema" and "meta table" refer to the same concept - the table's column definitions including names, types, and properties.
    - In Deephaven, "catalog" and "database" are interchangeable terms - the catalog is the database of available tables.
    - 'DHC' is shorthand for Deephaven Community (also called 'Core')
    - 'DHE' is shorthand for Deephaven Enterprise (also called 'Core+')

    Table Rendering:
    - **This tool returns TABULAR PACKAGE DATA that MUST be displayed as a table to users**
    - Each row represents one installed package
    - Columns: package (name), version
    - Present as a table for easy scanning of available libraries
    - Do NOT present package data as plain text or unstructured lists

    AI Agent Usage:
    - Use this to understand what libraries are available in a session before running scripts
    - Check 'packages' array for list of installed packages with names and versions
    - Useful for determining if specific libraries need to be installed before script execution
    - Essential for generating code that uses available libraries and avoiding import errors
    - Helps inform decisions about which libraries to use when multiple options are available

    Args:
        context (Context): The MCP context object.
        id (str): Fully qualified id of the session to query ('type:system:name',
            as returned by sessions_list).

    Returns:
        dict: Structured result object with the following keys:
            - 'success' (bool): True if the packages were retrieved successfully, False otherwise.
            - 'id' (str, optional): The session id echoed back if successful.
            - 'packages' (list[dict], optional): List of pip package dicts if successful. Each contains:
                - 'package' (str): Package name
                - 'version' (str): Package version
            - 'error' (str, optional): Error message if retrieval failed.
            - 'isError' (bool, optional): Present and True if this is an error response (i.e., success is False).

    Example Successful Response:
        {'success': True, 'id': 'community:community:local', 'packages': [{"package": "numpy", "version": "1.25.0"}, ...]}

    Example Error Response:
        {'success': False, 'error': "Failed to list pip packages for session '<id>': <ExceptionType>: <message>", 'isError': True}
    """
    _LOGGER.info(f"[mcp_systems_server:session_pip_list] Invoked for id: {id!r}")
    result: dict = {"success": False}
    try:
        # Use helper to get session from context
        session = await get_session_from_context("session_pip_list", context, id)
        _LOGGER.info(
            f"[mcp_systems_server:session_pip_list] Session established for session: '{id}'"
        )

        _LOGGER.debug(
            f"[mcp_systems_server:session_pip_list] Querying pip packages for session '{id}'"
        )
        arrow_table = await queries.get_pip_packages_table(session)
        _LOGGER.debug(
            f"[mcp_systems_server:session_pip_list] Retrieved pip packages table for session '{id}'"
        )
        _LOGGER.info(
            f"[mcp_systems_server:session_pip_list] Pip packages table retrieved successfully for session: '{id}'"
        )

        # Convert the Arrow table to a list of dicts
        packages: list[dict[str, str]] = []
        if arrow_table is not None:
            # Convert to pandas DataFrame for easy dict conversion
            df = arrow_table.to_pandas()
            raw_packages = df.to_dict(orient="records")
            # Validate and convert keys to lowercase
            packages = []
            for pkg in raw_packages:
                if (
                    not isinstance(pkg, dict)
                    or "Package" not in pkg
                    or "Version" not in pkg
                ):
                    raise ValueError(
                        "Malformed package data: missing 'Package' or 'Version' key"
                    )
                # Results should have lower case names.  The query had to use Upper case names to avoid invalid column names
                packages.append({"package": pkg["Package"], "version": pkg["Version"]})

        result["success"] = True
        result["id"] = id
        result["packages"] = packages
    except Exception as e:
        _LOGGER.error(
            f"[mcp_systems_server:session_pip_list] Failed for session: '{id}', error: {e!r}",
            exc_info=True,
        )
        result["error"] = (
            f"Failed to list pip packages for session '{id}': {exception_summary(e)}"
        )
        result["isError"] = True
    return result


def register_tools(server: MCPServer) -> None:
    """Register all script execution tools with the given MCP server.

    These tools are shared between the DHE and DHC servers.

    Args:
        server (MCPServer): The server to register tools with.
    """
    server.tool()(session_script_run)
    server.tool()(session_pip_list)
