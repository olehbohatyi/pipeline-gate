"""The MCP server over the files of one case: ``python server.py <root>``."""

import sys
from pathlib import Path

from spark_gate_mcp.server import build_server

if __name__ == "__main__":
    build_server(Path(sys.argv[1])).run("stdio")
