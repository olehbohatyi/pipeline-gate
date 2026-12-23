"""Run the server over stdio: ``python -m spark_gate_mcp.server``."""

from spark_gate_mcp.server import build_server

if __name__ == "__main__":
    build_server().run("stdio")
