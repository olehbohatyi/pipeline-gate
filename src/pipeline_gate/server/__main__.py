"""Run the server over stdio: ``python -m pipeline_gate.server``."""

from pipeline_gate.server import build_server

if __name__ == "__main__":
    build_server().run("stdio")
