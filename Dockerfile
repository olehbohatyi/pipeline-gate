# Python 3.14, Java 17 (Temurin JRE), PySpark 4.1.x from uv.lock. Non-root, and no network
# needed at runtime (dependencies are installed at build time). Two images:
#
# sandbox: dependencies only, no project files or data. Runs agent code.
#   docker build --target sandbox -t spark-gate-mcp-sandbox .
#
# default: the project and its tests.
#   docker build -t spark-gate-mcp .
#   docker run --rm --network none spark-gate-mcp

# Pinned by digest; bump tag and digest together, deliberately.
ARG PYTHON_IMAGE=python:3.14-slim-trixie@sha256:03d49e06b761277805c529646a538515c22d7b1e2240fc62b704b0e027a2ae2e
ARG JRE_IMAGE=eclipse-temurin:17-jre-noble@sha256:115348f555cbf3025f5e4815e942538d642038a74976b6236cd6130f3b039004
ARG UV_IMAGE=ghcr.io/astral-sh/uv:0.12.16@sha256:adc68cd785ca65ea25c0611043b0a00b4ea3a22e1b54102fc084406d888082ee

FROM ${JRE_IMAGE} AS jre
FROM ${UV_IMAGE} AS uv

FROM ${PYTHON_IMAGE} AS deps

ENV JAVA_HOME=/opt/java/openjdk
COPY --from=jre /opt/java/openjdk ${JAVA_HOME}
COPY --from=uv /uv /usr/local/bin/uv

ENV PATH="/app/.venv/bin:${JAVA_HOME}/bin:${PATH}" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_NO_CACHE=1 \
    PYSPARK_PYTHON=python \
    SPARK_LOCAL_IP=127.0.0.1 \
    SPARK_GATE_MCP_REQUIRE_SPARK=1

WORKDIR /app

# Dependencies first, so code changes do not reinstall Spark.
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --locked --no-install-project \
    && java -version
RUN useradd --create-home --uid 10001 --shell /usr/sbin/nologin app

FROM deps AS sandbox
USER app

FROM deps
COPY src ./src
COPY tests ./tests
# Catalog, contracts and synthetic data are resolved from REPO_ROOT (/app).
COPY catalog ./catalog
COPY contracts ./contracts
COPY data ./data
COPY scripts ./scripts
COPY evals ./evals
RUN uv sync --locked
USER app

CMD ["pytest", "-p", "no:cacheprovider"]
