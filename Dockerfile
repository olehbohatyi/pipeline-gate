# Spark runtime image: Python 3.14, Java 17 (Temurin JRE), PySpark 4.1.x from uv.lock.
# It is the base for the PG-05 sandbox: non-root, project code read-only, no network
# needed at runtime (dependencies are installed at build time).
#
#   docker build -t pipeline-gate-spark .
#   docker run --rm --network none pipeline-gate-spark

ARG PYTHON_IMAGE=python:3.14-slim-trixie
ARG JRE_IMAGE=eclipse-temurin:17-jre-noble
ARG UV_IMAGE=ghcr.io/astral-sh/uv:0.12.16

FROM ${JRE_IMAGE} AS jre
FROM ${UV_IMAGE} AS uv

FROM ${PYTHON_IMAGE}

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
    SPARK_LOCAL_IP=127.0.0.1

WORKDIR /app

# Dependencies first, so code changes do not reinstall Spark.
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --locked --no-install-project

COPY src ./src
COPY tests ./tests
RUN uv sync --locked \
    && java -version

RUN useradd --create-home --uid 10001 --shell /usr/sbin/nologin app
USER app

CMD ["pytest", "-p", "no:cacheprovider"]
