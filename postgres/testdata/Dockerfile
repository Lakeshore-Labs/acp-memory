# PostgreSQL 17 with pg_textsearch built from source and preloaded, for TestPostgres:
#   docker build -t acp-memory-pg postgres/testdata
#   docker run -d --rm --name acp-memory-pg -e POSTGRES_PASSWORD=test -p 55439:5432 acp-memory-pg
#   ACP_MEMORY_PG_URL=postgres://postgres:test@localhost:55439/postgres go test ./postgres/...
FROM postgres:17
RUN apt-get update && apt-get install -y --no-install-recommends build-essential ca-certificates git postgresql-server-dev-17 \
    && git clone --depth 1 --branch v1.6.0 https://github.com/timescale/pg_textsearch /tmp/pg_textsearch \
    && make -C /tmp/pg_textsearch && make -C /tmp/pg_textsearch install \
    && rm -rf /tmp/pg_textsearch /var/lib/apt/lists/*
CMD ["postgres", "-c", "shared_preload_libraries=pg_textsearch"]
