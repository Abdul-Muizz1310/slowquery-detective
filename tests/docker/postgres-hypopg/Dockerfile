# The integration tier's Postgres: the official image plus HypoPG from its PGDG apt source.
ARG PG_MAJOR=17
FROM postgres:${PG_MAJOR}-bookworm
RUN apt-get update \
    && apt-get install -y --no-install-recommends "postgresql-${PG_MAJOR}-hypopg" \
    && rm -rf /var/lib/apt/lists/*
