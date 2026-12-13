# One image for every Avian Aggregator service: ingest, aggregator, view, loadgen.
# Fewer images to carry into an air-gapped cluster; the command picks the service.
#
#   docker build -t avian-aggregator/app:0.5.0 app/
#   docker run --rm avian-aggregator/app:0.5.0 view

# ---------------------------------------------------------------- build (one Maven build)
FROM maven:3.9-eclipse-temurin-21 AS build
# The UI module runs npm from PATH (Maven never downloads Node), so bring Node 22 in.
COPY --from=node:22-bookworm-slim /usr/local/bin/node /usr/local/bin/node
COPY --from=node:22-bookworm-slim /usr/local/lib/node_modules /usr/local/lib/node_modules
RUN ln -s ../lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
 && ln -s ../lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx
WORKDIR /src
COPY .mvn/ .mvn/
COPY pom.xml checkstyle.xml ./
COPY common/ common/
COPY ingest/ ingest/
COPY aggregator/ aggregator/
COPY ui/ ui/
COPY view-api/ view-api/
COPY loadgen/ loadgen/
# `verify` builds the UI (npm ci, lint, typecheck, Vite), runs the unit tests and the house rules
# (Checkstyle: 200 lines per file, one type per file).
# Behind a proxy or internal mirror: docker build --secret id=maven_settings,src=$HOME/.m2/settings.xml
# Behind a TLS-inspecting proxy, also pass its CA: --secret id=extra_ca,src=proxy-ca.pem
RUN --mount=type=cache,target=/root/.m2/repository \
    --mount=type=cache,target=/root/.npm \
    --mount=type=secret,id=maven_settings,target=/root/.m2/settings.xml,required=false \
    --mount=type=secret,id=extra_ca,required=false \
    if [ -f /run/secrets/extra_ca ]; then \
      keytool -importcert -noprompt -cacerts -storepass changeit -alias extra-ca \
        -file /run/secrets/extra_ca >/dev/null; \
      export NODE_EXTRA_CA_CERTS=/run/secrets/extra_ca; \
    fi \
 && mvn -B -q verify

# ---------------------------------------------------------------- runtime
FROM eclipse-temurin:21-jre-noble
# No package installs: the health check is plain bash, so the image needs no network at build time
# beyond the base layer, and carries no extra packages to patch.
RUN useradd --uid 10001 --user-group --create-home --shell /usr/sbin/nologin avian
WORKDIR /app
COPY --from=build /src/ingest/target/avian-ingest.jar \
                  /src/aggregator/target/avian-aggregator.jar \
                  /src/view-api/target/avian-view-api.jar \
                  /src/loadgen/target/avian-loadgen.jar /app/
COPY config/ /app/config/
COPY --chmod=0755 docker/entrypoint.sh docker/healthcheck.sh /app/
USER 10001
ENV JAVA_OPTS="-XX:MaxRAMPercentage=70 -XX:+ExitOnOutOfMemoryError"
EXPOSE 8080
ENTRYPOINT ["/app/entrypoint.sh"]
CMD ["view"]
