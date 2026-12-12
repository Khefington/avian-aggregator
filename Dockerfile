# One image for every Avian Aggregator service: ingest, aggregator, view, loadgen.
# Fewer images to carry into an air-gapped cluster; the command picks the service.
#
#   docker build -t avian-aggregator/app:0.4.0 .
#   docker run --rm avian-aggregator/app:0.4.0 view

# ---------------------------------------------------------------- UI
FROM node:22-bookworm-slim AS ui
WORKDIR /src/ui
COPY ui/package.json ui/package-lock.json ./
# Behind a TLS-inspecting proxy, pass its CA: docker build --secret id=extra_ca,src=proxy-ca.pem
RUN --mount=type=secret,id=extra_ca,required=false \
    if [ -f /run/secrets/extra_ca ]; then export NODE_EXTRA_CA_CERTS=/run/secrets/extra_ca; fi \
 && npm ci --no-audit --no-fund
COPY ui/ ./
RUN npm run build

# ---------------------------------------------------------------- Java
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml ./
COPY common/ common/
COPY ingest/ ingest/
COPY aggregator/ aggregator/
COPY view-api/ view-api/
COPY loadgen/ loadgen/
COPY --from=ui /src/ui/dist/ view-api/src/main/resources/ui/
# `verify` runs the unit tests (CSV parsing, topology incl. the reset rules) as part of the build.
# Behind a proxy or internal mirror: docker build --secret id=maven_settings,src=$HOME/.m2/settings.xml
RUN --mount=type=cache,target=/root/.m2/repository \
    --mount=type=secret,id=maven_settings,target=/root/.m2/settings.xml,required=false \
    --mount=type=secret,id=extra_ca,required=false \
    if [ -f /run/secrets/extra_ca ]; then \
      keytool -importcert -noprompt -cacerts -storepass changeit -alias extra-ca \
        -file /run/secrets/extra_ca >/dev/null; \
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
COPY --chmod=0755 deploy/docker/entrypoint.sh deploy/docker/healthcheck.sh /app/
USER 10001
ENV JAVA_OPTS="-XX:MaxRAMPercentage=70 -XX:+ExitOnOutOfMemoryError"
EXPOSE 8080
ENTRYPOINT ["/app/entrypoint.sh"]
CMD ["view"]
