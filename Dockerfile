# syntax=docker/dockerfile:1
# One image for every JVM service; the compose file (or your orchestrator) picks the main class.
FROM eclipse-temurin:25-jdk AS build
WORKDIR /src
COPY . .
# Tests run in CI, not in the image build. Every module's runtime dependencies land in one directory.
RUN --mount=type=cache,target=/root/.m2 \
    sh ./mvnw -B -ntp -DskipTests package dependency:copy-dependencies \
       -DincludeScope=runtime -DoutputDirectory=/out/lib \
 && cp vortex-*/target/vortex-*.jar /out/lib/

FROM eclipse-temurin:25-jre
RUN useradd --system --uid 10001 --home-dir /nonexistent --shell /usr/sbin/nologin vortex \
 && mkdir -p /var/lib/vortex/snapshots \
 && chown -R vortex:vortex /var/lib/vortex
COPY --from=build /out/lib /app/lib
USER vortex
WORKDIR /var/lib/vortex
# Generational ZGC keeps pauses off the matching thread; the heap follows the container's memory limit.
ENV JAVA_OPTS="-XX:+UseZGC -XX:MaxRAMPercentage=70 -XX:+ExitOnOutOfMemoryError"
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -cp '/app/lib/*' \"$@\"", "--"]
CMD ["com.vortex.app.service.GatewayServiceMain"]
