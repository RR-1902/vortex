# syntax=docker/dockerfile:1
# One image for every JVM service; the compose file (or your orchestrator) picks the main class.
FROM eclipse-temurin:25-jdk AS build
WORKDIR /src
COPY . .
# Tests run in CI, not in the image build. The classpath is the runtime closure of ONE module,
# vortex-exchange-app, which depends on every other module: Maven then picks a single version of each library.
# (Copying every module's own closure into one directory put two Netty versions side by side.)
# The last step fails the build if two versions of the same artifact are present anyway.
RUN --mount=type=cache,target=/root/.m2 \
    sh ./mvnw -B -ntp -DskipTests install \
 && sh ./mvnw -B -ntp -pl vortex-exchange-app dependency:copy-dependencies \
       -DincludeScope=runtime -DoutputDirectory=/out/lib \
 && cp vortex-exchange-app/target/vortex-exchange-app-*.jar /out/lib/ \
 && dup="$(ls /out/lib | sed -E 's/-[0-9][0-9A-Za-z.]*(-SNAPSHOT)?\.jar$//' | sort | uniq -d)" \
 && if [ -n "$dup" ]; then echo "duplicate artifacts on the classpath: $dup" >&2; exit 1; fi

FROM eclipse-temurin:25-jre
RUN useradd --system --uid 10001 --home-dir /nonexistent --shell /usr/sbin/nologin vortex \
 && mkdir -p /var/lib/vortex/snapshots \
 && chown -R vortex:vortex /var/lib/vortex
COPY --from=build /out/lib /app/lib
USER vortex
WORKDIR /var/lib/vortex
# Generational ZGC keeps pauses off the matching thread; the heap follows the container's memory limit.
# nodelay: the JDK HTTP server otherwise pays Nagle + delayed ACK (~40 ms) on every kept-alive response.
# DNS answers are cached for 5 s, not for the record's TTL: a container that comes back at another address is
# reachable again within seconds (ADR 0018, third review M3).
ENV JAVA_OPTS="-XX:+UseZGC -XX:MaxRAMPercentage=70 -XX:+ExitOnOutOfMemoryError -Dsun.net.httpserver.nodelay=true -Dsun.net.inetaddr.ttl=5 -Dsun.net.inetaddr.negative.ttl=1"
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -cp '/app/lib/*' \"$@\"", "--"]
CMD ["com.vortex.app.service.GatewayServiceMain"]
