# One image for every worker written in Java: the pod's arguments say which program it runs. It is made in two steps:
# the first has a compiler and builds java/ with its own Gradle; the second has only a Java runtime and what was built.
#
# Build it in the repository's folder: docker build --file k3s/java.Dockerfile --tag temporal-demo-java:latest .
# Docker then reads k3s/java.Dockerfile.dockerignore, which sends it the Java files and Gradle, and nothing else.
#
# Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
# Version: 1.0.0
FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
# Gradle caps its own memory here: the build runs beside the cluster, on a computer whose memory is in use.
ENV GRADLE_OPTS="-Xmx256m -Dorg.gradle.jvmargs=-Xmx512m"

# Gradle itself and the libraries change rarely, so they get a layer of their own: built without one Java file, the
# programs' folder still takes every library they run with.
COPY java/gradlew java/settings.gradle java/build.gradle ./
COPY java/gradle gradle
RUN ./gradlew --no-daemon --quiet installDist

# The Java files, each in the folder of its package.
COPY java/ ./
RUN ./gradlew --no-daemon --quiet installDist

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /src/build/install/temporal-demo/lib lib
# The programs look for the project's folder; in the image it is this one, and nothing is read from it.
ENV TEMPORAL_DEMO_ROOT=/app

USER 10001
# A pod gives the program and its options: args: [business.Worker, --role, general]. The limits bound the memory of
# one worker whatever the pod allows (measured: 200 to 230 MB after it has run every business process); the last one
# stops Java from writing its own counters to /tmp.
ENTRYPOINT ["java", "-Xmx128m", "-Xss512k", "-XX:MaxMetaspaceSize=96m", "-XX:ReservedCodeCacheSize=48m", \
    "-XX:MaxDirectMemorySize=32m", "-XX:+UseSerialGC", "-XX:-UsePerfData", "-cp", "/app/lib/*"]
