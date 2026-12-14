# Build:  gradle :app:installDist   then   docker build -t distlimiter .
# The image only packages the installed distribution; it does not run Gradle.
FROM eclipse-temurin:21-jre
RUN useradd --system --no-create-home app
COPY app/build/install/app/lib /opt/distlimiter/lib
USER app
EXPOSE 8080
ENTRYPOINT ["java", "-cp", "/opt/distlimiter/lib/*", "dev.distlimiter.app.Application"]
