# Build:  gradle :app:installDist   then   docker build -t distlimiter .
# The image only packages the installed distribution; it does not run Gradle.
# On Apple Silicon add --platform linux/amd64 to docker build: the EC2 hosts are x86_64.
FROM eclipse-temurin:21-jre
RUN useradd --system --no-create-home app
COPY app/build/install/app/lib /opt/distlimiter/lib
USER app
EXPOSE 8080
ENTRYPOINT ["java", "-cp", "/opt/distlimiter/lib/*", "dev.distlimiter.app.Application"]
