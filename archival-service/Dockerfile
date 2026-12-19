# Use a Gradle image to build the application
FROM gradle:8.5.0-jdk17 as build
WORKDIR /home/gradle/project

# Copy Gradle wrapper and build files first to leverage layer caching
COPY --chown=gradle:gradle gradle/ gradle/
COPY --chown=gradle:gradle gradlew .
COPY --chown=gradle:gradle settings.gradle* build.gradle* ./
RUN chmod +x gradlew

# Use BuildKit cache for Gradle dependencies (requires BuildKit enabled)
# This prevents re-downloading deps on each build and speeds up incremental builds
RUN --mount=type=cache,target=/home/gradle/.gradle ./gradlew --no-daemon dependencies || true

# Copy the rest of the project and build the jar using the wrapper and cached dependencies
COPY --chown=gradle:gradle . /home/gradle/project
RUN --mount=type=cache,target=/home/gradle/.gradle ./gradlew --no-daemon bootJar

# Use a minimal JRE image to run the application
FROM eclipse-temurin:17-jre
VOLUME /tmp
COPY --from=build /home/gradle/project/build/libs/*.jar app.jar
ENTRYPOINT ["java","-jar","/app.jar"]
