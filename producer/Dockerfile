# Use a Gradle image to build the application
FROM gradle:8.5.0-jdk17 as build
COPY --chown=gradle:gradle . /home/gradle/project
WORKDIR /home/gradle/project
RUN gradle bootJar

# User a minimal JRE imnage to run the application
FROM eclipse-temurin:17-jre
VOLUME /tmp
COPY --from=build /home/gradle/project/build/libs/*.jar app.jar
ENTRYPOINT ["java","-jar","/app.jar"]
