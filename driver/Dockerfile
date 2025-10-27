# Stage 1: Build con Maven
FROM maven:3.9.2-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml .
COPY src ./src
RUN mvn clean package

# Stage 2: Imagen final
FROM openjdk:17
WORKDIR /app
COPY --from=build /app/target/driver-1.0-SNAPSHOT.jar ./driver.jar
CMD ["java", "-jar", "driver.jar", "central", "5000", "DR-001"]
