FROM maven:3.9.3-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml .
COPY src ./src
RUN mvn clean package

FROM eclipse-temurin:17
WORKDIR /app
COPY --from=build /app/target/cp-1.0-SNAPSHOT.jar cp.jar
CMD ["java", "-jar", "cp.jar"]
