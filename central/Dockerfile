FROM maven:3.9.2-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml .
COPY src ./src
RUN mvn clean package

FROM openjdk:17
WORKDIR /app
COPY --from=build /app/target/central-1.0-SNAPSHOT.jar ./central.jar

# Copiar la carpeta data al contenedor final
COPY data ./data

EXPOSE 5000 8080
CMD ["java", "-jar", "central.jar"]
