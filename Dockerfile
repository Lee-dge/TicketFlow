FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY src src
RUN mvn -B -ntp package -DskipTests
FROM eclipse-temurin:21-jre
COPY --from=build /src/target/ticketflow-1.0.jar /app.jar
ENTRYPOINT ["java","-jar","/app.jar"]
