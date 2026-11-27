FROM gradle:8.14.3-jdk21 AS build

WORKDIR /app

COPY . .

RUN gradle --no-daemon bootJar

FROM eclipse-temurin:21-jre

WORKDIR /app

COPY --from=build /app/build/libs/*.jar app.jar

ENV JAVA_TOOL_OPTIONS="--add-exports=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-exports=java.base/sun.util.calendar=ALL-UNNAMED"

ENV APP_ICEBERG_WAREHOUSE=/warehouse

EXPOSE 8080

ENTRYPOINT ["java", "-jar", "app.jar"]