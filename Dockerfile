FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY pom.xml .
RUN mvn -q -B dependency:go-offline
COPY src ./src
RUN mvn -q -B package -DskipTests

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /src/target/raft-kv-store.jar /app/raft-kv-store.jar
ENV RAFT_BIND_HOST=0.0.0.0 RAFT_DATA_DIR=/data
VOLUME /data
ENTRYPOINT ["java", "-jar", "/app/raft-kv-store.jar"]
