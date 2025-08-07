# Production-ready Dockerfile with CI/CD optimizations
FROM eclipse-temurin:17-jdk-alpine AS builder

WORKDIR /app

# Install curl for health checks
RUN apk add --no-cache curl

# Copy Maven wrapper files first (for layer caching)
COPY mvnw mvnw.cmd ./
COPY .mvn .mvn
RUN chmod +x ./mvnw

# Copy pom.xml and cache dependencies
COPY pom.xml .
RUN ./mvnw dependency:go-offline -B --no-transfer-progress

# Copy source and build
COPY src src
RUN ./mvnw clean package -DskipTests -B --no-transfer-progress \
    -Dmaven.javadoc.skip=true

# Production runtime stage
FROM eclipse-temurin:17-jre-alpine

# Security: Create non-root user
RUN apk add --no-cache wget && \
    addgroup -g 1001 -S kafka-service && \
    adduser -S kafka-service -u 1001 -G kafka-service

WORKDIR /app

# Copy JAR from builder stage
COPY --from=builder /app/target/*.jar app.jar
RUN chown kafka-service:kafka-service app.jar

# Switch to non-root user
USER kafka-service

EXPOSE 8080

# Health check for container orchestration
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
  CMD wget --no-verbose --tries=1 --spider http://localhost:8080/actuator/health || exit 1

# Container-optimized JVM settings
ENTRYPOINT ["java", \
    "-XX:+UseContainerSupport", \
    "-XX:MaxRAMPercentage=75.0", \
    "-XX:+ExitOnOutOfMemoryError", \
    "-Djava.security.egd=file:/dev/./urandom", \
    "-Dspring.profiles.active=docker", \
    "-jar", "app.jar"]
