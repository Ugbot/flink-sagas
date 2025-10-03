# Stage 1: Build the application using Gradle
FROM gradle:8.5-jdk11 AS builder

# Set the working directory inside the container
WORKDIR /app

# Copy the Flink code in two layers to optimize dependency caching
COPY ./*.gradle ./
COPY ./ ./

# Build the shadow JAR (this will also download dependencies if needed)
RUN gradle shadowJar --no-daemon

# Stage 2: Create the final Flink image for Application Mode
FROM flink:1.17.2-java11

# Remove default Flink log files
RUN rm -rf /opt/flink/conf/*.xml && rm -rf /opt/flink/conf/*.properties

# Copy the built JAR from the builder stage into the directory Flink scans
COPY --from=builder /app/build/libs/*-all.jar /opt/flink/usrlib/flink-app.jar
