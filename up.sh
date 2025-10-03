#!/bin/bash
set -euo pipefail

echo "🐋 Shutting down previous docker..."
docker compose --profile flink down --remove-orphans --volumes

# Default to including Flink profile
INCLUDE_FLINK=true
BUILD_FLAG="--build"

# Parse arguments
for arg in "$@"
do
    case $arg in
        --no-flink)
        INCLUDE_FLINK=false
        shift
        ;;
        --no-build)
        BUILD_FLAG=""
        shift
        ;;
        *)
        ;;
    esac
done

echo "🚀 Starting Docker Compose in detached mode..."
if [ "$INCLUDE_FLINK" = true ] ; then
    echo -e "\t ℹ️🐿️ including Flink profile..."
    docker compose --profile flink up -d ${BUILD_FLAG}
else
    echo -e "\t ⚠️🐿️ not including Flink profile..."
    docker compose up -d ${BUILD_FLAG}
fi
echo "🐳 Docker Compose command executed."


echo "---------------------------------------------"
echo "📢 Service Status:"
echo "👁️ AKHQ (Kafka visualization tool) is running on http://localhost:8085"
echo "🛠️ Kafka is running on port 9092 -> localhost"
if [ "$INCLUDE_FLINK" = true ] ; then
    echo "🐿️ Flink UI is running on http://localhost:8081"
fi
echo "---------------------------------------------"
