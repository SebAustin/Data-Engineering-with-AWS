#!/bin/bash

# Airflow Local Development Start Script
# This script starts Airflow using Docker Compose

set -e

echo "🚀 Starting Airflow Local Development Environment..."

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "❌ Docker is not running. Please start Docker and try again."
    exit 1
fi

# Check if Docker Compose is available
if ! command -v docker-compose &> /dev/null; then
    echo "❌ Docker Compose is not installed. Please install Docker Compose and try again."
    exit 1
fi

# Set environment variables
export AIRFLOW_UID=$(id -u)
export AIRFLOW_GID=0
export AIRFLOW_PROJ_DIR=$(pwd)

# Create .env file if it doesn't exist
if [ ! -f .env ]; then
    echo "📝 Creating .env file..."
    cat > .env << EOF
# Airflow Configuration
AIRFLOW_UID=${AIRFLOW_UID}
AIRFLOW_GID=0
AIRFLOW_PROJ_DIR=${AIRFLOW_PROJ_DIR}

# Airflow Web UI
AIRFLOW_PORT=8080
_AIRFLOW_WWW_USER_USERNAME=airflow
_AIRFLOW_WWW_USER_PASSWORD=airflow

# Disable examples for cleaner UI
AIRFLOW__CORE__LOAD_EXAMPLES=false

# Enable DAGs to be paused at creation
AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=true
EOF
    echo "✅ .env file created"
fi

# Create necessary directories
echo "📁 Creating necessary directories..."
mkdir -p logs dags plugins
chmod 755 logs dags plugins

# Initialize Airflow database
echo "🗄️  Initializing Airflow database..."
docker-compose up airflow-init

# Start Airflow services
echo "🔄 Starting Airflow services..."
docker-compose up -d

# Wait for services to be ready
echo "⏳ Waiting for services to be ready..."
sleep 30

# Check if services are running
echo "🔍 Checking service status..."
docker-compose ps

# Display access information
echo ""
echo "🎉 Airflow is now running!"
echo ""
echo "📊 Web UI: http://localhost:8080"
echo "👤 Username: airflow"
echo "🔑 Password: airflow"
echo ""
echo "📋 Available commands:"
echo "  - View logs: docker-compose logs -f"
echo "  - Stop services: ./stop_airflow.sh"
echo "  - Restart services: docker-compose restart"
echo "  - Access CLI: docker-compose exec airflow-cli airflow"
echo ""
echo "🔗 Useful URLs:"
echo "  - DAGs: http://localhost:8080/dags"
echo "  - Admin: http://localhost:8080/admin"
echo "  - Docs: http://localhost:8080/docs"
echo ""

# Check if web UI is accessible
echo "🌐 Testing web UI accessibility..."
if curl -s http://localhost:8080/health > /dev/null; then
    echo "✅ Web UI is accessible at http://localhost:8080"
else
    echo "⚠️  Web UI might not be ready yet. Please wait a moment and try accessing http://localhost:8080"
fi

echo ""
echo "✨ Airflow startup complete!"
