#!/bin/bash

# Airflow Status Check Script
# This script checks the status of Airflow services

echo "🔍 Checking Airflow Status..."

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "❌ Docker is not running"
    exit 1
fi

# Check if Docker Compose is available
if ! command -v docker-compose &> /dev/null; then
    echo "❌ Docker Compose is not installed"
    exit 1
fi

# Check service status
echo "📊 Service Status:"
docker-compose ps

echo ""
echo "🌐 Web UI Status:"
if curl -s http://localhost:8080/health > /dev/null 2>&1; then
    echo "✅ Web UI is accessible at http://localhost:8080"
else
    echo "❌ Web UI is not accessible"
fi

echo ""
echo "📋 Quick Commands:"
echo "  - View logs: docker-compose logs -f"
echo "  - Stop services: ./stop_airflow.sh"
echo "  - Access CLI: docker-compose exec airflow-cli airflow --help"
