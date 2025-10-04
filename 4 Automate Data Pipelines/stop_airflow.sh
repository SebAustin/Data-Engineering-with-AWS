#!/bin/bash

# Airflow Local Development Stop Script
# This script stops Airflow and cleans up resources

set -e

echo "🛑 Stopping Airflow Local Development Environment..."

# Check if Docker Compose is available
if ! command -v docker-compose &> /dev/null; then
    echo "❌ Docker Compose is not installed."
    exit 1
fi

# Stop all services
echo "🔄 Stopping Airflow services..."
docker-compose down

# Ask if user wants to remove volumes (optional)
echo ""
read -p "🗑️  Do you want to remove all data volumes? This will delete the database and logs. (y/N): " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    echo "🗑️  Removing volumes..."
    docker-compose down -v
    echo "✅ Volumes removed"
else
    echo "📦 Volumes preserved (data will be retained)"
fi

# Ask if user wants to remove images (optional)
echo ""
read -p "🖼️  Do you want to remove Airflow Docker images? (y/N): " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    echo "🖼️  Removing Airflow images..."
    docker-compose down --rmi all
    echo "✅ Images removed"
else
    echo "📦 Images preserved"
fi

# Clean up any dangling containers
echo "🧹 Cleaning up dangling containers..."
docker container prune -f

# Display final status
echo ""
echo "✅ Airflow has been stopped!"
echo ""
echo "📋 What was cleaned up:"
echo "  - All Airflow services stopped"
echo "  - Dangling containers removed"
echo ""

# Show remaining containers
echo "🔍 Remaining Docker containers:"
docker ps -a

echo ""
echo "✨ Airflow shutdown complete!"
