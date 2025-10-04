# Airflow Local Development Setup

This project includes scripts to easily start and stop Airflow locally using Docker Compose.

## Prerequisites

- Docker Desktop installed and running
- Docker Compose installed
- At least 4GB of available RAM
- At least 2 CPU cores
- At least 10GB of free disk space

## Quick Start

### 1. Start Airflow
```bash
./start_airflow.sh
```

This script will:
- Check Docker is running
- Create necessary directories
- Initialize the Airflow database
- Start all Airflow services
- Display access information

### 2. Access Airflow Web UI
- **URL**: http://localhost:8080
- **Username**: airflow
- **Password**: airflow

### 3. Stop Airflow
```bash
./stop_airflow.sh
```

This script will:
- Stop all Airflow services
- Optionally remove data volumes
- Optionally remove Docker images
- Clean up dangling containers

## Services Included

- **PostgreSQL**: Database for Airflow metadata
- **Redis**: Message broker for Celery
- **Airflow Webserver**: Web UI (port 8080)
- **Airflow Scheduler**: DAG scheduler
- **Airflow Worker**: Celery worker for task execution
- **Airflow Triggerer**: For deferrable operators
- **Airflow CLI**: Command-line interface

## Project Structure

```
.
├── dags/                    # Your DAG files
│   └── final_project.py    # Main project DAG
├── plugins/                 # Custom operators and helpers
│   ├── operators/          # Custom operators
│   └── helpers/            # SQL queries and utilities
├── logs/                    # Airflow logs (created automatically)
├── docker-compose.yaml     # Docker Compose configuration
├── start_airflow.sh        # Start script
├── stop_airflow.sh         # Stop script
└── .env                    # Environment variables (created automatically)
```

## Useful Commands

### View Logs
```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f airflow-webserver
docker-compose logs -f airflow-scheduler
```

### Access Airflow CLI
```bash
docker-compose exec airflow-cli airflow --help
docker-compose exec airflow-cli airflow dags list
docker-compose exec airflow-cli airflow tasks list final_project
```

### Restart Services
```bash
docker-compose restart
```

### Check Service Status
```bash
docker-compose ps
```

## Troubleshooting

### Port Already in Use
If port 8080 is already in use, modify the `AIRFLOW_PORT` in `.env` file:
```bash
AIRFLOW_PORT=8081
```

### Permission Issues
If you encounter permission issues, ensure Docker has proper permissions:
```bash
sudo chown -R $USER:$USER .
```

### Memory Issues
If Airflow fails to start due to memory issues:
1. Close other applications
2. Increase Docker memory limit in Docker Desktop settings
3. Ensure at least 4GB RAM is available

### Database Issues
If you encounter database connection issues:
```bash
# Reset the database
docker-compose down -v
docker-compose up airflow-init
docker-compose up -d
```

## Development Workflow

1. **Start Airflow**: `./start_airflow.sh`
2. **Access Web UI**: http://localhost:8080
3. **Develop DAGs**: Edit files in `dags/` directory
4. **Test DAGs**: Use the web UI or CLI
5. **View Logs**: Check logs for debugging
6. **Stop Airflow**: `./stop_airflow.sh`

## Customization

### Adding Dependencies
Add Python packages to `_PIP_ADDITIONAL_REQUIREMENTS` in `.env`:
```bash
_PIP_ADDITIONAL_REQUIREMENTS=requests==2.28.1,pandas==1.5.0
```

### Modifying Configuration
Edit `docker-compose.yaml` or create a custom configuration file.

### Adding Connections
Use the Airflow web UI (Admin > Connections) or CLI:
```bash
docker-compose exec airflow-cli airflow connections add 'my_conn' --conn-type 'postgres' --conn-host 'localhost'
```

## Support

For issues related to:
- **Airflow**: Check [Airflow Documentation](https://airflow.apache.org/docs/)
- **Docker**: Check [Docker Documentation](https://docs.docker.com/)
- **This Project**: Check the project README.md
