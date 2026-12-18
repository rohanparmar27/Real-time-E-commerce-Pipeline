
## Quick Start

### Prerequisites

- Git
- Docker Desktop
- Docker Compose
- At least 4 GB of memory available for Docker

### 1. Clone the repository

```bash
git clone https://github.com/rohanparmar27/Real-time-E-commerce-Pipeline.git
cd Real-time-E-commerce-Pipeline
```

### 2. Configure environment variables

Windows PowerShell:

```powershell
Copy-Item .env.example .env
```

Linux / macOS:

```bash
cp .env.example .env
```

Review the `.env` file and configure the local credentials before starting the pipeline.

### 3. Start the pipeline

```bash
docker compose up -d --build
```

### 4. Check container status

```bash
docker compose ps
```

### 5. Access the services

| Service | Address |
|---|---|
| Grafana | http://localhost:3000 |
| Spark UI | http://localhost:4040 |
| PostgreSQL | localhost:5432 |
| Kafka | localhost:29092 |

### 6. View logs

```bash
docker compose logs -f
```

### 7. Stop the pipeline

```bash
docker compose down
```
