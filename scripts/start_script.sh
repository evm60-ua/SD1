#!/bin/bash

echo "========================================="
echo "  EVCharging Network - Sistema Iniciando"
echo "========================================="
echo ""

# Colores
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Limpiar contenedores anteriores
echo -e "${YELLOW}Limpiando contenedores anteriores...${NC}"
docker-compose down -v

# Construir imágenes
echo -e "${YELLOW}Construyendo imágenes Docker...${NC}"
docker-compose build

# Iniciar servicios de infraestructura primero
echo -e "${YELLOW}Iniciando MongoDB y Kafka...${NC}"
docker-compose up -d mongodb zookeeper kafka

# Esperar a que Kafka esté listo
echo -e "${YELLOW}Esperando a que Kafka esté disponible...${NC}"
sleep 20

# Crear topics de Kafka si no existen
echo -e "${YELLOW}Creando topics de Kafka...${NC}"
docker exec evcharging_kafka kafka-topics --create --if-not-exists --topic cp-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec evcharging_kafka kafka-topics --create --if-not-exists --topic driver-requests --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec evcharging_kafka kafka-topics --create --if-not-exists --topic supply-status --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec evcharging_kafka kafka-topics --create --if-not-exists --topic system-events --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# Iniciar Central
echo -e "${YELLOW}Iniciando Central...${NC}"
docker-compose up -d central

# Esperar un poco
sleep 5

# Iniciar Charging Points
echo -e "${YELLOW}Iniciando Charging Points...${NC}"
docker-compose up -d cp1 cp2 cp3

# Esperar un poco
sleep 5

# Iniciar Driver Apps
echo -e "${YELLOW}Iniciando Driver Applications...${NC}"
docker-compose up -d driver1 driver2

echo ""
echo -e "${GREEN}=========================================${NC}"
echo -e "${GREEN}  Sistema EVCharging iniciado${NC}"
echo -e "${GREEN}=========================================${NC}"
echo ""
echo "Acceso a las interfaces web:"
echo ""
echo "  Central:          http://localhost:8080"
echo "  Charging Point 1: http://localhost:8081"
echo "  Charging Point 2: http://localhost:8082"
echo "  Charging Point 3: http://localhost:8083"
echo "  Driver 1:         http://localhost:8091"
echo "  Driver 2:         http://localhost:8092"
echo ""
echo "MongoDB:            mongodb://localhost:27017"
echo "Kafka:              localhost:9093"
echo ""
echo "Para ver los logs: ./scripts/logs.sh"
echo "Para detener:      ./scripts/stop.sh"
echo ""