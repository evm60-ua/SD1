#!/bin/bash

# Script de testing para verificar el sistema EVCharging

# Colores
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

echo "========================================="
echo "  EVCharging Network - Tests del Sistema"
echo "========================================="
echo ""

# Función para verificar
check_service() {
    local service=$1
    local name=$2
    
    if docker-compose ps | grep -q "$service.*Up"; then
        echo -e "${GREEN}✓${NC} $name está corriendo"
        return 0
    else
        echo -e "${RED}✗${NC} $name NO está corriendo"
        return 1
    fi
}

# Función para verificar puerto
check_port() {
    local port=$1
    local name=$2
    
    if nc -z localhost $port 2>/dev/null; then
        echo -e "${GREEN}✓${NC} Puerto $port ($name) accesible"
        return 0
    else
        echo -e "${RED}✗${NC} Puerto $port ($name) NO accesible"
        return 1
    fi
}

echo -e "${BLUE}=== 1. Verificando Contenedores ===${NC}"
echo ""

check_service "evcharging_mongodb" "MongoDB"
check_service "evcharging_zookeeper" "Zookeeper"
check_service "evcharging_kafka" "Kafka"
check_service "evcharging_central" "Central"
check_service "evcharging_cp1" "Charging Point 1"
check_service "evcharging_cp2" "Charging Point 2"
check_service "evcharging_cp3" "Charging Point 3"
check_service "evcharging_driver1" "Driver 1"
check_service "evcharging_driver2" "Driver 2"

echo ""
echo -e "${BLUE}=== 2. Verificando Puertos ===${NC}"
echo ""

check_port 27017 "MongoDB"
check_port 9092 "Kafka"
check_port 5000 "Central Socket"
check_port 8080 "Central Web"
check_port 8081 "CP1 Web"
check_port 8082 "CP2 Web"
check_port 8083 "CP3 Web"
check_port 8091 "Driver1 Web"
check_port 8092 "Driver2 Web"

echo ""
echo -e "${BLUE}=== 3. Verificando MongoDB ===${NC}"
echo ""

# Verificar que la base de datos existe
if docker exec evcharging_mongodb mongosh \
    -u admin -p admin123 --quiet \
    --eval "db.getSiblingDB('evcharging').charging_points.count()" \
    2>/dev/null | grep -q "3"; then
    echo -e "${GREEN}✓${NC} Base de datos inicializada correctamente (3 CPs)"
else
    echo -e "${RED}✗${NC} Problemas con la base de datos"
fi

# Verificar conductores
if docker exec evcharging_mongodb mongosh \
    -u admin -p admin123 --quiet \
    --eval "db.getSiblingDB('evcharging').drivers.count()" \
    2>/dev/null | grep -q "2"; then
    echo -e "${GREEN}✓${NC} Conductores registrados correctamente (2 drivers)"
else
    echo -e "${RED}✗${NC} Problemas con los conductores"
fi

echo ""
echo -e "${BLUE}=== 4. Verificando Kafka Topics ===${NC}"
echo ""

# Listar topics
topics=$(docker exec evcharging_kafka kafka-topics \
    --list --bootstrap-server localhost:9092 2>/dev/null)

for topic in "cp-events" "driver-requests" "supply-status" "system-events"; do
    if echo "$topics" | grep -q "$topic"; then
        echo -e "${GREEN}✓${NC} Topic '$topic' existe"
    else
        echo -e "${RED}✗${NC} Topic '$topic' NO existe"
    fi
done

echo ""
echo -e "${BLUE}=== 5. Verificando Logs de Errores ===${NC}"
echo ""

# Buscar errores en logs
errors=0
for service in central cp1 cp2 cp3 driver1 driver2; do
    error_count=$(docker-compose logs $service 2>/dev/null | grep -i "error\|exception\|failed" | wc -l)
    if [ $error_count -gt 0 ]; then
        echo -e "${YELLOW}⚠${NC} $service tiene $error_count mensajes de error"
        errors=$((errors + 1))
    fi
done

if [ $errors -eq 0 ]; then
    echo -e "${GREEN}✓${NC} No se detectaron errores críticos en los logs"
else
    echo -e "${YELLOW}⚠${NC} Se detectaron errores en $errors servicios"
fi

echo ""
echo -e "${BLUE}=== 6. Verificando Conectividad de Red ===${NC}"
echo ""

# Verificar que central puede alcanzar kafka
if docker exec evcharging_central ping -c 1 kafka >/dev/null 2>&1; then
    echo -e "${GREEN}✓${NC} Central puede alcanzar Kafka"
else
    echo -e "${RED}✗${NC} Central NO puede alcanzar Kafka"
fi

# Verificar que cp1 puede alcanzar central
if docker exec evcharging_cp1 ping -c 1 central >/dev/null 2>&1; then
    echo -e "${GREEN}✓${NC} CP1 puede alcanzar Central"
else
    echo -e "${RED}✗${NC} CP1 NO puede alcanzar Central"
fi

# Verificar que driver1 puede alcanzar kafka
if docker exec evcharging_driver1 ping -c 1 kafka >/dev/null 2>&1; then
    echo -e "${GREEN}✓${NC} Driver1 puede alcanzar Kafka"
else
    echo -e "${RED}✗${NC} Driver1 NO puede alcanzar Kafka"
fi

echo ""
echo -e "${BLUE}=== 7. Recursos del Sistema ===${NC}"
echo ""