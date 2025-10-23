#!/bin/bash

echo "========================================="
echo "  EVCharging Network - Deteniendo Sistema"
echo "========================================="
echo ""

# Colores
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

# Preguntar si se quieren mantener los datos
read -p "¿Desea eliminar también los datos de MongoDB? (y/N): " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]
then
    echo -e "${RED}Deteniendo y eliminando volúmenes...${NC}"
    docker-compose down -v
else
    echo -e "${YELLOW}Deteniendo (manteniendo datos)...${NC}"
    docker-compose down
fi

echo ""
echo "Sistema detenido correctamente"
echo ""