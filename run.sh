#!/bin/bash
# Script para ejecutar Atomic Time Sync con venv

# Activar venv si existe
if [ -d "venv" ]; then
    source venv/bin/activate
    PYTHON=venv/bin/python3
else
    PYTHON=python3
    echo "⚠️  No se encontró venv, usando Python del sistema"
    echo "   Ejecuta: ./setup_venv.sh para crear el entorno virtual"
fi

# Ejecutar con sudo si es necesario
if [ "$EUID" -ne 0 ]; then
    echo "🔐 Ejecutando con sudo para optimizaciones del sistema..."
    sudo $PYTHON atomic_time_sync.py
else
    $PYTHON atomic_time_sync.py
fi
