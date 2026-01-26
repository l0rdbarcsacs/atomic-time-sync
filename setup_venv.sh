#!/bin/bash
# Script para crear entorno virtual y instalar dependencias

echo "🔧 Configurando entorno virtual para Atomic Time Sync..."
echo ""

# Crear venv si no existe
if [ ! -d "venv" ]; then
    echo "📦 Creando entorno virtual..."
    python3 -m venv venv
fi

# Activar venv
echo "🔌 Activando entorno virtual..."
source venv/bin/activate

# Instalar dependencias
echo "📥 Instalando dependencias..."
pip install --upgrade pip
pip install ntplib numpy scipy scikit-learn

echo ""
echo "✅ Entorno virtual configurado"
echo ""
echo "Para usar el programa:"
echo "  1. Activa el entorno: source venv/bin/activate"
echo "  2. Ejecuta: sudo venv/bin/python3 atomic_time_sync.py"
echo ""
echo "O usa el script run.sh incluido"
