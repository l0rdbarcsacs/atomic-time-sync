#!/bin/bash
# Script para instalar dependencias en Arch Linux

echo "🔧 Instalando dependencias para Atomic Time Sync..."
echo ""

# Verificar si estamos en Arch Linux
if command -v pacman &> /dev/null; then
    echo "📦 Detectado Arch Linux - Instalando con pacman..."
    echo ""
    
    # Instalar paquetes del sistema
    sudo pacman -S --needed python-ntplib python-numpy python-scipy python-scikit-learn
    
    echo ""
    echo "✅ Dependencias instaladas desde repositorios oficiales"
    echo ""
    echo "Verificando instalación..."
    python3 -c "import ntplib, numpy, scipy, sklearn; print('✅ Todas las dependencias están disponibles')" 2>/dev/null || echo "⚠️  Algunas dependencias no se encontraron"
    
else
    echo "📦 Instalando con pip (requiere sudo)..."
    sudo python3 -m pip install --break-system-packages ntplib scipy numpy scikit-learn
fi

echo ""
echo "✅ Ahora puedes ejecutar:"
echo "   sudo python3 atomic_time_sync.py"
