#!/bin/bash
# Script para instalar dependencias en Arch Linux

echo "🔧 Instalando dependencias para Atomic Time Sync..."
echo ""

# Verificar si estamos en Arch Linux
if command -v pacman &> /dev/null; then
    echo "📦 Detectado Arch Linux - Instalando dependencias..."
    echo ""
    
    # Instalar paquetes del sistema (ntplib no está en repos oficiales)
    echo "Instalando numpy, scipy, scikit-learn desde repositorios..."
    sudo pacman -S --needed python-numpy python-scipy python-scikit-learn
    
    echo ""
    echo "Instalando ntplib con pip (no disponible en repos oficiales)..."
    # Intentar instalar sin sudo primero (en entorno usuario)
    python3 -m pip install --user ntplib 2>/dev/null || \
    sudo python3 -m pip install --break-system-packages ntplib
    
    echo ""
    echo "✅ Dependencias instaladas"
    echo ""
    echo "Verificando instalación..."
    python3 -c "import ntplib, numpy, scipy, sklearn; print('✅ Todas las dependencias están disponibles')" 2>/dev/null || {
        echo "⚠️  Algunas dependencias no se encontraron"
        echo ""
        echo "Si ntplib no se encuentra, intenta:"
        echo "  python3 -m pip install --user ntplib"
        echo "  O con sudo:"
        echo "  sudo python3 -m pip install --break-system-packages ntplib"
    }
    
else
    echo "📦 Instalando con pip (requiere sudo)..."
    sudo python3 -m pip install --break-system-packages ntplib scipy numpy scikit-learn
fi

echo ""
echo "✅ Instalación completada. Ahora puedes ejecutar:"
echo "   sudo python3 atomic_time_sync.py"
