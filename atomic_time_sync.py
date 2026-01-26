#!/usr/bin/env python3
"""
☢ ATOMIC TIME SYNC - MAXIMUM PERFORMANCE Edition v4.1
PTP/NTP Hybrid with hardware timestamps, multiprocessing, and research-grade algorithms.

MAXIMUM PERFORMANCE MODE features:
- 60+ NTP servers worldwide (all tiers)
- 25 samples per server (1500+ total samples)
- 24 worker processes with 128 parallel connections
- DBSCAN clustering for consensus (eps=1ms)
- Dynamic Trust Scoring system per server
- Sync every 30 seconds (continuous monitoring)
- Kalman filter with optimized process noise
- Requires root privileges for system optimizations

Targets sub-100µs precision using:
- Theil-Sen robust regression for drift estimation
- Allan deviation for clock stability analysis
- Adaptive measurement noise in Kalman filter

Optimized for: AMD Ryzen 7700 (8C/16T @ 5550MHz)
"""

import signal
import sys
import time
import socket
import threading
import subprocess
import os
import struct
from datetime import datetime, timezone
from statistics import median, mean, stdev, variance
from concurrent.futures import ThreadPoolExecutor, as_completed, TimeoutError as FutureTimeout
from multiprocessing import Pool, cpu_count, Manager
from typing import List, Tuple, Dict, Optional, Any
from abc import ABC, abstractmethod
import math
import numpy as np
from collections import deque

import resource

try:
    import ntplib
    from scipy import stats
    from scipy.stats import theilslopes
    from sklearn.cluster import DBSCAN
    USE_SCIPY = True
except ImportError:
    print("\033[91m✗ Required: pip install ntplib scipy numpy scikit-learn\033[0m")
    sys.exit(1)

# ═══════════════════════════════════════════════════════════════════════════════
# CONFIGURACIÓN AVANZADA - AGGRESSIVE PRECISION MODE
# ═══════════════════════════════════════════════════════════════════════════════

# ═══════════════════════════════════════════════════════════════════════════════
# MAXIMUM PERFORMANCE MODE - USA TODOS LOS RECURSOS DISPONIBLES
# ═══════════════════════════════════════════════════════════════════════════════

# TODOS los servidores disponibles - máxima redundancia y uso de CPU
ALL_SERVERS = [
    # === TIER 1: Anycast global (baja latencia garantizada) ===
    "time.google.com", "time1.google.com", "time2.google.com", "time3.google.com", "time4.google.com",
    "time.cloudflare.com",
    "time.apple.com", "time1.apple.com", "time2.apple.com", "time3.apple.com", "time4.apple.com",
    "time.windows.com", "time.microsoft.com",
    "time.facebook.com", "time1.facebook.com", "time2.facebook.com", "time3.facebook.com",
    "time.aws.amazon.com",
    
    # === TIER 2: Laboratorios nacionales (referencia atómica) ===
    "tick.usno.navy.mil", "tock.usno.navy.mil", "ntp2.usno.navy.mil",  # US Naval Observatory
    "time.nist.gov", "time-a-g.nist.gov", "time-b-g.nist.gov", "time-c-g.nist.gov", "time-d-g.nist.gov",
    "ptbtime1.ptb.de", "ptbtime2.ptb.de", "ptbtime3.ptb.de", "ptbtime4.ptb.de",  # PTB Germany
    "ntp1.npl.co.uk", "ntp2.npl.co.uk",  # NPL UK
    "ntp1.inrim.it", "ntp2.inrim.it",  # INRIM Italy
    "ntp.metas.ch",  # METAS Switzerland
    "ntp.nict.jp", "ntp1.jst.mfeed.ad.jp", "ntp2.jst.mfeed.ad.jp",  # Japan
    "time.nrc.ca",  # NRC Canada
    "clock.isc.org", "clock2.isc.org",  # ISC
    
    # === TIER 3: Pools regionales (alta disponibilidad) ===
    "0.pool.ntp.org", "1.pool.ntp.org", "2.pool.ntp.org", "3.pool.ntp.org",
    "0.north-america.pool.ntp.org", "1.north-america.pool.ntp.org", "2.north-america.pool.ntp.org", "3.north-america.pool.ntp.org",
    "0.europe.pool.ntp.org", "1.europe.pool.ntp.org", "2.europe.pool.ntp.org", "3.europe.pool.ntp.org",
    "0.asia.pool.ntp.org", "1.asia.pool.ntp.org", "2.asia.pool.ntp.org",
    "0.south-america.pool.ntp.org", "1.south-america.pool.ntp.org",
    "0.oceania.pool.ntp.org", "1.oceania.pool.ntp.org",
    "0.africa.pool.ntp.org", "1.africa.pool.ntp.org",
    
    # === TIER 4: Universidades y centros de investigación ===
    "ntp.ubuntu.com", "ntp.debian.org",
    "clock.xmission.com",
    "ntp.ripe.net",
    "ntp.se", "ntp1.sp.se",
]

# USAR TODOS - máximo rendimiento
NTP_SERVERS = ALL_SERVERS

# ═══════════════════════════════════════════════════════════════════════════════
# MAXIMUM PERFORMANCE MODE - Ryzen 7700 (8C/16T @ 5550MHz OC)
# ═══════════════════════════════════════════════════════════════════════════════

# Configuración NTP - MAXIMUM PERFORMANCE (usa TODOS los recursos)
SAMPLES_PER_SERVER = 25              # 25 muestras por servidor (balance rendimiento/tiempo)
WARMUP_SAMPLES = 2                   # Muestras de calentamiento
PARALLEL_WORKERS = 128               # Alto paralelismo
PARALLEL_QUERIES = 16                # 16 consultas paralelas por servidor
INITIAL_TIMEOUT = 3.0                # Timeout inicial más tolerante
REQUEST_TIMEOUT = 3.0                # Timeout por request
SAMPLE_INTERVAL = 0.01               # 10ms entre muestras
MAX_SERVER_DELAY = 0.300             # 300ms máximo (acepta servidores lejanos)
MAX_SERVER_DISPERSION = 0.150        # 150ms dispersión (más tolerante)
REJECT_STRATUM_ABOVE = 5             # Acepta hasta stratum 5
MIN_SAMPLES_FOR_SYNC = 50            # Mínimo 50 muestras

# Configuración PTP (Precision Time Protocol)
PTP_DOMAIN = 0                       # Dominio PTP (0-127)
PTP_INTERFACE = None                 # Auto-detectar interfaz
USE_HARDWARE_TIMESTAMPS = True       # Usar timestamps de hardware si disponible
PTP_SYNC_INTERVAL = 0.1              # 100ms entre samples PTP (muy frecuente)
PTP_ANNOUNCE_TIMEOUT = 1             # Timeout rápido

# Configuración de Multiprocessing - MÁXIMO RENDIMIENTO
USE_MULTIPROCESSING = True           # OBLIGATORIO - bypasses GIL
WORKER_PROCESSES = 24                # 1.5x threads (8C/16T * 1.5) - balance I/O vs CPU

# Configuración de algoritmos avanzados - PRECISION MODE
KALMAN_ENABLED = True                # Filtro de Kalman activo
KALMAN_PROCESS_NOISE = 1e-10         # Ruido proceso bajo = más confianza en modelo
KALMAN_MEASUREMENT_NOISE = 1e-7      # Ajuste dinámico basado en RTT
ALLAN_TAU = 0.25                     # Tau muy bajo = respuesta ultra rápida

# Optimización de red - MAXIMUM THROUGHPUT
DNS_CACHE_TIME = 600                 # Cache DNS 10 minutos
SOCKET_BUFFER_SIZE = 131072          # 128KB buffers (doble)
SYNC_INTERVAL = 30                   # Sincronizar cada 30 segundos (era 60)

# Constantes
NS = 1_000_000_000
US = 1_000_000
MS = 1_000

# PTP Message Types
PTP_SYNC = 0x00
PTP_DELAY_REQ = 0x01
PTP_FOLLOW_UP = 0x08
PTP_DELAY_RESP = 0x09
PTP_ANNOUNCE = 0x0B

# PTP Port
PTP_EVENT_PORT = 319
PTP_GENERAL_PORT = 320

# Colores
G = "\033[92m"  # Verde
Y = "\033[93m"  # Amarillo
R = "\033[91m"  # Rojo
B = "\033[94m"  # Azul
M = "\033[95m"  # Magenta
C = "\033[96m"  # Cian
W = "\033[97m"  # Blanco
D = "\033[90m"  # Gris
X = "\033[0m"   # Reset

# Fuente para display grande
FONT = {
    '0': ["█████", "█   █", "█   █", "█   █", "█████"],
    '1': ["  █  ", " ██  ", "  █  ", "  █  ", "█████"],
    '2': ["█████", "    █", "█████", "█    ", "█████"],
    '3': ["█████", "    █", " ████", "    █", "█████"],
    '4': ["█   █", "█   █", "█████", "    █", "    █"],
    '5': ["█████", "█    ", "█████", "    █", "█████"],
    '6': ["█████", "█    ", "█████", "█   █", "█████"],
    '7': ["█████", "    █", "   █ ", "  █  ", " █   "],
    '8': ["█████", "█   █", "█████", "█   █", "█████"],
    '9': ["█████", "█   █", "█████", "    █", "█████"],
    ':': ["     ", "  █  ", "     ", "  █  ", "     "],
    '.': ["     ", "     ", "     ", "     ", "  █  "],
}


# ═══════════════════════════════════════════════════════════════════════════════
# DETECCIÓN DE HARDWARE PTP
# ═══════════════════════════════════════════════════════════════════════════════

def detect_ptp_capabilities() -> Dict[str, Any]:
    """Detecta soporte de hardware timestamping y PTP en las interfaces de red."""
    capabilities = {
        'ptp_supported': False,
        'hw_timestamp': False,
        'sw_timestamp': False,
        'interface': None,
        'ptp_clock': None,
        'capabilities_list': []
    }
    
    # Solo funciona en Linux
    if not os.path.exists('/sys/class/net/'):
        return capabilities
    
    try:
        interfaces = os.listdir('/sys/class/net/')
    except OSError:
        return capabilities
    
    for iface in interfaces:
        if iface == 'lo':
            continue
        
        # Verificar si la interfaz está activa
        try:
            with open(f'/sys/class/net/{iface}/operstate', 'r') as f:
                if f.read().strip() != 'up':
                    continue
        except (OSError, IOError):
            continue
        
        try:
            result = subprocess.run(
                ['ethtool', '-T', iface],
                capture_output=True,
                text=True,
                timeout=5
            )
            
            if result.returncode != 0:
                continue
            
            output = result.stdout
            
            # Verificar capacidades de timestamp
            if 'hardware-transmit' in output and 'hardware-receive' in output:
                capabilities['hw_timestamp'] = True
                capabilities['interface'] = iface
                capabilities['capabilities_list'].append('HW-TX')
                capabilities['capabilities_list'].append('HW-RX')
            
            if 'software-transmit' in output and 'software-receive' in output:
                capabilities['sw_timestamp'] = True
                if not capabilities['interface']:
                    capabilities['interface'] = iface
                capabilities['capabilities_list'].append('SW-TX')
                capabilities['capabilities_list'].append('SW-RX')
            
            # Buscar PTP Hardware Clock
            if 'PTP Hardware Clock:' in output:
                capabilities['ptp_supported'] = True
                # Extraer número de PHC
                for line in output.split('\n'):
                    if 'PTP Hardware Clock:' in line:
                        parts = line.split(':')
                        if len(parts) >= 2:
                            phc = parts[1].strip()
                            if phc != 'none' and phc.isdigit():
                                capabilities['ptp_clock'] = int(phc)
                        break
            
            # Si encontramos hardware timestamps, usar esta interfaz
            if capabilities['hw_timestamp']:
                break
                
        except (subprocess.TimeoutExpired, FileNotFoundError, OSError):
            continue
    
    return capabilities


# ═══════════════════════════════════════════════════════════════════════════════
# FILTRO DE KALMAN PARA SINCRONIZACIÓN DE RELOJ
# ═══════════════════════════════════════════════════════════════════════════════

class KalmanClockFilter:
    """
    Filtro de Kalman adaptativo para estimación de offset y drift del reloj.
    
    Estado: [offset, drift]
    - offset: diferencia entre reloj local y tiempo de referencia
    - drift: tasa de cambio del offset (ppm)
    
    Modelo de estado:
    - offset[k+1] = offset[k] + drift[k] * dt
    - drift[k+1] = drift[k]
    """
    
    def __init__(self, initial_offset: float = 0.0, initial_drift: float = 0.0):
        # Estado: [offset, drift]
        self.x = np.array([initial_offset, initial_drift])
        
        # Covarianza inicial (alta incertidumbre)
        self.P = np.array([
            [1e-6, 0],      # Varianza del offset
            [0, 1e-12]      # Varianza del drift
        ])
        
        # Ruido del proceso (ajustado para máxima precisión)
        self.Q = np.array([
            [KALMAN_PROCESS_NOISE, 0],     # Ruido del offset (más bajo = más confianza en modelo)
            [0, 1e-18]                      # Ruido del drift
        ])
        
        # Ruido de medición (se ajusta dinámicamente basado en RTT)
        self.R = KALMAN_MEASUREMENT_NOISE
        
        # Historial para ajuste adaptativo
        self.innovation_history = deque(maxlen=50)
        self.last_update_time = time.time()
        
    def predict(self, dt: float) -> None:
        """Paso de predicción del filtro de Kalman."""
        # Matriz de transición de estado
        F = np.array([
            [1, dt],
            [0, 1]
        ])
        
        # Predicción del estado
        self.x = F @ self.x
        
        # Predicción de la covarianza
        self.P = F @ self.P @ F.T + self.Q * dt
        
    def update(self, measurement: float, measurement_uncertainty: float = None) -> Tuple[float, float]:
        """
        Paso de actualización del filtro de Kalman.
        
        Args:
            measurement: Offset medido
            measurement_uncertainty: Incertidumbre de la medición (opcional)
            
        Returns:
            Tuple de (offset_filtrado, drift_filtrado)
        """
        current_time = time.time()
        dt = current_time - self.last_update_time
        self.last_update_time = current_time
        
        # Paso de predicción
        if dt > 0:
            self.predict(dt)
        
        # Ajustar R si se proporciona incertidumbre
        if measurement_uncertainty is not None:
            self.R = measurement_uncertainty ** 2
        
        # Matriz de observación (solo observamos el offset)
        H = np.array([[1, 0]])
        
        # Innovación (residual)
        y = measurement - H @ self.x
        
        # Guardar innovación para ajuste adaptativo
        self.innovation_history.append(y)
        
        # Covarianza de la innovación
        S = H @ self.P @ H.T + self.R
        
        # Ganancia de Kalman
        K = self.P @ H.T / S
        
        # Actualización del estado
        self.x = self.x + K.flatten() * y
        
        # Actualización de la covarianza
        I = np.eye(2)
        self.P = (I - K @ H) @ self.P
        
        # Ajuste adaptativo del ruido de medición
        self._adapt_measurement_noise()
        
        return float(self.x[0]), float(self.x[1])
    
    def _adapt_measurement_noise(self) -> None:
        """Ajusta el ruido de medición basado en las innovaciones recientes."""
        if len(self.innovation_history) < 10:
            return
        
        # Calcular varianza de las innovaciones
        innovations = np.array(self.innovation_history)
        innovation_var = np.var(innovations)
        
        # Ajustar R gradualmente
        expected_var = self.P[0, 0] + self.R
        if innovation_var > expected_var * 2:
            # Las innovaciones son mayores de lo esperado, aumentar R
            self.R *= 1.1
        elif innovation_var < expected_var * 0.5:
            # Las innovaciones son menores de lo esperado, reducir R
            self.R *= 0.9
        
        # Limitar R a valores razonables
        self.R = np.clip(self.R, 1e-12, 1e-3)
    
    def get_state(self) -> Tuple[float, float]:
        """Retorna el estado actual (offset, drift)."""
        return float(self.x[0]), float(self.x[1])
    
    def get_uncertainty(self) -> Tuple[float, float]:
        """Retorna la incertidumbre del estado (std de offset, std de drift)."""
        return float(np.sqrt(self.P[0, 0])), float(np.sqrt(self.P[1, 1]))
    
    def reset(self, offset: float = 0.0, drift: float = 0.0) -> None:
        """Reinicia el filtro con nuevos valores iniciales."""
        self.x = np.array([offset, drift])
        self.P = np.array([[1e-6, 0], [0, 1e-12]])
        self.innovation_history.clear()
        self.last_update_time = time.time()


# ═══════════════════════════════════════════════════════════════════════════════
# SISTEMA DE TRUST SCORING DINÁMICO
# ═══════════════════════════════════════════════════════════════════════════════

class TrustScoringSystem:
    """
    Sistema de puntuación de confianza dinámica para servidores NTP.
    
    Asigna y actualiza scores de confianza a cada servidor en tiempo real
    basándose en:
    - Latencia (delay)
    - Stratum
    - Dispersión
    - Consistencia histórica
    
    Los scores decaen exponencialmente con el tiempo para adaptarse
    a cambios en la calidad del servidor.
    """
    
    def __init__(self):
        self.server_scores: Dict[str, float] = {}
        self.server_history: Dict[str, deque] = {}  # server -> deque of (timestamp, metrics)
        self.decay_rate = 0.95       # Decaimiento por hora
        self.min_score = 0.1
        self.max_score = 10.0
        self.history_size = 50       # Mantener últimas 50 mediciones por servidor
        self.last_decay_time = time.time()
    
    def update_score(self, server: str, metrics: Dict) -> float:
        """
        Actualiza el score de un servidor basado en métricas recientes.
        
        Args:
            server: Nombre del servidor
            metrics: Diccionario con 'delay', 'stratum', 'dispersion'
            
        Returns:
            Nuevo score del servidor
        """
        # Inicializar historial si es nuevo servidor
        if server not in self.server_history:
            self.server_history[server] = deque(maxlen=self.history_size)
            self.server_scores[server] = 5.0  # Score inicial neutro
        
        # Guardar métricas en historial
        self.server_history[server].append((time.time(), metrics))
        
        base_score = self.server_scores[server]
        
        # Calcular factores de calidad (0.0 - 1.0)
        delay = metrics.get('delay', 1.0)
        stratum = metrics.get('stratum', 16)
        dispersion = metrics.get('dispersion', 1.0)
        
        # Factor de latencia: 1.0 para 0ms, ~0.5 para 50ms, ~0.1 para 200ms
        latency_factor = 1.0 / (1.0 + delay * 20)
        
        # Factor de stratum: 1.0 para stratum 1, 0.5 para stratum 2, etc.
        stratum_factor = 1.0 / max(1, stratum)
        
        # Factor de dispersión: 1.0 para 0ms, ~0.5 para 10ms
        dispersion_factor = 1.0 / (1.0 + dispersion * 100)
        
        # Factor de consistencia: basado en varianza histórica
        consistency_factor = self._calculate_consistency(server)
        
        # Nuevo score (promedio ponderado)
        new_score = (
            latency_factor * 0.4 +
            stratum_factor * 0.3 +
            dispersion_factor * 0.2 +
            consistency_factor * 0.1
        ) * 10
        
        # Suavizado con score anterior (70% anterior, 30% nuevo)
        smoothed = base_score * 0.7 + new_score * 0.3
        
        # Limitar a rango válido
        self.server_scores[server] = max(self.min_score, min(self.max_score, smoothed))
        
        return self.server_scores[server]
    
    def _calculate_consistency(self, server: str) -> float:
        """Calcula factor de consistencia basado en varianza histórica de offsets."""
        if server not in self.server_history:
            return 0.5  # Valor neutro para servidores nuevos
        
        history = self.server_history[server]
        if len(history) < 3:
            return 0.5
        
        # Extraer offsets del historial
        offsets = [m.get('offset', 0) for _, m in history if 'offset' in m]
        if len(offsets) < 3:
            return 0.5
        
        # Calcular varianza
        variance = np.var(offsets)
        
        # Convertir varianza a factor (menor varianza = mayor consistencia)
        # varianza de 0 -> factor 1.0, varianza de 1ms² -> factor ~0.5
        consistency = 1.0 / (1.0 + variance * 1e6)
        
        return float(consistency)
    
    def apply_decay(self) -> None:
        """Aplica decaimiento temporal a todos los scores."""
        current_time = time.time()
        hours_elapsed = (current_time - self.last_decay_time) / 3600
        
        if hours_elapsed >= 1.0:
            decay_factor = self.decay_rate ** hours_elapsed
            for server in self.server_scores:
                # Decaer hacia el valor neutro (5.0)
                current = self.server_scores[server]
                neutral = 5.0
                self.server_scores[server] = neutral + (current - neutral) * decay_factor
            
            self.last_decay_time = current_time
    
    def get_score(self, server: str) -> float:
        """Obtiene el score actual de un servidor."""
        return self.server_scores.get(server, 5.0)
    
    def get_best_servers(self, n: int = 10) -> List[str]:
        """
        Retorna los n mejores servidores según score actual.
        
        Args:
            n: Número de servidores a retornar
            
        Returns:
            Lista de nombres de servidores ordenados por score descendente
        """
        self.apply_decay()  # Aplicar decaimiento antes de seleccionar
        
        sorted_servers = sorted(
            self.server_scores.items(),
            key=lambda x: x[1],
            reverse=True
        )
        return [server for server, score in sorted_servers[:n]]
    
    def get_all_scores(self) -> Dict[str, float]:
        """Retorna todos los scores actuales."""
        self.apply_decay()
        return self.server_scores.copy()
    
    def get_server_stats(self, server: str) -> Dict:
        """Retorna estadísticas detalladas de un servidor."""
        if server not in self.server_history:
            return {'server': server, 'score': 5.0, 'samples': 0}
        
        history = self.server_history[server]
        delays = [m.get('delay', 0) for _, m in history if 'delay' in m]
        
        return {
            'server': server,
            'score': self.server_scores.get(server, 5.0),
            'samples': len(history),
            'avg_delay': np.mean(delays) if delays else 0,
            'min_delay': np.min(delays) if delays else 0,
            'consistency': self._calculate_consistency(server)
        }


# ═══════════════════════════════════════════════════════════════════════════════
# FUNCIONES DE ESTADÍSTICA AVANZADA
# ═══════════════════════════════════════════════════════════════════════════════

def allan_deviation(offsets: np.ndarray, tau: float = 1.0) -> float:
    """
    Calcula la desviación de Allan para evaluar la estabilidad del reloj.
    
    La desviación de Allan es una medida de la estabilidad de frecuencia
    de un oscilador. Valores más bajos indican mayor estabilidad.
    
    Args:
        offsets: Array de offsets medidos
        tau: Intervalo de muestreo en segundos
        
    Returns:
        Desviación de Allan (adimensional)
    """
    n = len(offsets)
    if n < 3:
        return float('inf')
    
    # Calcular diferencias de fase
    phase_diffs = np.diff(offsets)
    
    # Allan variance: AVAR(tau) = 0.5 * <(y[k+1] - y[k])^2>
    m = len(phase_diffs) // 2
    if m < 1:
        return float('inf')
    
    # Usar método solapado para mejor estimación
    allan_var = 0.0
    count = 0
    for i in range(n - 2):
        diff = offsets[i + 2] - 2 * offsets[i + 1] + offsets[i]
        allan_var += diff ** 2
        count += 1
    
    if count == 0:
        return float('inf')
    
    allan_var /= (2 * count * tau ** 2)
    
    return float(np.sqrt(allan_var))


def robust_drift_estimation(times: np.ndarray, offsets: np.ndarray) -> Tuple[float, float, float]:
    """
    Estima el drift del reloj usando regresión Theil-Sen robusta.
    
    La regresión Theil-Sen es resistente a outliers (hasta 29.3% de datos corruptos).
    
    Args:
        times: Array de timestamps
        offsets: Array de offsets correspondientes
        
    Returns:
        Tuple de (slope, intercept, stderr)
    """
    if len(times) < 4:
        return 0.0, 0.0, float('inf')
    
    try:
        # Normalizar tiempos para mejor precisión numérica
        t0 = times[0]
        times_normalized = times - t0
        
        # Regresión Theil-Sen
        slope, intercept, lo_slope, up_slope = theilslopes(offsets, times_normalized)
        
        # Estimar error estándar desde el intervalo de confianza
        stderr = (up_slope - lo_slope) / 4  # Aproximadamente 2 sigma
        
        return float(slope), float(intercept), float(stderr)
    except Exception:
        # Fallback a regresión lineal simple
        try:
            slope, intercept, _, _, stderr = stats.linregress(times - times[0], offsets)
            return float(slope), float(intercept), float(stderr) if stderr else 0.0
        except Exception:
            return 0.0, 0.0, float('inf')


# ═══════════════════════════════════════════════════════════════════════════════
# MUESTRA DE TIEMPO (COMÚN PARA NTP Y PTP)
# ═══════════════════════════════════════════════════════════════════════════════

class TimeSample:
    """Muestra de tiempo genérica (base para NTP y PTP)."""
    __slots__ = ('source', 'offset', 'delay', 'timestamp', 'quality_score', 
                 'protocol', 'hw_timestamp')
    
    def __init__(self, source: str, offset: float, delay: float, 
                 protocol: str = 'NTP', hw_timestamp: bool = False):
        self.source = source
        self.offset = offset
        self.delay = delay
        self.timestamp = time.time()
        self.protocol = protocol
        self.hw_timestamp = hw_timestamp
        self.quality_score = self._calculate_quality()
    
    def _calculate_quality(self) -> float:
        """Calcula score de calidad base."""
        score = 1.0
        # Penalizar por delay alto
        score *= 1.0 / (1.0 + self.delay * 10)
        # Bonus por hardware timestamp
        if self.hw_timestamp:
            score *= 2.0
        # Bonus por PTP
        if self.protocol == 'PTP':
            score *= 1.5
        return score


class NTPSample:
    """Muestra NTP con metadatos completos."""
    __slots__ = ('server', 'offset', 'delay', 'stratum', 'dispersion', 
                 'reference_time', 'precision', 'leap', 'version', 'mode',
                 'timestamp')
    
    def __init__(self, server: str, response: ntplib.NTPStats):
        self.server = server
        self.offset = response.offset
        self.delay = response.delay
        self.stratum = response.stratum
        self.dispersion = response.root_dispersion
        self.reference_time = response.ref_time
        self.precision = response.precision
        self.leap = response.leap
        self.version = response.version
        self.mode = response.mode
        self.timestamp = time.time()
    
    @property
    def quality_score(self) -> float:
        """Calcula un score de calidad basado en múltiples factores."""
        if self.stratum == 0:
            return 0.0
        
        score = 1.0
        # Penalizar por stratum alto
        score *= 1.0 / (1.0 + math.log(self.stratum))
        # Penalizar por delay
        score *= 1.0 / (1.0 + self.delay * 10)
        # Penalizar por dispersión
        score *= 1.0 / (1.0 + self.dispersion * 5)
        # Bonus por stratum 1
        if self.stratum == 1:
            score *= 1.5
        return score


# ═══════════════════════════════════════════════════════════════════════════════
# MOTORES DE SINCRONIZACIÓN BASE
# ═══════════════════════════════════════════════════════════════════════════════

class BaseSyncEngine(ABC):
    """Clase base abstracta para motores de sincronización."""
    
    def __init__(self):
        self.samples: List[TimeSample] = []
        self.history = deque(maxlen=1000)
        self.last_sync = 0
        self.clock_drift = 0.0
        self.quality_metrics = {}
        self.kalman_filter = KalmanClockFilter() if KALMAN_ENABLED else None
        
    @abstractmethod
    def sync(self) -> Tuple[float, float, Dict]:
        """Ejecuta sincronización y retorna (offset, uncertainty, metrics)."""
        pass
    
    def get_kalman_state(self) -> Optional[Tuple[float, float]]:
        """Retorna estado del filtro de Kalman si está habilitado."""
        if self.kalman_filter:
            return self.kalman_filter.get_state()
        return None


class PTPSyncEngine(BaseSyncEngine):
    """
    Motor de sincronización usando Precision Time Protocol (IEEE 1588).
    
    Requiere soporte de hardware timestamps en la NIC para máxima precisión.
    Implementa un cliente PTP simplificado que puede sincronizar con
    grandmasters PTP en la red local.
    """
    
    def __init__(self, interface: str = None, domain: int = PTP_DOMAIN):
        super().__init__()
        self.interface = interface
        self.domain = domain
        self.hw_capabilities = detect_ptp_capabilities()
        self.sequence_id = 0
        self.sync_socket = None
        self.event_socket = None
        self.grandmaster_id = None
        self.last_sync_time = None
        self.last_follow_up_time = None
        self.ptp_offset = 0.0
        self.ptp_delay = 0.0
        
        # Usar interfaz detectada si no se especifica
        if self.interface is None:
            self.interface = self.hw_capabilities.get('interface')
        
    def _create_ptp_socket(self, port: int, multicast: bool = True) -> Optional[socket.socket]:
        """Crea socket para comunicación PTP."""
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            
            if hasattr(socket, 'SO_REUSEPORT'):
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            
            sock.bind(('', port))
            
            if multicast:
                # Unirse al grupo multicast PTP
                mreq = struct.pack('4sl', socket.inet_aton('224.0.1.129'), socket.INADDR_ANY)
                sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
            
            sock.settimeout(2.0)
            return sock
        except Exception as e:
            return None
    
    def _parse_ptp_timestamp(self, data: bytes, offset: int) -> float:
        """Parsea timestamp PTP (48 bits segundos + 32 bits nanosegundos)."""
        try:
            seconds_hi = struct.unpack('>H', data[offset:offset+2])[0]
            seconds_lo = struct.unpack('>I', data[offset+2:offset+6])[0]
            nanoseconds = struct.unpack('>I', data[offset+6:offset+10])[0]
            
            seconds = (seconds_hi << 32) | seconds_lo
            return seconds + nanoseconds / 1e9
        except Exception:
            return 0.0
    
    def _send_delay_request(self) -> Optional[float]:
        """Envía mensaje Delay_Req y retorna timestamp de envío."""
        if not self.event_socket:
            return None
        
        try:
            self.sequence_id = (self.sequence_id + 1) & 0xFFFF
            
            # Construir mensaje Delay_Req simplificado
            msg = bytearray(44)
            msg[0] = PTP_DELAY_REQ | 0x02  # messageType + versionPTP
            msg[1] = 0x02  # versionPTP
            struct.pack_into('>H', msg, 2, 44)  # messageLength
            msg[4] = self.domain
            struct.pack_into('>H', msg, 30, self.sequence_id)
            
            t1 = time.time()
            self.event_socket.sendto(msg, ('224.0.1.129', PTP_EVENT_PORT))
            return t1
        except Exception:
            return None
    
    def sync_with_software_timestamps(self) -> Tuple[float, float]:
        """
        Sincronización PTP usando timestamps de software.
        Menos precisa que hardware timestamps pero funciona en cualquier sistema.
        """
        try:
            # Crear sockets si no existen
            if not self.event_socket:
                self.event_socket = self._create_ptp_socket(PTP_EVENT_PORT)
            if not self.sync_socket:
                self.sync_socket = self._create_ptp_socket(PTP_GENERAL_PORT)
            
            if not self.event_socket or not self.sync_socket:
                return 0.0, 1.0
            
            # Esperar mensaje Sync
            try:
                data, addr = self.event_socket.recvfrom(1024)
                t2 = time.time()  # Timestamp de recepción
                
                if len(data) >= 34 and (data[0] & 0x0F) == PTP_SYNC:
                    # Extraer timestamp del mensaje Sync
                    t1 = self._parse_ptp_timestamp(data, 34)
                    
                    # Esperar Follow_Up para timestamp preciso
                    try:
                        fu_data, _ = self.sync_socket.recvfrom(1024)
                        if len(fu_data) >= 44 and (fu_data[0] & 0x0F) == PTP_FOLLOW_UP:
                            t1 = self._parse_ptp_timestamp(fu_data, 34)
                    except socket.timeout:
                        pass
                    
                    # Enviar Delay_Req
                    t3 = self._send_delay_request()
                    
                    # Esperar Delay_Resp
                    try:
                        resp_data, _ = self.sync_socket.recvfrom(1024)
                        t4 = time.time()
                        
                        if len(resp_data) >= 44 and (resp_data[0] & 0x0F) == PTP_DELAY_RESP:
                            t4_ptp = self._parse_ptp_timestamp(resp_data, 34)
                            if t4_ptp > 0:
                                t4 = t4_ptp
                    except socket.timeout:
                        t4 = time.time()
                    
                    if t1 > 0 and t3:
                        # Calcular offset y delay usando fórmulas PTP estándar
                        # offset = ((t2 - t1) + (t3 - t4)) / 2
                        # delay = ((t2 - t1) + (t4 - t3)) / 2
                        offset = ((t2 - t1) - (t4 - t3)) / 2
                        delay = ((t2 - t1) + (t4 - t3)) / 2
                        
                        self.ptp_offset = offset
                        self.ptp_delay = delay
                        
                        return offset, delay
                        
            except socket.timeout:
                pass
                
            return self.ptp_offset, self.ptp_delay
            
        except Exception:
            return 0.0, 1.0
    
    def collect_ptp_samples(self, num_samples: int = 10) -> List[TimeSample]:
        """Recolecta múltiples muestras PTP."""
        samples = []
        
        for _ in range(num_samples):
            offset, delay = self.sync_with_software_timestamps()
            # Solo aceptar muestras con delay válido (>0 y <1s) y offset no-cero
            # Un offset de exactamente 0.0 con delay pequeño indica timeout/sin respuesta
            if 0.001 < delay < 1.0 and (abs(offset) > 1e-9 or delay > 0.01):
                sample = TimeSample(
                    source=f"PTP:{self.interface or 'sw'}",
                    offset=offset,
                    delay=delay,
                    protocol='PTP',
                    hw_timestamp=self.hw_capabilities.get('hw_timestamp', False)
                )
                samples.append(sample)
            time.sleep(PTP_SYNC_INTERVAL)
        
        return samples
    
    def sync(self) -> Tuple[float, float, Dict]:
        """Ejecuta sincronización PTP completa."""
        if not self.hw_capabilities.get('interface'):
            # No hay interfaz disponible, retornar valores por defecto
            return 0.0, 1.0, {'ptp_available': False}
        
        print(f"{D}  Sincronizando via PTP en {self.interface}...{X}")
        
        samples = self.collect_ptp_samples(10)
        
        if not samples:
            return 0.0, 1.0, {'ptp_available': False, 'ptp_samples': 0}
        
        # Calcular estadísticas
        offsets = np.array([s.offset for s in samples])
        delays = np.array([s.delay for s in samples])
        
        # Filtrar outliers
        if len(offsets) > 3:
            q1, q3 = np.percentile(offsets, [25, 75])
            iqr = q3 - q1
            mask = (offsets >= q1 - 1.5 * iqr) & (offsets <= q3 + 1.5 * iqr)
            offsets = offsets[mask]
            delays = delays[mask]
        
        offset = float(np.median(offsets))
        uncertainty = float(np.std(offsets)) if len(offsets) > 1 else float(np.min(delays) / 2)
        
        # Actualizar filtro de Kalman
        if self.kalman_filter:
            offset, _ = self.kalman_filter.update(offset, uncertainty)
        
        metrics = {
            'ptp_available': True,
            'ptp_samples': len(samples),
            'ptp_hw_timestamps': self.hw_capabilities.get('hw_timestamp', False),
            'mean_delay': float(np.mean(delays)),
            'interface': self.interface,
            'clock_drift_ppm': self.clock_drift * 1e6
        }
        
        self.last_sync = time.time()
        
        return offset, uncertainty, metrics
    
    def close(self):
        """Cierra sockets PTP."""
        if self.event_socket:
            try:
                self.event_socket.close()
            except:
                pass
        if self.sync_socket:
            try:
                self.sync_socket.close()
            except:
                pass


# ═══════════════════════════════════════════════════════════════════════════════
# FUNCIÓN DE WORKER PARA MULTIPROCESSING
# ═══════════════════════════════════════════════════════════════════════════════

def _query_ntp_server_worker(args: Tuple[str, float]) -> Optional[Tuple[str, List[Dict]]]:
    """
    Worker function para consultar servidor NTP (compatible con multiprocessing).
    
    Debe ser una función a nivel de módulo para ser pickleable.
    Retorna diccionarios en lugar de objetos NTPSample para serialización.
    """
    server, timeout = args
    samples_data = []
    client = ntplib.NTPClient()
    
    try:
        socket.setdefaulttimeout(timeout)
        
        # Primera muestra para validar conectividad (filtros relajados)
        try:
            resp = client.request(server, version=4, timeout=INITIAL_TIMEOUT)
            # Solo rechazar si stratum es inválido (0) o muy alto (>15)
            # El filtrado estricto se hace después en statistical_filtering
            if resp.stratum == 0 or resp.stratum > 15:
                return None
        except Exception:
            return None
        
        # Tomar muestras - guardar TODAS, el filtrado fino se hace después
        for i in range(SAMPLES_PER_SERVER):
            try:
                resp = client.request(server, version=4, timeout=REQUEST_TIMEOUT)
                
                # Guardar muestra si tiene stratum válido (1-15)
                if 1 <= resp.stratum <= 15:
                    sample_data = {
                        'server': server,
                        'offset': resp.offset,
                        'delay': resp.delay,
                        'stratum': resp.stratum,
                        'dispersion': resp.root_dispersion,
                        'reference_time': resp.ref_time,
                        'precision': resp.precision,
                        'leap': resp.leap,
                        'version': resp.version,
                        'mode': resp.mode,
                        'timestamp': time.time()
                    }
                    samples_data.append(sample_data)
                
                if i < SAMPLES_PER_SERVER - 1:
                    time.sleep(SAMPLE_INTERVAL)  # Intervalo mínimo entre muestras
                    
            except Exception:
                continue
        
        return (server, samples_data) if samples_data else None
        
    except Exception:
        return None


def _reconstruct_ntp_sample(data: Dict) -> Any:
    """Reconstruye un objeto similar a NTPSample desde un diccionario."""
    
    class NTPSampleFromDict:
        __slots__ = ('server', 'offset', 'delay', 'stratum', 'dispersion', 
                     'reference_time', 'precision', 'leap', 'version', 'mode',
                     'timestamp')
        
        def __init__(self, d):
            self.server = d['server']
            self.offset = d['offset']
            self.delay = d['delay']
            self.stratum = d['stratum']
            self.dispersion = d['dispersion']
            self.reference_time = d['reference_time']
            self.precision = d['precision']
            self.leap = d['leap']
            self.version = d['version']
            self.mode = d['mode']
            self.timestamp = d['timestamp']
        
        @property
        def quality_score(self) -> float:
            if self.stratum == 0:
                return 0.0
            score = 1.0
            score *= 1.0 / (1.0 + math.log(self.stratum))
            score *= 1.0 / (1.0 + self.delay * 10)
            score *= 1.0 / (1.0 + self.dispersion * 5)
            if self.stratum == 1:
                score *= 1.5
            return score
    
    return NTPSampleFromDict(data)


class TimeSyncEngine:
    """
    Motor principal de sincronización NTP con algoritmos avanzados.
    Soporta multiprocessing para máximo paralelismo real.
    
    Incluye:
    - Sistema de Trust Scoring dinámico
    - Clustering DBSCAN para consenso
    - Filtrado agresivo por stratum y delay
    """
    
    def __init__(self):
        self.samples: List[NTPSample] = []
        self.history = deque(maxlen=1000)
        self.last_sync = 0
        self.clock_drift = 0.0
        self.quality_metrics = {}
        self.kalman_filter = KalmanClockFilter() if KALMAN_ENABLED else None
        self.use_multiprocessing = USE_MULTIPROCESSING
        self.worker_count = WORKER_PROCESSES or (cpu_count() * 2)
        self.trust_system = TrustScoringSystem()  # Sistema de trust scoring
        self.best_cluster_servers: List[str] = []  # Servidores del mejor cluster
        
    def query_server(self, server: str, timeout: float) -> Optional[List[NTPSample]]:
        """Consulta un servidor NTP con múltiples muestras y validación."""
        samples = []
        client = ntplib.NTPClient()
        
        try:
            # Resolución DNS con timeout
            socket.setdefaulttimeout(timeout)
            
            # Primera muestra para validar conectividad (filtros relajados)
            try:
                resp = client.request(server, version=4, timeout=INITIAL_TIMEOUT)
                # Solo rechazar si stratum es inválido
                if resp.stratum == 0 or resp.stratum > 15:
                    return None
            except Exception:
                return None
            
            # Tomar muestras - guardar TODAS, el filtrado fino se hace después
            for i in range(SAMPLES_PER_SERVER):
                try:
                    resp = client.request(server, version=4, timeout=REQUEST_TIMEOUT)
                    sample = NTPSample(server, resp)
                    
                    # Guardar si tiene stratum válido (1-15)
                    if 1 <= sample.stratum <= 15:
                        samples.append(sample)
                    
                    # Pequeña pausa entre muestras
                    if i < SAMPLES_PER_SERVER - 1:
                        time.sleep(0.02)
                        
                except Exception:
                    continue
            
            return samples if len(samples) > 0 else None
            
        except Exception:
            return None
    
    def collect_samples_parallel(self) -> Dict[str, List[NTPSample]]:
        """
        Recolecta muestras de todos los servidores en paralelo.
        Usa multiprocessing para paralelismo real (bypassing GIL) si está habilitado.
        """
        all_samples = {}
        
        if self.use_multiprocessing:
            # Usar multiprocessing para paralelismo real
            return self._collect_with_multiprocessing()
        else:
            # Fallback a threading (útil para debugging)
            return self._collect_with_threading()
    
    def _collect_with_multiprocessing(self) -> Dict[str, List[NTPSample]]:
        """Recolección usando multiprocessing.Pool para máximo paralelismo."""
        all_samples = {}
        
        # Preparar argumentos para workers
        args_list = [(server, REQUEST_TIMEOUT) for server in NTP_SERVERS]
        
        try:
            # Usar Pool con número óptimo de workers
            num_workers = min(self.worker_count, len(NTP_SERVERS))
            
            with Pool(processes=num_workers) as pool:
                # map_async permite mejor manejo de timeouts
                results = pool.map_async(
                    _query_ntp_server_worker, 
                    args_list,
                    chunksize=max(1, len(NTP_SERVERS) // num_workers)
                )
                
                # Esperar resultados con timeout (aumentado para muchos servidores)
                try:
                    # Timeout dinámico: 5 segundos por servidor + 30 base
                    dynamic_timeout = 30 + (len(NTP_SERVERS) * 5)
                    raw_results = results.get(timeout=dynamic_timeout)
                except Exception as e:
                    print(f"{Y}  ⚠ Timeout esperando resultados ({e}), reintentando con threading...{X}")
                    return self._collect_with_threading()
                
                # Procesar resultados
                completed = 0
                total_samples = 0
                for result in raw_results:
                    if result:
                        server, samples_data = result
                        # Reconstruir objetos NTPSample desde diccionarios
                        samples = [_reconstruct_ntp_sample(d) for d in samples_data]
                        all_samples[server] = samples
                        completed += 1
                        total_samples += len(samples)
                
                print(f"{D}  • {completed:3d}/{len(NTP_SERVERS)} servidores respondieron ({total_samples} muestras){X} {C}[multiprocessing]{X}")
                
                # Si ninguno respondió, mostrar diagnóstico
                if completed == 0:
                    print(f"{Y}  ⚠ Ningún servidor respondió. Posibles causas:{X}")
                    print(f"{Y}    - Filtros muy estrictos (delay>{MAX_SERVER_DELAY*1000:.0f}ms, disp>{MAX_SERVER_DISPERSION*1000:.0f}ms, stratum>{REJECT_STRATUM_ABOVE}){X}")
                    print(f"{Y}    - Firewall bloqueando puerto UDP 123{X}")
                    print(f"{Y}    - Problemas de conectividad de red{X}")
                
        except Exception as e:
            print(f"{Y}  ⚠ Multiprocessing falló ({e}), usando threading...{X}")
            return self._collect_with_threading()
        
        return all_samples
    
    def _collect_with_threading(self) -> Dict[str, List[NTPSample]]:
        """Recolección usando ThreadPoolExecutor (fallback)."""
        all_samples = {}
        
        with ThreadPoolExecutor(max_workers=PARALLEL_WORKERS) as executor:
            future_to_server = {
                executor.submit(self.query_server, server, REQUEST_TIMEOUT): server 
                for server in NTP_SERVERS
            }
            
            completed = 0
            for future in as_completed(future_to_server, timeout=PARALLEL_WORKERS * 2):
                server = future_to_server[future]
                try:
                    result = future.result(timeout=1.0)
                    if result:
                        all_samples[server] = result
                        completed += 1
                        
                        if completed % 5 == 0:
                            print(f"{D}  • {completed:3d}/{len(NTP_SERVERS)} servidores respondieron{X}", 
                                  end='\r', flush=True)
                            
                except Exception:
                    continue
        
        print(f"{D}  • {len(all_samples):3d}/{len(NTP_SERVERS)} servidores respondieron{X} {D}[threading]{X}")
        return all_samples
    
    def statistical_filtering(self, samples: List[NTPSample]) -> List[NTPSample]:
        """
        Filtra muestras usando métodos estadísticos avanzados.
        
        Filtros aplicados (modo agresivo):
        1. Stratum máximo (REJECT_STRATUM_ABOVE)
        2. Delay máximo (MAX_SERVER_DELAY)
        3. Dispersión máxima (MAX_SERVER_DISPERSION)
        4. IQR para outliers de offset
        5. Z-score (3 sigma)
        6. Delay relativo a mediana
        """
        if len(samples) < 3:
            return samples
        
        # Convertir a numpy para cálculos rápidos
        offsets = np.array([s.offset for s in samples])
        delays = np.array([s.delay for s in samples])
        stratums = np.array([s.stratum for s in samples])
        dispersions = np.array([s.dispersion for s in samples])
        
        # 0. Filtro de stratum (AGGRESSIVE - solo stratum <= REJECT_STRATUM_ABOVE)
        stratum_mask = stratums <= REJECT_STRATUM_ABOVE
        
        # 1. Filtro de delay estricto (MAX_SERVER_DELAY = 50ms)
        delay_strict_mask = delays <= MAX_SERVER_DELAY
        
        # 2. Filtro de dispersión estricto (MAX_SERVER_DISPERSION = 10ms)
        dispersion_mask = dispersions <= MAX_SERVER_DISPERSION
        
        # 3. Filtro IQR (Interquartile Range)
        Q1 = np.percentile(offsets, 25)
        Q3 = np.percentile(offsets, 75)
        IQR = Q3 - Q1
        iqr_mask = (offsets >= Q1 - 1.5 * IQR) & (offsets <= Q3 + 1.5 * IQR)
        
        # 4. Filtro Z-score (3 sigma)
        z_scores = np.abs(stats.zscore(offsets))
        z_mask = z_scores < 3
        
        # 5. Filtro por delay relativo a mediana
        delay_median = np.median(delays)
        delay_relative_mask = delays < delay_median * 2  # Más estricto: 2x en lugar de 3x
        
        # Combinar máscaras (todas deben cumplirse)
        combined_mask = (stratum_mask & delay_strict_mask & dispersion_mask & 
                        iqr_mask & z_mask & delay_relative_mask)
        
        # Filtrar muestras
        filtered = [s for s, m in zip(samples, combined_mask) if m]
        
        # Actualizar trust scores para todas las muestras
        for sample in samples:
            self.trust_system.update_score(sample.server, {
                'delay': sample.delay,
                'stratum': sample.stratum,
                'dispersion': sample.dispersion,
                'offset': sample.offset
            })
        
        # Si filtramos demasiado, relajar solo los filtros estadísticos (no calidad)
        if len(filtered) < max(3, len(samples) * 0.2):
            # Mantener filtros de calidad, relajar estadísticos
            relaxed_mask = stratum_mask & delay_strict_mask & dispersion_mask
            filtered = [s for s, m in zip(samples, relaxed_mask) if m]
            
            # Si aún muy pocos, usar solo stratum
            if len(filtered) < 3:
                filtered = [s for s, m in zip(samples, stratum_mask) if m]
        
        return filtered
    
    def calculate_offset_ensemble(self, samples: List[NTPSample]) -> Tuple[float, float]:
        """Calcula el offset usando un conjunto de algoritmos."""
        if not samples:
            return 0.0, 1.0
        
        offsets = np.array([s.offset for s in samples])
        weights = np.array([s.quality_score for s in samples])
        weights = weights / weights.sum() if weights.sum() > 0 else np.ones_like(weights) / len(weights)
        
        # Método 1: Mediana ponderada
        median_result = weighted_median(offsets, weights)
        
        # Método 2: Media truncada (elimina outliers)
        sorted_offsets = np.sort(offsets)
        trim = len(sorted_offsets) // 10
        trimmed_mean = np.mean(sorted_offsets[trim:-trim]) if trim > 0 else np.mean(sorted_offsets)
        
        # Método 3: Media ponderada por calidad
        weighted_mean = np.sum(offsets * weights)
        
        # Método 4: Huber M-estimator
        if USE_SCIPY and len(offsets) >= 5:
            try:
                huber_result, _ = stats.huber(offsets)
            except:
                huber_result = np.median(offsets)
        else:
            huber_result = np.median(offsets)
        
        # Método 5: Kernel density estimation (moda)
        if len(offsets) >= 5:
            try:
                kde = stats.gaussian_kde(offsets)
                x_range = np.linspace(min(offsets), max(offsets), 100)
                y_range = kde(x_range)
                mode_result = x_range[np.argmax(y_range)]
            except:
                mode_result = np.median(offsets)
        else:
            mode_result = np.median(offsets)
        
        # Combinar resultados
        results = [median_result, trimmed_mean, weighted_mean, huber_result, mode_result]
        final_offset = np.median(results)
        
        # Calcular incertidumbre
        uncertainties = []
        
        # 1. Desviación estándar de los algoritmos
        algo_std = np.std(results)
        
        # 2. Error estándar de las muestras
        sample_std = np.std(offsets)
        sample_se = sample_std / np.sqrt(len(offsets))
        
        # 3. Máxima desviación entre algoritmos
        max_dev = np.max(np.abs(results - final_offset))
        
        # 4. Incerteza por delay mínimo
        min_delay = min(s.delay for s in samples)
        delay_unc = min_delay / 2
        
        # Combinar incertidumbres (raíz cuadrada de la suma de cuadrados)
        final_uncertainty = np.sqrt(
            algo_std**2 + 
            sample_se**2 + 
            (max_dev/2)**2 + 
            delay_unc**2
        )
        
        return float(final_offset), float(final_uncertainty)
    
    def calibrate_clock_drift(self, current_offset: float) -> float:
        """
        Calibra el drift del reloj local usando regresión Theil-Sen robusta.
        
        La regresión Theil-Sen es resistente a outliers (hasta 29.3% de datos corruptos),
        lo que la hace ideal para estimación de drift en presencia de ruido de red.
        """
        current_time = time.time()
        self.history.append((current_time, current_offset))
        
        if len(self.history) < 10:
            return 0.0
        
        # Extraer datos del historial
        times = np.array([h[0] for h in self.history])
        offsets = np.array([h[1] for h in self.history])
        
        # Usar los últimos 100 puntos para estimación robusta
        n_points = min(100, len(times))
        times_recent = times[-n_points:]
        offsets_recent = offsets[-n_points:]
        
        # Usar regresión Theil-Sen robusta
        slope, _, stderr = robust_drift_estimation(times_recent, offsets_recent)
        
        # Solo actualizar si la estimación es confiable
        if stderr < float('inf') and abs(slope) < 1e-3:  # Max 1000 ppm
            # Suavizar el drift con promedio exponencial
            alpha = 0.3  # Factor de suavizado
            self.clock_drift = alpha * slope + (1 - alpha) * self.clock_drift
        
        return self.clock_drift
    
    def sync(self) -> Tuple[float, float, Dict]:
        """
        Ejecuta el proceso completo de sincronización con algoritmos avanzados.
        
        Usa clustering DBSCAN para consenso y trust scoring dinámico.
        """
        mode_str = "multiprocessing" if self.use_multiprocessing else "threading"
        print(f"{D}  Escaneando {len(NTP_SERVERS)} servidores NTP élite [{mode_str}]...{X}")
        
        # Recolectar muestras
        all_samples_dict = self.collect_samples_parallel()
        
        if not all_samples_dict:
            print(f"{R}  ✗ No se pudo contactar ningún servidor{X}")
            return 0.0, 1.0, {}
        
        # Combinar todas las muestras
        all_samples = []
        for server_samples in all_samples_dict.values():
            all_samples.extend(server_samples)
        
        print(f"{D}  • {len(all_samples)} muestras recolectadas de {len(all_samples_dict)} servidores{X}")
        
        # Verificar mínimo de muestras para modo precisión
        if len(all_samples) < MIN_SAMPLES_FOR_SYNC:
            print(f"{Y}  ⚠ Muestras insuficientes ({len(all_samples)}/{MIN_SAMPLES_FOR_SYNC}) para modo precisión{X}")
        
        # Filtrar estadísticamente (incluye filtrado por stratum)
        filtered_samples = self.statistical_filtering(all_samples)
        rejected = len(all_samples) - len(filtered_samples)
        print(f"{D}  • {len(filtered_samples)} muestras después del filtrado ({rejected} rechazadas){X}")
        
        # Calcular offset e incertidumbre usando CLUSTERING DBSCAN
        raw_offset, raw_uncertainty, best_servers = cluster_based_offset(filtered_samples)
        self.best_cluster_servers = best_servers
        
        if best_servers:
            print(f"{D}  • Cluster principal: {', '.join(best_servers[:3])}...{X}")
        
        # Aplicar filtro de Kalman si está habilitado
        if self.kalman_filter:
            offset, kalman_drift = self.kalman_filter.update(raw_offset, raw_uncertainty)
            kalman_offset_std, kalman_drift_std = self.kalman_filter.get_uncertainty()
            # Usar la incertidumbre del Kalman si es menor
            uncertainty = min(raw_uncertainty, kalman_offset_std)
        else:
            offset = raw_offset
            kalman_drift = 0.0
            kalman_offset_std = raw_uncertainty
            kalman_drift_std = 0.0
            uncertainty = raw_uncertainty
        
        # Calibrar drift del reloj con Theil-Sen robusto
        drift = self.calibrate_clock_drift(offset)
        
        # Calcular desviación de Allan para estabilidad del reloj
        offsets_array = np.array([s.offset for s in filtered_samples])
        adev = allan_deviation(offsets_array, tau=ALLAN_TAU)
        
        # Obtener mejores servidores según trust scoring
        top_trusted = self.trust_system.get_best_servers(5)
        
        # Métricas de calidad extendidas
        quality_metrics = {
            'total_servers': len(all_samples_dict),
            'total_samples': len(all_samples),
            'filtered_samples': len(filtered_samples),
            'mean_stratum': float(np.mean([s.stratum for s in filtered_samples])) if filtered_samples else 0,
            'mean_delay': float(np.mean([s.delay for s in filtered_samples])) if filtered_samples else 0,
            'mean_dispersion': float(np.mean([s.dispersion for s in filtered_samples])) if filtered_samples else 0,
            'clock_drift_ppm': drift * 1e6,
            'uncertainty_95': uncertainty * 1.96,  # 95% confidence
            # Métricas avanzadas
            'raw_offset': raw_offset,
            'raw_uncertainty': raw_uncertainty,
            'kalman_enabled': KALMAN_ENABLED,
            'kalman_drift': kalman_drift if KALMAN_ENABLED else 0.0,
            'kalman_offset_std': kalman_offset_std if KALMAN_ENABLED else 0.0,
            'kalman_drift_std': kalman_drift_std if KALMAN_ENABLED else 0.0,
            'allan_deviation': adev,
            'multiprocessing': self.use_multiprocessing,
            'worker_count': self.worker_count,
            'protocol': 'NTP',
            # Nuevas métricas de clustering y trust
            'cluster_servers': best_servers,
            'top_trusted_servers': top_trusted,
            'clustering_method': 'DBSCAN',
        }
        
        self.last_sync = time.time()
        
        return offset, uncertainty, quality_metrics


# ═══════════════════════════════════════════════════════════════════════════════
# MOTOR HÍBRIDO (AUTO-SELECCIÓN PTP/NTP)
# ═══════════════════════════════════════════════════════════════════════════════

class HybridSyncEngine:
    """
    Motor de sincronización híbrido que auto-selecciona entre PTP y NTP.
    
    Prioriza PTP si hay soporte de hardware, pero mantiene NTP como
    fuente adicional para validación cruzada y redundancia.
    
    Estrategia:
    1. Si PTP con HW timestamps disponible -> usar como fuente primaria
    2. Si solo PTP software disponible -> combinar con NTP
    3. Si no hay PTP -> usar NTP exclusivamente
    """
    
    def __init__(self):
        self.hw_capabilities = detect_ptp_capabilities()
        self.ptp_engine = None
        self.ntp_engine = TimeSyncEngine()
        self.primary_protocol = 'NTP'
        self.kalman_filter = KalmanClockFilter() if KALMAN_ENABLED else None
        self.last_sync = 0
        
        # Intentar inicializar PTP si hay soporte
        if self.hw_capabilities.get('interface'):
            try:
                self.ptp_engine = PTPSyncEngine(
                    interface=self.hw_capabilities.get('interface')
                )
                if self.hw_capabilities.get('hw_timestamp'):
                    self.primary_protocol = 'PTP-HW'
                else:
                    self.primary_protocol = 'PTP-SW'
            except Exception:
                self.ptp_engine = None
        
        print(f"{D}  Modo de sincronización: {self.primary_protocol}{X}")
        if self.hw_capabilities.get('hw_timestamp'):
            print(f"{G}  ✓ Hardware timestamps disponibles{X}")
        if self.hw_capabilities.get('interface'):
            print(f"{D}  Interfaz: {self.hw_capabilities['interface']}{X}")
    
    def sync(self) -> Tuple[float, float, Dict]:
        """
        Ejecuta sincronización híbrida combinando PTP y NTP.
        
        Returns:
            Tuple de (offset, uncertainty, metrics)
        """
        ptp_offset = None
        ptp_uncertainty = None
        ptp_metrics = {}
        
        ntp_offset = None
        ntp_uncertainty = None
        ntp_metrics = {}
        
        # Intentar PTP primero si está disponible
        if self.ptp_engine and self.primary_protocol.startswith('PTP'):
            try:
                ptp_offset, ptp_uncertainty, ptp_metrics = self.ptp_engine.sync()
                if ptp_metrics.get('ptp_samples', 0) == 0:
                    ptp_offset = None  # PTP falló
            except Exception:
                ptp_offset = None
        
        # Siempre ejecutar NTP para redundancia y validación
        ntp_offset, ntp_uncertainty, ntp_metrics = self.ntp_engine.sync()
        
        # Combinar resultados
        # IMPORTANTE: Validar que PTP tenga datos reales (no solo timeouts con offset=0)
        ptp_is_valid = (
            ptp_offset is not None and 
            ptp_metrics.get('ptp_samples', 0) > 0 and
            (abs(ptp_offset) > 1e-9 or ptp_uncertainty < 1e-6)  # PTP debe tener offset real o muy baja incertidumbre
        )
        
        # Si PTP retorna 0.0 pero NTP tiene offset significativo, PTP no está sincronizando realmente
        if ptp_is_valid and ntp_offset is not None:
            if abs(ptp_offset) < 1e-9 and abs(ntp_offset) > 1e-6:
                print(f"{Y}  ⚠ PTP sin grandmaster detectado (offset=0), usando NTP{X}")
                ptp_is_valid = False
        
        if ptp_is_valid:
            if self.hw_capabilities.get('hw_timestamp'):
                # PTP con HW timestamps es más preciso
                final_offset = ptp_offset
                final_uncertainty = ptp_uncertainty
                primary_source = 'PTP-HW'
            else:
                # PTP software: promediar con NTP ponderado por incertidumbre
                if ptp_uncertainty < ntp_uncertainty:
                    w_ptp = 0.7
                else:
                    w_ptp = 0.4
                w_ntp = 1 - w_ptp
                final_offset = w_ptp * ptp_offset + w_ntp * ntp_offset
                final_uncertainty = np.sqrt(
                    (w_ptp * ptp_uncertainty)**2 + (w_ntp * ntp_uncertainty)**2
                )
                primary_source = 'PTP-SW+NTP'
        else:
            # Solo NTP disponible o PTP no válido
            final_offset = ntp_offset
            final_uncertainty = ntp_uncertainty
            primary_source = 'NTP'
        
        # Aplicar filtro de Kalman global
        if self.kalman_filter:
            final_offset, kalman_drift = self.kalman_filter.update(
                final_offset, final_uncertainty
            )
            kalman_std, _ = self.kalman_filter.get_uncertainty()
            final_uncertainty = min(final_uncertainty, kalman_std)
        
        # Construir métricas combinadas
        combined_metrics = {
            **ntp_metrics,  # Base: métricas NTP
            'primary_source': primary_source,
            'ptp_available': ptp_is_valid,  # Solo marcar como disponible si es válido
            'ptp_hw_timestamps': self.hw_capabilities.get('hw_timestamp', False) and ptp_is_valid,
            'protocol': primary_source,
        }
        
        # Añadir métricas PTP si disponibles
        if ptp_metrics:
            combined_metrics['ptp_offset'] = ptp_offset
            combined_metrics['ptp_uncertainty'] = ptp_uncertainty
            combined_metrics['ptp_samples'] = ptp_metrics.get('ptp_samples', 0)
        
        # Añadir métricas NTP para comparación
        combined_metrics['ntp_offset'] = ntp_offset
        combined_metrics['ntp_uncertainty'] = ntp_uncertainty
        
        self.last_sync = time.time()
        
        return final_offset, final_uncertainty, combined_metrics
    
    def get_status(self) -> Dict:
        """Retorna estado actual del motor híbrido."""
        return {
            'primary_protocol': self.primary_protocol,
            'ptp_available': self.ptp_engine is not None,
            'hw_timestamps': self.hw_capabilities.get('hw_timestamp', False),
            'interface': self.hw_capabilities.get('interface'),
            'ptp_clock': self.hw_capabilities.get('ptp_clock'),
            'capabilities': self.hw_capabilities.get('capabilities_list', []),
            'kalman_enabled': KALMAN_ENABLED,
            'multiprocessing': USE_MULTIPROCESSING
        }
    
    def close(self):
        """Limpia recursos."""
        if self.ptp_engine:
            self.ptp_engine.close()


def weighted_median(values: np.ndarray, weights: np.ndarray) -> float:
    """Calcula la mediana ponderada."""
    if len(values) == 0:
        return 0.0
    
    indices = np.argsort(values)
    sorted_values = values[indices]
    sorted_weights = weights[indices]
    
    cumsum = np.cumsum(sorted_weights)
    target = cumsum[-1] / 2.0
    
    idx = np.searchsorted(cumsum, target)
    
    if idx == len(sorted_values):
        return float(sorted_values[-1])
    elif idx == 0:
        return float(sorted_values[0])
    else:
        # Interpolación
        w1 = cumsum[idx-1]
        w2 = cumsum[idx]
        v1 = sorted_values[idx-1]
        v2 = sorted_values[idx]
        
        if w2 == w1:
            return float(v2)
        
        return float(v1 + (v2 - v1) * (target - w1) / (w2 - w1))


def cluster_based_offset(samples: List) -> Tuple[float, float, List[str]]:
    """
    Algoritmo de consenso por clustering DBSCAN para cálculo de offset.
    
    Estrategia:
    1. Agrupa servidores que están de acuerdo entre sí (dentro de 1ms)
    2. Selecciona el cluster más grande y con menor latencia
    3. Usa solo ese cluster para el cálculo final
    
    Args:
        samples: Lista de NTPSample o similar con .offset, .delay, .server
        
    Returns:
        Tuple de (offset, uncertainty, best_servers_list)
    """
    if len(samples) < 10:
        # Fallback para pocas muestras
        if not samples:
            return 0.0, 1.0, []
        offsets = np.array([s.offset for s in samples])
        delays = np.array([s.delay for s in samples])
        weights = 1.0 / (delays + 0.001)
        weights /= weights.sum()
        offset = float(np.sum(offsets * weights))
        uncertainty = float(np.std(offsets)) if len(offsets) > 1 else 1.0
        servers = list(set(s.server for s in samples))[:3]
        return offset, uncertainty, servers
    
    # Extraer datos
    offsets = np.array([s.offset for s in samples])
    delays = np.array([s.delay for s in samples])
    servers = [s.server for s in samples]
    
    # DBSCAN clustering con epsilon de 1ms (0.001 segundos)
    # Esto agrupa muestras que están dentro de 1ms entre sí
    clustering = DBSCAN(eps=0.001, min_samples=3).fit(offsets.reshape(-1, 1))
    
    # Encontrar el mejor cluster
    best_cluster = -1
    best_score = -np.inf
    cluster_info = {}
    
    for cluster_id in set(clustering.labels_):
        if cluster_id == -1:  # Ignorar outliers
            continue
        
        mask = clustering.labels_ == cluster_id
        cluster_size = np.sum(mask)
        cluster_offsets = offsets[mask]
        cluster_delays = delays[mask]
        
        mean_delay = np.mean(cluster_delays)
        cluster_std = np.std(cluster_offsets)
        
        # Score: más tamaño es bueno, menos delay es bueno, menos std es bueno
        # Ponderación: tamaño * 0.5, delay inverso, std inverso
        score = (cluster_size * 0.5) - (mean_delay * 100) - (cluster_std * 1000)
        
        cluster_info[cluster_id] = {
            'score': score,
            'size': cluster_size,
            'mean_delay': mean_delay,
            'std': cluster_std,
            'mask': mask
        }
        
        if score > best_score:
            best_score = score
            best_cluster = cluster_id
    
    if best_cluster == -1:
        # No se encontraron clusters válidos, usar fallback ponderado por delay
        weights = 1.0 / (delays + 0.001)
        weights /= weights.sum()
        offset = float(np.sum(offsets * weights))
        uncertainty = float(np.std(offsets))
        unique_servers = list(set(servers))[:3]
        return offset, uncertainty, unique_servers
    
    # Usar el mejor cluster para cálculo final
    info = cluster_info[best_cluster]
    best_mask = info['mask']
    best_offsets = offsets[best_mask]
    best_delays = delays[best_mask]
    best_servers = [servers[i] for i in range(len(servers)) if best_mask[i]]
    
    # Media ponderada por delay inverso dentro del cluster
    weights = 1.0 / (best_delays + 0.001)
    weights /= weights.sum()
    final_offset = float(np.sum(best_offsets * weights))
    
    # Incertidumbre: combinación de std del cluster y contribución del delay
    cluster_std = info['std']
    mean_delay = info['mean_delay']
    final_uncertainty = float(np.sqrt(cluster_std**2 + (mean_delay / 2)**2))
    
    # Limitar incertidumbre mínima al delay mínimo / 2
    min_delay = float(np.min(best_delays))
    final_uncertainty = max(final_uncertainty, min_delay / 2)
    
    # Servidores únicos del mejor cluster (top 5)
    unique_best_servers = list(set(best_servers))[:5]
    
    return final_offset, final_uncertainty, unique_best_servers


def format_nanoseconds(ns: float) -> str:
    """Formatea nanosegundos a una representación legible."""
    abs_ns = abs(ns)
    
    if abs_ns >= 1.0:  # Segundos
        return f"{ns:+.6f} s"
    elif abs_ns >= 1e-3:  # Milisegundos
        return f"{ns*1e3:+.3f} ms"
    elif abs_ns >= 1e-6:  # Microsegundos
        return f"{ns*1e6:+.2f} μs"
    elif abs_ns >= 1e-9:  # Nanosegundos
        return f"{ns*1e9:+.1f} ns"
    else:  # Picosegundos
        return f"{ns*1e12:.0f} ps"


def render_big_text(text: str, color: str = G) -> List[str]:
    """Renderiza texto en fuente grande."""
    lines = ["", "", "", "", ""]
    for char in text:
        if char in FONT:
            for i in range(5):
                lines[i] += FONT[char][i] + " "
        else:
            for i in range(5):
                lines[i] += "     "
    
    return [f"{color}{line}{X}" for line in lines]


def display_header(hw_info: Dict = None):
    """Muestra el encabezado de la aplicación con información de hardware."""
    clear_screen()
    print(f"\n\n{G}")
    for line in render_big_text("ATOMIC"):
        print(f"  {line}")
    print()
    for line in render_big_text("TIME"):
        print(f"  {line}")
    print(f"{X}")
    
    print(f"  {D}{'═' * 70}{X}")
    print(f"  {W}Precision Time Synchronization • v4.1 • MAXIMUM PERFORMANCE{X}")
    
    # Mostrar características habilitadas
    features = []
    if KALMAN_ENABLED:
        features.append(f"{C}Kalman{X}")
    if USE_MULTIPROCESSING:
        features.append(f"{C}Multiproc{X}")
    if hw_info:
        if hw_info.get('hw_timestamp'):
            features.append(f"{G}HW-TS{X}")
        if hw_info.get('ptp_supported'):
            features.append(f"{G}PTP{X}")
    
    if features:
        print(f"  {D}Features: {' • '.join(features)}{X}")
    
    print(f"  {D}{'═' * 70}{X}\n")


def clear_screen():
    """Limpia la pantalla."""
    print("\033[2J\033[H", end="", flush=True)


def hide_cursor():
    """Oculta el cursor."""
    print("\033[?25l", end="", flush=True)


def show_cursor():
    """Muestra el cursor."""
    print("\033[?25h", end="", flush=True)


_exiting = False

def signal_handler(sig, frame):
    """Maneja señales de interrupción de forma segura."""
    global _exiting
    if _exiting:
        return  # Evitar doble manejo
    _exiting = True
    show_cursor()
    print(f"\n\n{D}  Saliendo... Gracias por usar Atomic Time Sync!{X}\n")
    os._exit(0)  # Salida inmediata, evita conflicto con multiprocessing


def optimize_system_for_time_sync():
    """
    Optimizaciones a nivel de sistema para máxima precisión de sincronización.
    
    Requiere privilegios de root para:
    - Máxima prioridad de planificador (nice -20)
    - Afinidad de CPU a cores físicos (evita migración)
    - Límites de recursos aumentados
    - Buffers de socket optimizados
    """
    # Verificar privilegios de root
    is_root = os.geteuid() == 0
    if not is_root:
        print(f"{Y}╔══════════════════════════════════════════════════════════════════╗{X}")
        print(f"{Y}║  ADVERTENCIA: Ejecutando sin privilegios de root                  ║{X}")
        print(f"{Y}║                                                                  ║{X}")
        print(f"{Y}║  Algunas optimizaciones no estarán disponibles:                 ║{X}")
        print(f"{Y}║  - Prioridad máxima (nice -20)                                   ║{X}")
        print(f"{Y}║  - Afinidad de CPU                                                ║{X}")
        print(f"{Y}║  - Límites de recursos                                            ║{X}")
        print(f"{Y}║                                                                  ║{X}")
        print(f"{Y}║  Para máxima precisión, ejecuta con:                               ║{X}")
        print(f"{Y}║  sudo python3 atomic_time_sync.py                                ║{X}")
        print(f"{Y}╚══════════════════════════════════════════════════════════════════╝{X}\n")
    
    try:
        # 1. Máxima prioridad en planificador (nice -20)
        os.nice(-20)
        print(f"{G}  ✓ Prioridad de proceso: máxima (nice -20){X}")
    except PermissionError:
        print(f"{Y}  ⚠ No se pudo establecer prioridad máxima{X}")
    
    try:
        # 2. Afinidad de CPU a cores físicos (evita migración entre cores)
        # Usar cores pares (0, 2, 4, 6, 8, 10, 12, 14) = cores físicos en Ryzen
        if hasattr(os, 'sched_setaffinity'):
            physical_cores = {0, 2, 4, 6, 8, 10, 12, 14}
            os.sched_setaffinity(0, physical_cores)
            print(f"{G}  ✓ Afinidad de CPU: cores físicos {sorted(physical_cores)}{X}")
    except (PermissionError, OSError) as e:
        print(f"{Y}  ⚠ No se pudo establecer afinidad de CPU: {e}{X}")
    
    try:
        # 3. Aumentar límites de descriptores de archivo
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        resource.setrlimit(resource.RLIMIT_NOFILE, (min(8192, hard), hard))
        print(f"{G}  ✓ Límite de archivos: {min(8192, hard)}{X}")
    except (ValueError, resource.error) as e:
        print(f"{Y}  ⚠ No se pudo aumentar límite de archivos: {e}{X}")
    
    try:
        # 4. Configurar buffers de socket optimizados
        test_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        test_sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, SOCKET_BUFFER_SIZE)
        test_sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, SOCKET_BUFFER_SIZE)
        test_sock.close()
        print(f"{G}  ✓ Buffers de socket: {SOCKET_BUFFER_SIZE // 1024}KB{X}")
    except (socket.error, OSError) as e:
        print(f"{Y}  ⚠ No se pudo configurar buffers de socket: {e}{X}")
    
    print(f"{G}  ✓ Sistema optimizado para sincronización de alta precisión{X}\n")


def main():
    """
    Función principal con soporte PTP/NTP híbrido y algoritmos avanzados.
    
    MODO AGGRESSIVE PRECISION - Requiere privilegios de root.
    """
    # Configurar manejo de señales
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    # OPTIMIZACIÓN DE SISTEMA (requiere root)
    print(f"\n{G}{'═' * 70}{X}")
    print(f"{G}  ATOMIC TIME SYNC v4.1 - MAXIMUM PERFORMANCE MODE{X}")
    print(f"{G}  {len(NTP_SERVERS)} servidores • {SAMPLES_PER_SERVER} muestras/srv • {WORKER_PROCESSES} workers{X}")
    print(f"{G}{'═' * 70}{X}\n")
    
    print(f"{D}  Optimizando sistema para máxima precisión...{X}\n")
    optimize_system_for_time_sync()
    
    # Configurar terminal
    hide_cursor()
    
    # Detectar capacidades de hardware
    hw_capabilities = detect_ptp_capabilities()
    
    # Inicializar motor híbrido
    display_header(hw_capabilities)
    print(f"{D}  Inicializando motor de sincronización (DBSCAN + Trust Scoring)...{X}\n")
    
    # Usar HybridSyncEngine para auto-selección PTP/NTP
    engine = HybridSyncEngine()
    
    # Mostrar estado del motor
    status = engine.get_status()
    print(f"\n{D}  ╔══════════════════════════════════════════════════════════════════╗{X}")
    print(f"{D}  ║  {W}CONFIGURACIÓN DEL MOTOR v4.1 - MAXIMUM PERFORMANCE{D}              ║{X}")
    print(f"{D}  ╠══════════════════════════════════════════════════════════════════╣{X}")
    print(f"{D}  ║  Protocolo primario: {G}{status['primary_protocol']:.<42}{D}║{X}")
    print(f"{D}  ║  PTP disponible: {G if status['ptp_available'] else Y}{'Sí' if status['ptp_available'] else 'No':.<46}{D}║{X}")
    print(f"{D}  ║  HW Timestamps: {G if status['hw_timestamps'] else Y}{'Sí' if status['hw_timestamps'] else 'No':.<47}{D}║{X}")
    print(f"{D}  ║  Filtro Kalman: {G if status['kalman_enabled'] else Y}{'Activo' if status['kalman_enabled'] else 'Inactivo':.<47}{D}║{X}")
    print(f"{D}  ║  Multiprocessing: {G if status['multiprocessing'] else Y}{'Activo' if status['multiprocessing'] else 'Inactivo':.<45}{D}║{X}")
    if status['interface']:
        print(f"{D}  ║  Interfaz: {C}{status['interface']:.<52}{D}║{X}")
    print(f"{D}  ╚══════════════════════════════════════════════════════════════════╝{X}\n")
    
    # Sincronización inicial
    print(f"{D}  Iniciando sincronización inicial...{X}\n")
    
    offset, uncertainty, metrics = engine.sync()
    
    if metrics.get('filtered_samples', 0) < 3:
        print(f"\n{R}  ✗ Sincronización fallida: muestras insuficientes{X}")
        show_cursor()
        sys.exit(1)
    
    # Mostrar resultados iniciales
    protocol = metrics.get('protocol', 'NTP')
    print(f"\n  {G}✓ Sincronización completada [{protocol}]{X}")
    print(f"  {D}├─ Servidores: {metrics.get('total_servers', 0)}/{len(NTP_SERVERS)}{X}")
    print(f"  {D}├─ Muestras: {metrics.get('filtered_samples', 0)}/{metrics.get('total_samples', 0)}{X}")
    print(f"  {D}├─ Stratum promedio: {metrics.get('mean_stratum', 0):.1f}{X}")
    print(f"  {D}├─ Offset: {format_nanoseconds(offset)}{X}")
    print(f"  {D}├─ Incertidumbre: ±{format_nanoseconds(uncertainty)}{X}")
    print(f"  {D}├─ Drift del reloj: {metrics.get('clock_drift_ppm', 0):+.2f} ppm{X}")
    
    # Métricas avanzadas
    if metrics.get('kalman_enabled'):
        print(f"  {D}├─ Kalman drift: {metrics.get('kalman_drift', 0)*1e6:+.4f} ppm{X}")
    if metrics.get('allan_deviation', float('inf')) < float('inf'):
        print(f"  {D}├─ Allan dev (τ=1s): {metrics.get('allan_deviation', 0):.2e}{X}")
    if metrics.get('ptp_available'):
        print(f"  {D}├─ PTP offset: {format_nanoseconds(metrics.get('ptp_offset', 0))}{X}")
    
    print(f"  {D}└─ Workers: {metrics.get('worker_count', 'N/A')} {'[multiproc]' if metrics.get('multiprocessing') else '[threads]'}{X}\n")
    
    input(f"{D}  Presiona Enter para comenzar monitorización en tiempo real...{X}")
    
    # Bucle principal de monitorización
    last_update = time.time()
    update_interval = SYNC_INTERVAL  # Sincronización frecuente (MAXIMUM PERFORMANCE)
    
    # Variables compartidas para sincronización en segundo plano
    sync_lock = threading.Lock()
    syncing = False
    
    def background_sync():
        nonlocal offset, uncertainty, metrics, last_update, syncing
        new_offset, new_uncertainty, new_metrics = engine.sync()
        with sync_lock:
            offset = new_offset
            uncertainty = new_uncertainty
            metrics = new_metrics
            last_update = time.time()
            syncing = False
    
    while True:
        current_time = time.time()
        
        # Iniciar sincronización en segundo plano si es necesario
        with sync_lock:
            should_sync = current_time - last_update >= update_interval and not syncing
            if should_sync:
                syncing = True
        
        if should_sync:
            sync_thread = threading.Thread(target=background_sync, daemon=True)
            sync_thread.start()
        
        # Leer valores actuales de forma thread-safe
        with sync_lock:
            current_offset = offset
            current_uncertainty = uncertainty
            current_metrics = metrics.copy()
            current_last_update = last_update
            is_syncing = syncing
        
        # Calcular tiempo atómico actual
        atomic_ns = (current_time + current_offset) * NS
        atomic_sec = atomic_ns // NS
        atomic_ns_remainder = atomic_ns % NS
        
        # Crear datetime para formato
        dt = datetime.fromtimestamp(atomic_sec, tz=timezone.utc)
        
        # Limpiar pantalla y mostrar información
        clear_screen()
        
        # Encabezado con protocolo y estado
        sync_indicator = f"{Y}⟳{X} " if is_syncing else ""
        protocol_color = G if current_metrics.get('ptp_available') else Y
        protocol_name = current_metrics.get('protocol', 'NTP')
        
        print(f"\n  {sync_indicator}{G}ATOMIC TIME{X}  {D}UTC {dt.strftime('%Y-%m-%d')}{X}  ", end="")
        print(f"{protocol_color}[{protocol_name}]{X}  ", end="")
        print(f"{G}{current_metrics.get('total_servers', 0)}/{len(NTP_SERVERS)}{X}{D} srv{X}  ", end="")
        print(f"{Y}{current_metrics.get('filtered_samples', 0)}{X}{D} smpl{X}  ", end="")
        print(f"{D}±{format_nanoseconds(current_uncertainty)}{X}")
        print(f"  {D}{'─' * 78}{X}\n")
        
        # Reloj grande
        time_str = dt.strftime('%H:%M:%S')
        for line in render_big_text(time_str, G):
            print(f"  {line}")
        
        # Nanosegundos con formato especial
        ns_str = f"{int(atomic_ns_remainder):09d}"
        print(f"\n  {G}.{W}{ns_str[:3]}{D}{ns_str[3:6]}{D}{ns_str[6:]}{X} {D}nanosegundos{X}\n")
        
        print(f"  {D}{'─' * 78}{X}\n")
        
        # Métricas detalladas - columna izquierda
        print(f"  {D}OFFSET:{X}       {G}{format_nanoseconds(current_offset):>18}{X}    ", end="")
        print(f"{D}ALLAN DEV:{X}  {C}{current_metrics.get('allan_deviation', 0):.2e}{X}")
        
        print(f"  {D}PRECISIÓN:{X}    {W}±{format_nanoseconds(current_uncertainty):>17}{X}    ", end="")
        print(f"{D}KALMAN:{X}     {C}{'Activo' if current_metrics.get('kalman_enabled') else 'Inactivo'}{X}")
        
        print(f"  {D}CONFIANZA 95%:{X} ±{format_nanoseconds(current_metrics.get('uncertainty_95', 0)):>17}    ", end="")
        print(f"{D}WORKERS:{X}    {C}{current_metrics.get('worker_count', 'N/A')}{X}")
        
        print(f"  {D}DRIFT:{X}        {C}{current_metrics.get('clock_drift_ppm', 0):+.4f} ppm{X}             ", end="")
        mode = "multiproc" if current_metrics.get('multiprocessing') else "threads"
        print(f"{D}MODE:{X}       {C}{mode}{X}")
        
        print(f"  {D}STRATUM:{X}      {Y}{current_metrics.get('mean_stratum', 0):.1f}{X}")
        print(f"  {D}DELAY:{X}        {Y}{current_metrics.get('mean_delay', 0)*1000:.2f} ms{X}")
        print(f"  {D}DISPERSIÓN:{X}   {Y}{current_metrics.get('mean_dispersion', 0)*1000:.2f} ms{X}")
        
        # Mostrar info PTP si disponible
        if current_metrics.get('ptp_available'):
            print(f"\n  {D}PTP:{X}          {G}Activo{X} ({current_metrics.get('ptp_samples', 0)} samples)")
            if current_metrics.get('ptp_hw_timestamps'):
                print(f"  {D}HW-TS:{X}        {G}Hardware timestamps activos{X}")
        
        print(f"\n  {D}{'─' * 78}{X}")
        status_msg = "sincronizando..." if is_syncing else f"próxima sync en {max(0, update_interval - (current_time - current_last_update)):.0f}s"
        print(f"  {D}{status_msg} • v4.1 MAXIMUM PERFORMANCE • {len(NTP_SERVERS)} servidores • Ctrl+C para salir{X}")
        
        time.sleep(0.1)


if __name__ == "__main__":
    main()
