#!/bin/bash

# Configuración NFS
USUARIO="usr1"
DIRECTORIO="/srv/sftp/$USUARIO/upload"
RED_CLIENTES="172.31.0.0/20"
ARCHIVO="/etc/exports"

# Comprobar permisos de administrador
if [ "$(id -u)" -ne 0 ]; then
    echo "Error: Ejecute el script con sudo."
    exit 1
fi

echo "========== CONFIGURANDO SERVIDOR NFS =========="

# Instalar servidor NFS
if ! dpkg -s nfs-kernel-server &>/dev/null; then
    apt-get update
    apt-get install -y nfs-kernel-server || exit 1
    echo "Servidor NFS instalado correctamente."
else
    echo "El servidor NFS ya está instalado."
fi

# Crear directorio compartido
if [ -d "$DIRECTORIO" ]; then
    bash ./sftp_script.bash
fi

# Respaldar configuración de exportaciones
cp "$ARCHIVO" "$ARCHIVO.bak"

# Actualizar exportación si ya existe
sed -i "\|^$DIRECTORIO[[:space:]]|d" "$ARCHIVO"

# Registrar directorio compartido
echo "$DIRECTORIO $RED_CLIENTES(ro,sync,no_subtree_check)" >> "$ARCHIVO"

echo "Exportación NFS configurada:"
echo "$DIRECTORIO -> $RED_CLIENTES (solo lectura)"

# Aplicar exportaciones
if exportfs -ra; then
    echo "Exportaciones actualizadas correctamente."
else
    echo "Error al actualizar las exportaciones."
    cp "$ARCHIVO.bak" "$ARCHIVO"
    exit 1
fi

# Habilitar e iniciar servicio
systemctl enable --now nfs-kernel-server

if systemctl is-active --quiet nfs-kernel-server; then
    echo "Servicio NFS activo correctamente."
else
    echo "Error: El servicio NFS no está activo."
    exit 1
fi

# Mostrar exportaciones
echo ""
echo "========== EXPORTACIONES ACTIVAS =========="
exportfs -v

echo ""
echo "========== CONFIGURACIÓN FINALIZADA =========="
