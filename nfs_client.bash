#!/bin/bash

# Configuración NFS
SERVIDOR="172.31.5.109"
EXPORTACION="/srv/sftp/usr1/upload"
PUNTO_MONTAJE="/mnt/nfs"
FSTAB="/etc/fstab"

# Comprobar permisos de administrador
if [ "$(id -u)" -ne 0 ]; then
    echo "Error: Ejecute el script con sudo."
    exit 1
fi

echo "========== CONFIGURANDO CLIENTE NFS =========="

# Identificar distribución
if [ -f /etc/os-release ]; then
    . /etc/os-release
    DISTRO=$ID
else
    echo "No se pudo determinar la distribución."
    exit 1
fi

# Instalar herramientas NFS según la distribución
case "$DISTRO" in
    ubuntu|debian)
        if ! dpkg -s nfs-common &>/dev/null; then
            apt-get update
            apt-get install -y nfs-common || exit 1
            echo "Herramientas NFS instaladas correctamente."
        else
            echo "Las herramientas NFS ya están instaladas."
        fi
        ;;

    arch)
        if ! pacman -Qi nfs-utils &>/dev/null; then
            pacman -Sy --noconfirm
            pacman -S --noconfirm nfs-utils || exit 1
            echo "Herramientas NFS instaladas correctamente."
        else
            echo "Las herramientas NFS ya están instaladas."
        fi
        ;;

    *)
        echo "Error: Distribución no compatible: $DISTRO"
        exit 1
        ;;
esac

# Crear punto de montaje
if [ -d "$PUNTO_MONTAJE" ]; then
    echo "El directorio $PUNTO_MONTAJE ya existe."
else
    mkdir -p "$PUNTO_MONTAJE" || exit 1
    echo "Punto de montaje creado."
fi

# Configurar montaje permanente
ENTRADA="$SERVIDOR:$EXPORTACION $PUNTO_MONTAJE nfs ro,_netdev,nofail 0 0"

if grep -Fq "$SERVIDOR:$EXPORTACION $PUNTO_MONTAJE" "$FSTAB"; then
    echo "El recurso NFS ya está registrado en fstab."
else
    cp "$FSTAB" "$FSTAB.bak"
    echo "$ENTRADA" >> "$FSTAB"
    echo "Montaje permanente configurado."
fi

# Comprobar si ya está montado
if mountpoint -q "$PUNTO_MONTAJE"; then
    echo "El recurso NFS ya está montado."
else
    if mount "$PUNTO_MONTAJE"; then
        echo "Recurso NFS montado correctamente."
    else
        echo "Error: No se pudo montar el recurso NFS."
        echo "Verifique la IP y la conectividad con el servidor."
        exit 1
    fi
fi

# Mostrar información
echo ""
echo "========== INFORMACIÓN DEL MONTAJE =========="
findmnt "$PUNTO_MONTAJE"

echo ""
echo "========== CONTENIDO COMPARTIDO =========="
ls -l "$PUNTO_MONTAJE"

echo ""
echo "========== CONFIGURACIÓN FINALIZADA =========="
