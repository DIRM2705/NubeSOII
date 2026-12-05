#!/bin/bash
GRUPO="sftponly"
USUARIO="usr1"
PASSWORD='hardpassword1234*'
ARCHIVO="/etc/ssh/sshd_config"
DIRECTORIO="/srv/sftp/$USUARIO"
CLAVES="/etc/ssh/authorized_keys"
GRUPO_DATOS="nube"                 # Grupo compartido entre el usuario SFTP y server.py
SERVIDOR="${1:-$SUDO_USER}"        # Usuario que ejecuta server.py

# Comprobar que se ejecute como root
if [ "$(id -u)" -ne 0 ]; then
    echo "Error: Ejecute el script con sudo."
    exit 1
fi

# Comprobar el usuario del servidor
if [ -z "$SERVIDOR" ] || ! id "$SERVIDOR" &>/dev/null; then
    echo "Error: Indique el usuario que ejecuta server.py: sudo $0 <usuario>"
    exit 1
fi

# Crear el grupo si no existe
if getent group "$GRUPO" > /dev/null; then
    echo "El grupo '$GRUPO' ya existe."
else
    if groupadd "$GRUPO"; then
        echo "Grupo '$GRUPO' creado correctamente."
    else
        echo "Error: No se pudo crear el grupo."
        exit 1
    fi
fi

# Crear el usuario si no existe
if id "$USUARIO" &>/dev/null; then
    echo "El usuario '$USUARIO' ya existe."
else
    if useradd "$USUARIO"; then
        echo "Usuario '$USUARIO' creado correctamente."
    else
        echo "Error: No se pudo crear el usuario."
        exit 1
    fi
fi

# Establecer contraseña
echo "$USUARIO:$PASSWORD" | chpasswd

# Agregar usuario al grupo SFTP
usermod -aG "$GRUPO" "$USUARIO"

# Crear el grupo de datos y agregar ambos usuarios
groupadd -f "$GRUPO_DATOS"
usermod -aG "$GRUPO_DATOS" "$USUARIO"
usermod -aG "$GRUPO_DATOS" "$SERVIDOR"

# Crear directorio Chroot para el usuario
if [ -d "$DIRECTORIO" ]; then
    echo "El directorio '$DIRECTORIO' ya existe."
else
    mkdir -p "$DIRECTORIO"
    echo "Directorio '$DIRECTORIO' creado correctamente."
fi

# Configurar propietario y permisos del directorio Chroot
chown root:root "$DIRECTORIO"
chmod 755 "$DIRECTORIO"

# Crear directorio para almacenar archivos
mkdir -p "$DIRECTORIO/upload"
chown -R "$USUARIO:$GRUPO_DATOS" "$DIRECTORIO/upload"
chmod -R g+rw "$DIRECTORIO/upload"
chmod 2770 "$DIRECTORIO/upload"    # El 2 hace que los archivos nuevos hereden el grupo

echo "Directorio Chroot configurado correctamente."

# Configurar almacenamiento de claves públicas
mkdir -p "$CLAVES"
chmod 755 "$CLAVES"

# Crear archivo de claves si no existe
if [ ! -f "$CLAVES/$USUARIO" ]; then
    touch "$CLAVES/$USUARIO"
    echo "Archivo de claves creado para $USUARIO."
else
    echo "El archivo de claves de $USUARIO ya existe."
fi

chown root:root "$CLAVES/$USUARIO"
chmod 644 "$CLAVES/$USUARIO"

echo "Ubicación de claves: $CLAVES/$USUARIO"

# Respaldar la configuración antes de modificarla
cp "$ARCHIVO" "$ARCHIVO.bak"

# Configurar SSH para SFTP
if grep -q "^Match Group $GRUPO$" "$ARCHIVO"; then
    echo "La configuración SFTP ya existe."
    # Agregar la máscara de permisos si el bloque aún no la tiene
    sed -i "/^Match Group $GRUPO$/,/^Match /s/^\([[:space:]]*ForceCommand internal-sftp\)[[:space:]]*$/\1 -u 0007/" "$ARCHIVO"
else
    cat <<EOF >> "$ARCHIVO"

Match Group $GRUPO
    ChrootDirectory /srv/sftp/%u
    X11Forwarding no
    AllowTcpForwarding no
    ForceCommand internal-sftp -u 0007
    PubkeyAuthentication yes
    AuthorizedKeysFile /etc/ssh/authorized_keys/%u
    PasswordAuthentication no
EOF

    echo "Configuración SFTP agregada a $ARCHIVO."
fi

# Validar configuración SSH
if sshd -t; then
    systemctl reload ssh
    echo "Servicio SSH recargado correctamente."
else
    echo "Error: La configuración SSH contiene errores."
    cp "$ARCHIVO.bak" "$ARCHIVO"
    exit 1
fi

# Verificar que el usuario del servidor pueda escribir
if sudo -u "$SERVIDOR" sh -c "touch '$DIRECTORIO/upload/x.temp' && rm '$DIRECTORIO/upload/x.temp'"; then
    echo "OK: '$SERVIDOR' puede escribir en $DIRECTORIO/upload"
    echo "Cierre la sesión de '$SERVIDOR' y vuelva a entrar antes de ejecutar server.py"
else
    echo "Error: '$SERVIDOR' no puede escribir en $DIRECTORIO/upload"
    exit 1
fi
