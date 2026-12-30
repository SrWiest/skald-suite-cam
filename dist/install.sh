#!/bin/sh
# Instala o binário release, ícone e atalho no usuário (sem root).
set -e
cd "$(dirname "$0")/.."
install -Dm755 target/release/skald-suite-cam ~/.local/bin/skald-suite-cam
install -Dm644 dist/skald-suite-cam.png ~/.local/share/icons/hicolor/192x192/apps/skald-suite-cam.png
install -Dm644 dist/skald-suite-cam.desktop ~/.local/share/applications/skald-suite-cam.desktop
