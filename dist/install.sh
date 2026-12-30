#!/bin/sh
# Instala o binário release, ícone e atalho no usuário (sem root).
set -e
cd "$(dirname "$0")/.."

# L3: verificar dependências e indicar pacotes quando faltar
for dep in ffmpeg ffprobe mpv notify-send xdg-open; do
    command -v "$dep" >/dev/null 2>&1 || echo "aviso: '$dep' não encontrado no PATH (instale o pacote correspondente)"
done
ldconfig -p 2>/dev/null | grep -q 'libmpv' || echo "aviso: 'libmpv' não encontrado (player embutido não funcionará)"
[ -x target/release/skald-suite-cam ] || { echo "erro: binário release não encontrado; rode 'cargo build --release'" >&2; exit 1; }

install -Dm755 target/release/skald-suite-cam "$HOME/.local/bin/skald-suite-cam"
install -Dm644 dist/skald-suite-cam.png "$HOME/.local/share/icons/hicolor/192x192/apps/skald-suite-cam.png"

# L4: caminho absoluto no atalho para abrir sem depender do PATH da sessão gráfica
apps_dir="$HOME/.local/share/applications"
mkdir -p "$apps_dir"
bin_path="$HOME/.local/bin/skald-suite-cam"
tmp_desktop="$(mktemp "$apps_dir/.skald-suite-cam.desktop.XXXXXX")"
trap 'rm -f "$tmp_desktop"' EXIT INT TERM
EXEC_BIN="$bin_path" awk '
BEGIN {
    p = ENVIRON["EXEC_BIN"]
    out = ""
    for (i = 1; i <= length(p); i++) {
        c = substr(p, i, 1)
        if (c == "\\") out = out "\\\\\\\\"
        else if (c == "\"") out = out "\\\\\""
        else if (c == "$") out = out "\\\\$"
        else if (c == "`") out = out "\\\\`"
        else if (c == "%") out = out "%%"
        else if (c == "\n") exit 1
        else out = out c
    }
    exec_line = "Exec=\"" out "\""
}
$0 == "Exec=skald-suite-cam" { print exec_line; found = 1; next }
{ print }
END { if (!found) exit 1 }
' dist/skald-suite-cam.desktop > "$tmp_desktop"
chmod 644 "$tmp_desktop"
mv -f "$tmp_desktop" "$apps_dir/skald-suite-cam.desktop"
trap - EXIT INT TERM
