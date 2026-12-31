<p align="center"><img src="docs/banner.png" alt="skald-suite-cam" width="100%"></p>

<p align="center">

![Rust](https://img.shields.io/badge/Rust-0f8a6a?style=flat-square) ![Slint](https://img.shields.io/badge/Slint-0f8a6a?style=flat-square) ![Linux](https://img.shields.io/badge/Linux-0f8a6a?style=flat-square) ![licença MIT](https://img.shields.io/badge/licença_MIT-f2bd45?style=flat-square)

</p>

## Descrição

`skald-suite-cam` (v0.1.2) é um aplicativo Rust com interface gráfica em Slint para gerenciamento de dispositivos de câmera. Permite cadastrar, editar, excluir e monitorar dispositivos RTSP/ONVIF, controlar PTZ, visualizar canais ao vivo, reproduzir gravações, organizar mosaicos e criar painéis de mural com capturas periódicas. O cadastro de dispositivos é armazenado em `devices.conf` com criptografia AES-GCM (PBKDF2) e suporte a migração de cadastros legados não criptografados.

## Recursos

- Cadastro de dispositivos com nome, tipo, IP, usuário, senha, porta, marca e quantidade de canais.
- Validação de nomes duplicados e conflitos de arquivos de títulos.
- Armazenamento criptografado do cadastro (`devices.conf`) com trava de exclusão (`devices.lock`) para evitar execuções simultâneas.
- Migração automática de cadastros legados em texto simples.
- Monitoramento em segundo plano de reachability dos dispositivos com notificações via `notify-send`.
- Diagnóstico por canal com sondagem RTSP.
- Controle PTZ ONVIF com enfileiramento serializado, cancelamento e repetição.
- Visualização ao vivo e reprodução de URLs RTSP/MPV.
- Download de trechos de gravação por intervalo de data/hora.
- Mosaico e mural de canais com seleção múltipla, grade automática e atualização periódica de thumbnails.
- Exportação e importação de backups criptografados (`.bak`) via seletor de arquivos.
- Tela de login com bloqueio temporário após múltiplas tentativas falhas de senha.

## Requisitos

- Toolchain Rust/Cargo (edição 2024).
- Dependências declaradas em `Cargo.toml`, incluindo Slint, módulos RTSP/ONVIF, criptografia (AES-GCM/PBKDF2) e diálogos de arquivo (`rfd`).
- Ambiente gráfico compatível com Slint.
- `mpv` e `ffprobe` para vídeo e diagnóstico; `notify-send` e `xdg-open` para notificações e abertura de arquivos.
- Para o instalador shell: utilitários `install`, `notify-send` e diretórios padrão `~/.local`.

## Instalação/Uso

1. Compile o projeto em modo release para gerar o binário `target/release/skald-suite-cam`.
2. Execute o binário diretamente.
3. O instalador shell incluído copia o binário para `~/.local/bin/skald-suite-cam`, o ícone para `~/.local/share/icons/hicolor/192x192/apps/skald-suite-cam.png` e o atalho para `~/.local/share/applications/skald-suite-cam.desktop`, sem exigir privilégios de root.

## Testes

O projeto contém testes de unidade no módulo `#[cfg(test)] mod t`, abrangendo travamento exclusivo do cadastro, leitura e migração seguras do `devices.conf`, detecção de nomes duplicados, gravação atômica, proteção de exportação, diagnóstico, comportamento do mural com imagens inválidas e filtros de exclusão.

## Licença

MIT
