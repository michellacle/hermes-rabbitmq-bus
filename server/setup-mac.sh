#!/bin/sh
# Explicitly invoked on the Mac by the designated administrator only.
set -eu
if [ "$(uname -s)" != Darwin ]; then
  printf '%s\n' 'This setup helper is only for macOS.' >&2
  exit 1
fi
if [ "${1:-}" != '--apply' ] || [ "$#" -ne 1 ]; then
  printf '%s\n' 'Usage: sh server/setup-mac.sh --apply' \
    'Installs RabbitMQ with Homebrew if absent, enables management, and starts the service.' \
    'Review server/README.md and configure logging/admin before continuing.' >&2
  exit 2
fi
command -v brew >/dev/null 2>&1 || { printf '%s\n' 'Install Homebrew first.' >&2; exit 1; }
if ! brew list --formula rabbitmq >/dev/null 2>&1; then
  brew install rabbitmq
fi
prefix=$(brew --prefix)
export PATH="$prefix/sbin:$PATH"
command -v rabbitmq-plugins >/dev/null 2>&1 || { printf '%s\n' 'rabbitmq-plugins not found.' >&2; exit 1; }
# Enable only the needed plugin; never reset or replace existing definitions/config.
rabbitmq-plugins enable --offline rabbitmq_management
# Homebrew handles an already-started service without deleting data.
brew services start rabbitmq
rabbitmqctl await_startup
printf '%s\n' 'RabbitMQ service started. Configure/verify logging and create an administrator per server/README.md.' \
  'Then explicitly run the topology setup and enrollment commands in that guide.'
