#!/bin/sh
# 把项目内 skills 安装到全局 OpenCode skills 目录(默认 ~/.config/opencode/skills)。
# 用法:./.agents/skills/install-global.sh
#       OPENCODE_SKILLS_DIR=/path ./install-global.sh
set -eu

src=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
dest="${OPENCODE_SKILLS_DIR:-$HOME/.config/opencode/skills}"

mkdir -p "$dest"
for name in docs-system local-issues dev-pipeline; do
	rm -rf "$dest/$name"
	cp -R "$src/$name" "$dest/$name"
	echo "installed $dest/$name"
done
