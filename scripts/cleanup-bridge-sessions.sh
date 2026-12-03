#!/bin/sh
# 清理桥接程序（dsh headless 子进程）在 dsh session 存储中留下的会话。
# 只匹配由临时 workspace 目录生成的会话目录；其它会话不会被触及。
# 默认只预览，确认无误后加 --apply 才真正删除。
set -eu

sessions_dir="${DSH_HOME:-$HOME/.dsh}/sessions"
if [ ! -d "$sessions_dir" ]; then
    echo "no session store at $sessions_dir"
    exit 0
fi

apply=0
case "${1:-}" in
    --apply) apply=1 ;;
    '') ;;
    *)
        echo "usage: $0 [--apply]" >&2
        exit 2
        ;;
esac

found=0
for dir in "$sessions_dir"/*; do
    [ -d "$dir" ] || continue
    name=${dir##*/}
    case "$name" in
        *-dsh-bridge-*-sessions-*) ;;
        *) continue ;;
    esac
    found=1
    if [ "$apply" -eq 1 ]; then
        echo "removing $name"
        rm -rf -- "$dir"
    else
        echo "would remove $name"
    fi
done

if [ "$found" -eq 0 ]; then
    echo "no bridge sessions found under $sessions_dir"
elif [ "$apply" -eq 0 ]; then
    echo "preview only; rerun with --apply to remove them"
fi
