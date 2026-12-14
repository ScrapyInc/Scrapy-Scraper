#!/bin/bash
# Setup script for Git post-checkout hook
# Run this after cloning to enable worktree-aware node_modules junction and .env copying

set -e

echo "Setting up Git post-checkout hook..."

HOOK_PATH="$(git rev-parse --git-common-dir)/hooks/post-checkout"
mkdir -p "$(dirname "$HOOK_PATH")"

cat <<'EOF' > "$HOOK_PATH"
#!/bin/sh
[ "$3" = "1" ] || exit 0

GIT_DIR="$(cd "$(git rev-parse --git-dir)" && pwd)"
COMMON_DIR="$(cd "$(git rev-parse --git-common-dir)" && pwd)"
[ "$GIT_DIR" != "$COMMON_DIR" ] || exit 0

MAIN_ROOT="$(dirname "$COMMON_DIR")"

if [ ! -e "node_modules" ] && [ -d "$MAIN_ROOT/node_modules" ]; then
  WIN_TARGET="$(cygpath -w "$MAIN_ROOT/node_modules")"
  cmd.exe //c mklink //J node_modules "$WIN_TARGET" >/dev/null
fi

if [ ! -f ".env" ] && [ -f "$MAIN_ROOT/.env" ]; then
  cp "$MAIN_ROOT/.env" ".env"
fi
EOF

sed -i 's/\r$//' "$HOOK_PATH"
chmod +x "$HOOK_PATH"

echo "Verifying hook..."
sh -n "$HOOK_PATH" && test -x "$HOOK_PATH" && ls -l "$HOOK_PATH"

echo "✅ Git hooks setup complete!"
echo "   The post-checkout hook will now:"
echo "   - Auto-junction node_modules from main repo to worktrees"
echo "   - Auto-copy .env from main repo to worktrees"
echo "   - Skip main checkout (non-worktree) operations"