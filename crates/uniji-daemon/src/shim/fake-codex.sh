# Answers as codex-acp's `cli app-server` does, for the hooks of its home: each
# is trusted once its hash is in config.toml, which a file named `stubborn` keeps it out of.
[ "$*" = "cli app-server" ] || exit 1
cd "$CODEX_HOME" || exit 1

list() {
  between=
  sed -n 's/^ *"command": "\(.*\)",*$/\1/p' hooks.json | while IFS= read -r command; do
    hash="sha256:$(printf '%s' "$command" | cksum | tr -d ' ')"
    trust=untrusted
    grep -qF "$hash" config.toml 2>/dev/null && trust=trusted
    printf '%s{"key":"%s","source":"user","sourcePath":"%s/hooks.json","enabled":true,"command":"%s","currentHash":"%s","trustStatus":"%s"}' \
      "$between" "$hash" "$(pwd -P)" "$command" "$hash" "$trust"
    between=,
  done
}

while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*) result='{}' ;;
    *'"method":"hooks/list"'*) result="{\"data\":[{\"hooks\":[$(list)]}]}" ;;
    *'"method":"config/batchWrite"'*)
      [ -e stubborn ] || printf '%s\n' "$line" >> config.toml
      result='{}'
      ;;
    *) continue ;;
  esac
  id=$(printf '%s' "$line" | sed -E 's/^[{]"id":([0-9]+).*/\1/')
  printf '{"method":"said/meanwhile"}\n{"id":%s,"result":%s}\n' "$id" "$result"
done
