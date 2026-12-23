#!/bin/sh
set -eu

cd -- "$(dirname -- "$0")"
version=$(awk -F '"' '/^version = "/ { print $2; exit }' Cargo.toml)
image=wxwmoe/piyowa

for option in "$@"; do
    case "$option" in
        --no-cache) ;;
        *) printf 'Usage: %s [--no-cache]\n' "$0" >&2; exit 2 ;;
    esac
done

docker build "$@" --tag "$image:$version" --tag "$image:latest" .
docker image inspect "$image:$version" --format '{{.Id}} {{.Size}} bytes'
