#!/bin/sh
# Fetch the reference broker and client tools into build/ (gitignored).
# The checksum is pinned here, taken from downloads.apache.org.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
name=kafka_2.13-4.4.0
sha=f5ceba8a265ab6bb2d68362b1f6859a95e15d60ef92ba83b43fdf065b557dc18e98d6383c15b9977320e25b3a2c8b6f11decb17b0fa6c0f163423793a0eb95cb
mkdir -p "$root/build"
if [ ! -d "$root/build/$name" ]; then
    tgz=$root/build/$name.tgz
    # archive.apache.org keeps every release; downloads.apache.org only the newest.
    curl -fSL -o "$tgz" "https://archive.apache.org/dist/kafka/4.4.0/$name.tgz"
    echo "$sha  $tgz" | sha512sum -c -
    tar xzf "$tgz" -C "$root/build"
    rm "$tgz"
fi
docker pull -q edenhill/kcat:1.7.1
