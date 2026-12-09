#!/bin/sh
set -eu
cd -P "$(dirname "$0")/../.."

usage() {
    printf 'Usage: sh sdk/ios/prepare-release.sh MAJOR.MINOR.PATCH [DOWNLOAD_URL_BASE]\n' >&2
    exit 2
}

[ "$#" -ge 1 ] && [ "$#" -le 2 ] || usage
case "$1" in
    *[!0-9.]* | '') usage ;;
esac
printf '%s\n' "$1" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+$' || usage

version=$1
url_base=${2:-"https://github.com/gavinliu/RsProxyCache/releases/download/v$version"}
url_base=${url_base%/}
zip_name="RsProxyCache-$version.zip"
download_url="$url_base/$zip_name"

release_root="$PWD/target/sdk/ios-release"
release="$release_root/$version"
lock="$release.lock"
mkdir -p "$release_root"
if ! mkdir "$lock"; then
    printf 'Release staging directory is locked: %s\n' "$release" >&2
    exit 1
fi
stage=
cleanup() {
    if [ -n "$stage" ]; then rm -rf "$stage"; fi
    rmdir "$lock"
}
trap cleanup EXIT
if [ -e "$release" ]; then
    printf 'Release staging directory already exists: %s\n' "$release" >&2
    exit 1
fi

stage=$(mktemp -d "$release_root/.stage.XXXXXX")
payload="$stage/payload"
xcframework="$payload/sdk/ios/RsProxyCacheCore.xcframework"
sh sdk/ios/build.sh "$xcframework"
sh sdk/ios/verify-link.sh "$xcframework"
mkdir -p "$payload/sdk/ios"
ditto sdk/ios/Sources "$payload/sdk/ios/Sources"

ditto -c -k --norsrc "$payload" "$stage/$zip_name"
rm -rf "$payload"

sha256=$(shasum -a 256 "$stage/$zip_name" | awk '{print $1}')
printf '%s  %s\n' "$sha256" "$zip_name" > "$stage/$zip_name.sha256"

# Build the HTTP-archive release spec while leaving the root spec usable in place.
ruby - "$version" "$download_url" "$sha256" "$stage/RsProxyCache.podspec" <<'RUBY'
version, download_url, sha256, destination = ARGV
spec = File.read('RsProxyCache.podspec')
unless spec.sub!(/^\s*s\.version\s*=.*$/, "  s.version          = '#{version}'")
  abort 'Missing s.version in RsProxyCache.podspec'
end
source_block = <<SOURCE.chomp
  s.source           = {
    :http   => '#{download_url}',
    :sha256 => '#{sha256}'
  }
SOURCE
unless spec.sub!(/^\s*s\.source\s*=\s*\{.*?^\s*\}/m, source_block)
  abort 'Missing s.source in RsProxyCache.podspec'
end
File.write(destination, spec)
RUBY

mv "$stage" "$release"
stage=
printf 'Staged RsProxyCache %s at %s\n' "$version" "$release"
printf 'Archive: %s\n' "$release/$zip_name"
printf 'SHA-256: %s\n' "$sha256"
printf 'Podspec: %s\n' "$release/RsProxyCache.podspec"
