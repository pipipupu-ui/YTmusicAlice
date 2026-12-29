#!/bin/sh
# Run from the extracted, verified release on the Station.
set -eu
umask 077
dir=/bkupgrade/data/aliceWithYM
cd "$dir"
cfg=/system/vendor/quasar/quasar.cfg
hook=/etc/init.d/S98aliceproxy
backup=$dir/backup/quasar.cfg
local_url=ws://127.0.0.1:8765/uni.ws
test "$(pwd -P)" = "$dir"
test -f "$cfg" && test ! -L "$cfg" || exit 1
test -x ./aliceproxy
if [ -f ./S98aliceproxy ]; then
    test -x ./S98aliceproxy
    sh -n ./S98aliceproxy
elif [ "${1:-install}" = install ]; then
    test -x "$hook"
fi
if [ -f ./S98aliceproxy ] && [ -e "$hook" ] && ! cmp -s ./S98aliceproxy "$hook"; then
    echo "Another boot script already exists at $hook" >&2
    exit 1
fi

cleanup() {
    test -f "$backup"
    grep -Fq "$local_url" "$cfg"
    "$hook" status >/dev/null
    rm -f ./aliceproxy-arm64.tar.gz ./S98aliceproxy ./backup/quasar.local
    for lib in /system/vendor/quasar/libquasar_gstreamer.so /system/vendor/quasar/libs/libquasar_gstreamer.so; do
        [ -f "$lib" ] || continue
        case "$(od -An -tu1 -j4 -N1 "$lib" | tr -d ' ')" in
            1) test -x ./ytm-alice-player-armhf && rm -f ./ytm-alice-player-arm64 ;;
            2) test -x ./ytm-alice-player-arm64 && rm -f ./ytm-alice-player-armhf ;;
        esac
        break
    done
}

case "${1:-install}" in
    cleanup) cleanup; exit 0 ;;
    install)
        test "$(grep -c '"uniProxyUrl"' "$cfg")" = 1
        mkdir -p backup
        if [ ! -e "$backup" ]; then
            if grep -Fq "$local_url" "$cfg"; then
                echo "Missing original configuration" >&2
                exit 1
            fi
            cp "$cfg" "$backup"
            chmod 600 "$backup"
            cmp -s "$cfg" "$backup"
        fi
        sed '/"uniProxyUrl"/s|"wss\{0,1\}://[^"]*/uni\.ws"|"ws://127.0.0.1:8765/uni.ws"|' "$cfg" >backup/quasar.local
        grep '"uniProxyUrl"' backup/quasar.local | grep -Fq "$local_url"
        new=backup/quasar.local
        ;;
    rollback)
        test -f "$backup"
        new=$backup
        ;;
    *) echo "Use install or rollback" >&2; exit 2 ;;
esac

if grep -q ' / [^ ]* ro,' /proc/mounts; then
    mount -o remount,rw /
    trap 'sync; mount -o remount,ro /' EXIT
fi
if [ "${1:-install}" = install ]; then
    if [ -f ./S98aliceproxy ]; then
        cp ./S98aliceproxy /etc/init.d/.aliceproxy.new
        chmod 755 /etc/init.d/.aliceproxy.new
        mv /etc/init.d/.aliceproxy.new "$hook"
    fi
    "$hook" start
    "$hook" status >/dev/null
fi
# Keep the original file's owner and permissions. Replace only after validation.
cp -p "$cfg" "$cfg.aliceproxy.new"
cat "$new" >"$cfg.aliceproxy.new"
cmp -s "$new" "$cfg.aliceproxy.new"
mv "$cfg.aliceproxy.new" "$cfg"
if [ "${1:-install}" = rollback ] && [ -f "$hook" ]; then
    mv "$hook" /etc/init.d/.aliceproxy.disabled
fi
if [ "${1:-install}" = install ]; then
    cleanup
fi
sync
grep '"uniProxyUrl"' "$cfg"
