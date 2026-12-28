# YTmusicAlice

Голосовое управление YouTube Music на Яндекс Станции, локальный плеер и мультирум.

[Скачать сборку ARM64](https://github.com/pipipupu-ui/YTmusicAlice/releases/latest) · [Документация плеера](YTM.md)

## Установка готовой сборки

Инструкция для первой установки на Станцию с Linux ARM64, BusyBox, Quasar и доступом root по ADB. На уже настроенной колонке не распаковывайте архив поверх действующей программы.

### 1. Скачайте и проверьте архив

Скачайте [aliceproxy-arm64.tar.gz из релиза v1.0.0](https://github.com/pipipupu-ui/YTmusicAlice/releases/download/v1.0.0/aliceproxy-arm64.tar.gz). Откройте PowerShell в папке с архивом. Понадобится `adb` из Android SDK Platform-Tools. Замените IP в переменной на адрес своей колонки.

```powershell
$station = "192.168.1.110:5555"
Get-FileHash .\aliceproxy-arm64.tar.gz -Algorithm SHA256
adb connect $station
adb -s $station shell "id -u; uname -m; df -h /bkupgrade; ls -l /system/vendor/quasar/quasar.cfg"
```

SHA-256 для v1.0.0 — `6321ad19047b75bdc959e49b440bebf324a62c351aa619c1255e29d3c0f05537`.

Продолжайте, если хеш совпал, команды показали `0` и `aarch64`, а файл `quasar.cfg` существует. Для архива и распаковки желательно иметь не менее 40 МиБ свободного места на `/bkupgrade`.

### 2. Скопируйте сборку на колонку

```powershell
adb -s $station shell "mkdir -p /bkupgrade/data/aliceWithYM && ls -la /bkupgrade/data/aliceWithYM"
```

Если каталог пуст (только `.` и `..`), выполните в PowerShell

```powershell
adb -s $station push .\aliceproxy-arm64.tar.gz /bkupgrade/data/aliceWithYM/
adb -s $station shell
```

### 3. Установите и перезагрузите

В открывшейся оболочке колонки выполните

```sh
cd /bkupgrade/data/aliceWithYM &&
gzip -dc aliceproxy-arm64.tar.gz | tar -xkf - &&
./install.sh install && reboot
```

Установщик сохраняет исходный конфиг в `backup/quasar.cfg`, включает автозапуск через `/etc/init.d/S98aliceproxy`, проверяет службу и меняет `uniProxyUrl` на `ws://127.0.0.1:8765/uni.ws`. При перезагрузке ADB отключится. Если установка завершилась ошибкой, сохраните её текст и не перезаписывайте резервную копию.

### 4. Проверьте работу

После загрузки откройте [веб-панель](http://192.168.1.110:22222/) с устройства в той же сети. Подставьте IP своей колонки и оставьте порт `22222`. Найдите трек и проверьте воспроизведение. Панель работает без пароля. Не открывайте порт в интернет.

Для проверки голосового прокси выполните в том же окне PowerShell

```powershell
adb connect $station
adb -s $station shell "/etc/init.d/S98aliceproxy status"
adb -s $station shell "grep 'HTTP 101' /run/aliceproxy/service.log | tail -n 1"
```

Служба должна вернуть состояние плеера. Строка `HTTP 101` подтверждает подключение к Яндексу и может появиться через несколько минут.

Для мультирума установите программу на каждую колонку отдельно. В готовой сборке заданы адреса `192.168.1.110:2222` и `192.168.1.111:2222`. Для других адресов или публичных ключей SSH измените `allStations` и `stationKeys` в [globals.go](globals.go) и пересоберите программу.

### Откат

Чтобы восстановить исходный конфиг Quasar и отключить автозапуск, войдите через `adb -s $station shell` и выполните на колонке

```sh
cd /bkupgrade/data/aliceWithYM && ./install.sh rollback && reboot
```

Файлы программы останутся на диске.

## Сборка для Linux ARM64

Для сборки нужны Go, Python 3 и Docker. Запустите в Bash из корня проекта.

    sh build-native.sh
    GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o dist/aliceproxy .

HTML и CSS встроены в исполняемый файл. Сценарии установки находятся в station.
