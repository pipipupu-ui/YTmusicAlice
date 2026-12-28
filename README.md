# YTmusicAlice

Голосовое управление YouTube Music на Яндекс Станции, локальный плеер и мультирум.

[Скачать сборку ARM64](https://github.com/pipipupu-ui/YTmusicAlice/releases/latest) · [Инструкция по установке](YTM.md)

Веб-панель запускается вместе с aliceproxy. Для первой колонки откройте http://192.168.1.110:22222/ . Доступ без пароля в локальной сети. Не открывайте порт в интернет.

Адреса колонок и публичные ключи SSH задаются в globals.go.

## Сборка для Linux ARM64

Для сборки нужны Go, Python 3 и Docker. Запустите в Bash из корня проекта.

    sh build-native.sh
    GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o dist/aliceproxy .

HTML и CSS встроены в исполняемый файл. Сценарии установки находятся в station.
