package main

import (
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// Все глобальные настройки и общее состояние приложения собраны здесь.
// (asr.go, tts.go и router.go остаются отдельными файлами со своими переменными.)

// ───────────── Сервер прокси ─────────────

const (
	listenPort = 8765
	endPoint   = "wss://uniproxy.alice.yandex.net"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// Заголовки рукопожатия, которые библиотека выставляет сама.
var skipHeaders = map[string]bool{
	"Host":                     true,
	"Upgrade":                  true,
	"Connection":               true,
	"Sec-Websocket-Key":        true,
	"Sec-Websocket-Version":    true,
	"Sec-Websocket-Extensions": true,
	"Sec-Websocket-Protocol":   true,
}

// ───────────── Колонки и SSH ─────────────

const (
	sshUser        = "root"
	sshPassword    = ""
	remoteProgram  = "/data/aliceWithYM/aliceproxy"
	sshDialTimeout = 5 * time.Second
	sshCmdTimeout  = 90 * time.Second
)

// Все колонки, на которых играет музыка при «на всех колонках».
var allStations = []string{
	"192.168.1.110:2222",
	"192.168.1.111:2222",
}

// Публичные ключи Dropbear. При смене прошивки сверить заново через ADB.
var stationKeys = map[string]string{
	"192.168.1.110:2222": "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAINbqLbEeCrFHExEQdeyR0fjx11h811G1wFVGdYNKNM1V",
	"192.168.1.111:2222": "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIC+ERteHssz8W1EE9Vz5BCFG6pXZDZzs18pLftawNWYk",
}

// ───────────── Голосовые команды ─────────────
// Все фразы в нижнем регистре, без знаков препинания.

const defaultTrackQuery = "Ультра чилл в Гелинджике - Лучшая работа в мире"

const verbPlay = "включи"

// «включи <это>» без названия: играет трек по умолчанию.
var defaultMusicPhrases = []string{
	"музыку",
	"другую музыку",
	"новую музыку",
	"ютуб музыку",
	"youtube музыку",
	"ютьюб музыку",
}

// Слова перед названием, которые в название не входят: «включи музыку Хаски на ...».
var fillerWords = []string{"музыку", "песню", "трек", "композицию"}

// Конкретный трек включается только если фраза заканчивается одним из этих
// вариантов (иначе «включи свет» превратилось бы в поиск трека «свет»).
var youtubeSuffixes = []string{
	"на youtube music",
	"на ютуб музыке",
	"на ютьюб музыке",
	"на youtube музыке",
	"на ютуб мьюзик",
	"на ютубе",
	"на youtube",
	"на ютьюбе",
	"в youtube music",
	"в ютуб музыке",
	"в ютьюб музыке",
}

// Групповая команда содержит одну из этих фраз целиком.
var allStationsSuffixes = []string{
	"на всех колонках",
	"на всех станциях",
}

// Команды управления: фраза должна совпасть целиком (так «играй в города» не сработает).
var nextPhrases = []string{"следующий трек", "следующая песня", "включи следующий трек"}
var previousPhrases = []string{"предыдущий трек", "предыдущая песня", "включи предыдущий трек"}
var pausePhrases = []string{"стоп", "пауза", "поставь на паузу", "поставь музыку на паузу"}
var resumePhrases = []string{"продолжай", "продолжи", "продолжай музыку", "продолжи музыку", "играй", "играй дальше"}
var stopPhrases = []string{"останови", "останови музыку", "выключи музыку", "останови музыку на всех колонках", "выключи музыку на всех колонках"}

// Тексты озвучки вместо ответа Яндекса.
const (
	announceDefault   = "Включаю Youtube Music"
	announceTrackFmt  = "Включаю %s на Youtube Music"
	announceAllSuffix = " на всех колонках"
	silentTTS         = "." // почти беззвучная озвучка вместо ответа Яндекса
)

// ───────────── Общее состояние ─────────────

// На один голосовой запрос колонки реагируем один раз
// (итоговый AsrResult может прийти повторно).
var handledReq sync.Map
