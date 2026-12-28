package main

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"log"
	"sync"
	"sync/atomic"

	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"

	client "github.com/freequasar/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/client"
	event_header "github.com/freequasar/quasar-go-genproto/proto/alice/protos/api/alicekit/events/common/event_header"
	server "github.com/freequasar/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/server"
	tts_generate "github.com/freequasar/quasar-go-genproto/proto/alice/protos/api/alicekit/events/tts_generate"
)

// safeConn: gorilla/websocket разрешает писать в соединение только одной
// горутине одновременно. Пишут несколько (pump, sendTts), поэтому запись
// идёт через мьютекс.
type safeConn struct {
	*websocket.Conn
	mu sync.Mutex
}

func (c *safeConn) Write(messageType int, data []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Conn.WriteMessage(messageType, data)
}

// Текущее соединение с Яндексом (прототип рассчитан на одну колонку).
var currentYandex atomic.Pointer[safeConn]

// newID возвращает случайный UUID v4 в виде строки.
func newID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

// BuildTtsGenerate собирает кадр AAPI+protobuf с запросом озвучки текста.
// Возвращает кадр и id сообщения (в ответе Яндекса он придёт как RefMessageId).
func BuildTtsGenerate(text string) ([]byte, string, error) {
	id := newID()
	msg := &client.TClientMessage{
		Message: &client.TClientMessage_Event{
			Event: &client.TClientMessage_TEvent{
				Header: &event_header.TEventHeader{MessageId: id},
				Event: &client.TClientMessage_TEvent_TtsGenerate{
					TtsGenerate: &tts_generate.TTtsGenerate{
						Text: proto.String(text),
						Lang: proto.String("ru-RU"),
					},
				},
			},
		},
	}
	b, err := proto.Marshal(msg)
	if err != nil {
		return nil, "", err
	}
	return append(append([]byte{}, aapiMagic...), b...), id, nil
}

// sendTts отправляет Яндексу запрос озвучки текста по текущему соединению.
// replyTo: id голосового запроса колонки (RefMessageId его AsrResult). Для него
// router заменит озвучку Яндекса на нашу (см. router.go).
func sendTts(text, replyTo string) {
	ya := currentYandex.Load()
	if ya == nil {
		log.Printf("TtsGenerate: нет соединения с Яндексом")
		return
	}
	frame, id, err := BuildTtsGenerate(text)
	if err != nil {
		log.Printf("TtsGenerate: ошибка сборки: %v", err)
		return
	}
	rt.register(replyTo, id) // до отправки: ответ может прийти очень быстро
	if err := ya.Write(websocket.BinaryMessage, frame); err != nil {
		log.Printf("TtsGenerate: ошибка отправки: %v", err)
		return
	}
	logLeg(legProxyToYandex, fmt.Sprintf("TtsGenerate «%s» id=%s (для запроса колонки %s)", text, short(id), short(replyTo)))
}

// asrRef возвращает RefMessageId события AsrResult: это id голосового запроса
// колонки. Для остальных кадров возвращает пустую строку.
func asrRef(frame []byte) string {
	if !bytes.HasPrefix(frame, aapiMagic) {
		return ""
	}
	var msg server.TServerMessage
	if err := proto.Unmarshal(frame[len(aapiMagic):], &msg); err != nil {
		return ""
	}
	ev := msg.GetEvent()
	if ev.GetAsrResult() == nil {
		return ""
	}
	return ev.GetHeader().GetRefMessageId()
}