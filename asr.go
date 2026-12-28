package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"log"
	"os"
	"regexp"
	"strings"
	"sync"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	client "github.com/freequasar/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/client"
	server "github.com/freequasar/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/server"
)

// Яндекс-события идут как "AAPI" + protobuf, аудио как 4 байта номера потока + Ogg.
var aapiMagic = []byte("AAPI")

// Подписи для лога: кто кому что передал.
const (
	legSpeakerToYandex = "колонка → прокси → Яндекс"
	legYandexToSpeaker = "Яндекс → прокси → колонка"
	legYandexHeld      = "Яндекс → прокси ✗"
	legProxyToYandex   = "прокси → Яндекс"
	legProxyToSpeaker  = "прокси → колонка"
)

var traceFrames = os.Getenv("ALICEPROXY_TRACE") == "1"

func logLeg(leg, what string) {
	if !traceFrames {
		return
	}
	log.Printf("%-27s| %s", leg, what)
}

var directiveRe = regexp.MustCompile(`[a-z]+(?:_[a-z]+)+`)

// directiveWords вытаскивает из кадра слова вида snake_case: в AliceResponse так
// записаны имена директив (player_pause, clear_queue и т.п.). Это быстрый способ
// посмотреть, что Яндекс приказал сделать колонке, без разбора схемы.
func directiveWords(frame []byte) string {
	seen := map[string]bool{}
	var out []string
	for _, w := range directiveRe.FindAllString(string(frame), -1) {
		if !seen[w] {
			seen[w] = true
			out = append(out, w)
		}
	}
	if len(out) > 15 {
		out = out[:15]
	}
	return strings.Join(out, ", ")
}

// short сокращает id сообщения для лога.
func short(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

// kindOf возвращает имя события из типа oneof-обёртки:
// *server.TServerMessage_TEvent_AsrResult -> AsrResult.
func kindOf(v any) string {
	s := fmt.Sprintf("%T", v)
	return s[strings.LastIndex(s, "_")+1:]
}

// AsrText разбирает кадр от Яндекса. Если это AsrResult, возвращает текст
// и признак «фраза закончена» с ok=true, иначе ok=false.
func AsrText(frame []byte) (text string, final bool, ok bool) {
	if !bytes.HasPrefix(frame, aapiMagic) {
		return "", false, false
	}
	var msg server.TServerMessage
	if err := proto.Unmarshal(frame[len(aapiMagic):], &msg); err != nil {
		return "", false, false
	}
	ar := msg.GetEvent().GetAsrResult()
	if ar == nil {
		return "", false, false
	}
	if rec := ar.GetRecognition(); len(rec) > 0 {
		text = rec[0].GetNormalized()
	}
	final = ar.GetEndOfUtt()
	return text, final, true
}

// streamControlID: если кадр является StreamControl (поле 2 верхнего уровня),
// возвращает номер потока (поле 1 внутри). Работает и для кадров колонки, и для
// кадров Яндекса.
func streamControlID(frame []byte) (int64, bool) {
	if !bytes.HasPrefix(frame, aapiMagic) {
		return 0, false
	}
	b := frame[len(aapiMagic):]
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return 0, false
		}
		b = b[n:]
		if num == 2 && typ == protowire.BytesType {
			inner, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return 0, false
			}
			for len(inner) > 0 {
				inum, ityp, in := protowire.ConsumeTag(inner)
				if in < 0 {
					return 0, false
				}
				inner = inner[in:]
				if inum == 1 && ityp == protowire.VarintType {
					v, vn := protowire.ConsumeVarint(inner)
					if vn < 0 {
						return 0, false
					}
					return int64(v), true
				}
				fn := protowire.ConsumeFieldValue(inum, ityp, inner)
				if fn < 0 {
					return 0, false
				}
				inner = inner[fn:]
			}
			return 0, false
		}
		fn := protowire.ConsumeFieldValue(num, typ, b)
		if fn < 0 {
			return 0, false
		}
		b = b[fn:]
	}
	return 0, false
}

// ---- счётчики аудио, чтобы не писать в лог каждый аудиокадр ----

type audioStat struct{ frames, size int }

var (
	audioMu     sync.Mutex
	audioStats  = map[string]*audioStat{}
	lastAsrDesc string
)

// noteAudio учитывает аудиокадр; возвращает true, если это первый кадр потока.
func noteAudio(dir string, sid uint32, size int) bool {
	audioMu.Lock()
	defer audioMu.Unlock()
	k := fmt.Sprintf("%s%d", dir, sid)
	st := audioStats[k]
	first := st == nil
	if first {
		st = &audioStat{}
		audioStats[k] = st
	}
	st.frames++
	st.size += size
	return first
}

// takeAudio возвращает итог по потоку и забывает его.
func takeAudio(dir string, sid uint32) (frames, size int) {
	audioMu.Lock()
	defer audioMu.Unlock()
	k := fmt.Sprintf("%s%d", dir, sid)
	if st := audioStats[k]; st != nil {
		frames, size = st.frames, st.size
		delete(audioStats, k)
	}
	return frames, size
}

func describeStreamEnd(dir string, sid int64, track bool) string {
	if track {
		if n, size := takeAudio(dir, uint32(sid)); n > 0 {
			return fmt.Sprintf("StreamControl, поток %d: конец (аудио: %d кадр., %.1f КБ)", sid, n, float64(size)/1024)
		}
	}
	return fmt.Sprintf("StreamControl, поток %d", sid)
}

func describeAudio(dir string, frame []byte, track bool) (string, bool) {
	if len(frame) < 4 {
		return fmt.Sprintf("неизвестный кадр, %d Б", len(frame)), false
	}
	sid := binary.BigEndian.Uint32(frame[:4])
	if !track {
		return fmt.Sprintf("аудио, поток %d, %d Б", sid, len(frame)), false
	}
	if noteAudio(dir, sid, len(frame)) {
		return fmt.Sprintf("аудио, поток %d: начало (кадр %d Б)", sid, len(frame)), false
	}
	return "", true
}

// DescribeFromSpeaker описывает кадр, который прислала колонка.
// quiet=true: кадр писать в лог не нужно. track=false: не менять счётчики аудио.
func DescribeFromSpeaker(frame []byte, track bool) (desc string, quiet bool) {
	if !bytes.HasPrefix(frame, aapiMagic) {
		return describeAudio("c", frame, track)
	}
	if sid, ok := streamControlID(frame); ok {
		return describeStreamEnd("c", sid, track), false
	}
	var m client.TClientMessage
	if err := proto.Unmarshal(frame[len(aapiMagic):], &m); err != nil {
		return fmt.Sprintf("AAPI, не разобран (%d Б)", len(frame)), false
	}
	ev := m.GetEvent()
	if ev == nil {
		return fmt.Sprintf("AAPI без события (%d Б)", len(frame)), false
	}
	id := short(ev.GetHeader().GetMessageId())
	if tg := ev.GetTtsGenerate(); tg != nil {
		return fmt.Sprintf("TtsGenerate «%s» id=%s", tg.GetText(), id), false
	}
	return fmt.Sprintf("%s id=%s (%d Б)", kindOf(ev.GetEvent()), id, len(frame)), false
}

// DescribeFromYandex описывает кадр, который прислал Яндекс.
func DescribeFromYandex(frame []byte, track bool) (desc string, quiet bool) {
	if !bytes.HasPrefix(frame, aapiMagic) {
		return describeAudio("y", frame, track)
	}
	if sid, ok := streamControlID(frame); ok {
		return describeStreamEnd("y", sid, track), false
	}
	var msg server.TServerMessage
	if err := proto.Unmarshal(frame[len(aapiMagic):], &msg); err != nil {
		return fmt.Sprintf("AAPI, не разобран (%d Б)", len(frame)), false
	}
	ev := msg.GetEvent()
	if ev == nil {
		return fmt.Sprintf("AAPI без события (%d Б)", len(frame)), false
	}
	hdr := ev.GetHeader()
	switch {
	case ev.GetAsrResult() != nil:
		text, final, _ := AsrText(frame)
		if text == "" {
			return "", true // пустые промежуточные результаты не пишем
		}
		d := fmt.Sprintf("AsrResult «%s» итог=%v", text, final)
		if !track {
			return d, false
		}
		audioMu.Lock()
		same := d == lastAsrDesc
		lastAsrDesc = d
		audioMu.Unlock()
		return d, same // повтор того же текста не пишем
	case ev.GetTtsSpeak() != nil:
		return fmt.Sprintf("TtsSpeak, поток %d, ответ на %s", hdr.GetStreamId(), short(hdr.GetRefMessageId())), false
	case ev.GetAliceResponse() != nil:
		return fmt.Sprintf("AliceResponse, ответ на %s (%d Б), слова в кадре: %s",
			short(hdr.GetRefMessageId()), len(frame), directiveWords(frame)), false
	}
	return fmt.Sprintf("%s, ответ на %s (%d Б)", kindOf(ev.GetEvent()), short(hdr.GetRefMessageId()), len(frame)), false
}
