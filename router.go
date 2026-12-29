package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sync"

	"google.golang.org/protobuf/proto"

	server "github.com/freequasar/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/server"
)

// replaceState: замена озвучки Яндекса на нашу для одного голосового запроса колонки.
type replaceState struct {
	reqRef    string         // id голосового запроса колонки
	ourID     string         // id нашего TtsGenerate
	ourStream int64          // номер потока нашей озвучки (из заголовка нашего TtsSpeak)
	haveOur   bool           // ourStream уже известен
	ourFrames [][]byte       // наша озвучка, ждёт момента выпуска
	released  bool           // наша озвучка уже передана колонке
	yaStreams map[int64]bool // потоки собственной озвучки Яндекса, их отбрасываем
}

// routed: что сделать с кадром от Яндекса.
type routed struct {
	pass  bool     // передать исходный кадр колонке без изменений
	extra [][]byte // дополнительные кадры колонке (выпущенная наша озвучка)
	note  string   // пояснение для лога, если кадр не передан
}

type router struct {
	mu      sync.Mutex
	byReq   map[string]*replaceState // id запроса колонки -> состояние
	byOurID map[string]*replaceState // id нашего TtsGenerate -> состояние
}

var rt = &router{
	byReq:   map[string]*replaceState{},
	byOurID: map[string]*replaceState{},
}

// reset забывает всё: у нового соединения номера потоков начинаются заново.
func (r *router) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.byReq = map[string]*replaceState{}
	r.byOurID = map[string]*replaceState{}
}

func (r *router) has(reqRef string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.byReq[reqRef] != nil
}

// register: для запроса колонки reqRef озвучку Яндекса заменяем озвучкой ourID.
func (r *router) register(reqRef, ourID string) {
	if reqRef == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if old := r.byReq[reqRef]; old != nil && old.ourID == "pending-"+reqRef {
		delete(r.byOurID, old.ourID)
		old.ourID = ourID
		r.byOurID[ourID] = old
		return
	}
	st := &replaceState{reqRef: reqRef, ourID: ourID, yaStreams: map[int64]bool{}}
	r.byReq[reqRef] = st
	r.byOurID[ourID] = st
}

// fromYandex решает судьбу кадра от Яндекса. Запись в сеть делает вызывающий.
func (r *router) fromYandex(frame []byte) routed {
	r.mu.Lock()
	defer r.mu.Unlock()

	if bytes.HasPrefix(frame, aapiMagic) {
		if sid, ok := streamControlID(frame); ok {
			return r.onStream(frame, sid)
		}
		var msg server.TServerMessage
		if err := proto.Unmarshal(frame[len(aapiMagic):], &msg); err == nil {
			if ev := msg.GetEvent(); ev != nil {
				return r.onEvent(frame, &msg, ev)
			}
		}
		return routed{pass: true}
	}
	if len(frame) >= 4 { // аудио: первые 4 байта = номер потока
		return r.onStream(frame, int64(binary.BigEndian.Uint32(frame[:4])))
	}
	return routed{pass: true}
}

func (r *router) onEvent(frame []byte, msg *server.TServerMessage, ev *server.TServerMessage_TEvent) routed {
	hdr := ev.GetHeader()
	ref := hdr.GetRefMessageId()

	// 1) Ответ Яндекса на НАШ TtsGenerate: подменяем ref и удерживаем до выпуска.
	if st := r.byOurID[ref]; st != nil {
		if ev.GetTtsSpeak() != nil {
			st.ourStream = hdr.GetStreamId()
			st.haveOur = true
		}
		hdr.RefMessageId = st.reqRef
		out := frame
		if b, err := proto.Marshal(msg); err == nil {
			out = append(append([]byte{}, aapiMagic...), b...)
		}
		if st.released {
			return routed{extra: [][]byte{out}, note: "наш ответ, ref подменён"}
		}
		st.ourFrames = append(st.ourFrames, out)
		return routed{note: "В БУФЕРЕ: наш ответ, ref подменён"}
	}

	// 2) Собственный ответ Яндекса на запрос колонки, который мы заменяем.
	if st := r.byReq[ref]; st != nil {
		switch {
		case ev.GetTtsSpeak() != nil:
			st.yaStreams[hdr.GetStreamId()] = true
			return routed{
				extra: r.release(st),
				note:  fmt.Sprintf("ОТБРОШЕНО: озвучка Яндекса (поток %d), вместо неё выпускаем нашу", hdr.GetStreamId()),
			}
		case ev.GetTtsTimings() != nil:
			return routed{note: "ОТБРОШЕНО: TtsTimings Яндекса"}
		}
	}
	return routed{pass: true}
}

// onStream: аудиокадры и StreamControl привязаны к номеру потока.
func (r *router) onStream(frame []byte, sid int64) routed {
	for _, st := range r.byReq {
		if st.yaStreams[sid] {
			return routed{note: fmt.Sprintf("ОТБРОШЕНО: поток %d (озвучка Яндекса)", sid)}
		}
		if st.haveOur && st.ourStream == sid {
			if st.released {
				return routed{pass: true}
			}
			st.ourFrames = append(st.ourFrames, frame)
			return routed{note: fmt.Sprintf("В БУФЕРЕ: поток %d (наша озвучка)", sid)}
		}
	}
	return routed{pass: true}
}

func (r *router) release(st *replaceState) [][]byte {
	if st.released {
		return nil
	}
	st.released = true
	out := st.ourFrames
	st.ourFrames = nil
	return out
}
