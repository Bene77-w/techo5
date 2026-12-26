package realtime

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"
)

const metaSessionCreated = `{"event_id":"s1","type":"session.created","message":{"type":"session.created","session":{"audio":{"output":{"voice":"canopy"}}}}}`

// metaSent are the client events of a type the fake provider got, in order.
func metaSent(f *fakeServer, typ string) []map[string]any {
	var out []map[string]any
	for _, m := range f.sent() {
		if m["type"] == typ {
			out = append(out, m)
		}
	}
	return out
}

func metaMessage(m map[string]any) map[string]any {
	msg, _ := m["message"].(map[string]any)
	return msg
}

func metaIndex(f *fakeServer, typ string) int {
	for i, m := range f.sent() {
		if m["type"] == typ {
			return i
		}
	}
	return -1
}

func metaEnvelope(typ, fields string) []byte {
	if fields == "" {
		return []byte(`{"event_id":"srv","type":"` + typ + `","message":{"type":"` + typ + `"}}`)
	}
	return []byte(`{"event_id":"srv","type":"` + typ + `","message":{"type":"` + typ + `",` + fields + `}}`)
}

func TestMetaTurn(t *testing.T) {
	answer := pcmBase64([]int16{100, -100, 200})
	f := &fakeServer{}
	f.script = func(m map[string]any) []string {
		if _, ok := m["authorization"]; ok {
			return []string{metaSessionCreated}
		}
		switch m["type"] {
		case "input_audio_buffer.append":
			return []string{`{"event_id":"s2","type":"input_audio_buffer.speech_started","message":{"type":"input_audio_buffer.speech_started","item_id":"i1","audio_start_ms":0}}`}
		case "input_audio_buffer.commit":
			return []string{
				`{"event_id":"s3","type":"input_audio_buffer.committed","message":{"type":"input_audio_buffer.committed"}}`,
				`{"event_id":"s4","type":"conversation.item.input_audio_transcription.completed","message":{"type":"conversation.item.input_audio_transcription.completed","item_id":"i1","transcript":" turn on the kitchen light "}}`,
			}
		case "response.create":
			return []string{
				`{"event_id":"s5","type":"response.created","message":{"type":"response.created","response":{"id":"r1","status":"in_progress"}}}`,
				`{"event_id":"s6","type":"response.output_audio.delta","message":{"type":"response.output_audio.delta","response_id":"r1","delta":"` + answer + `"}}`,
				`{"event_id":"s7","type":"response.output_audio_transcript.delta","message":{"type":"response.output_audio_transcript.delta","response_id":"r1","delta":"Done"}}`,
				`{"event_id":"s8","type":"response.output_audio_transcript.done","message":{"type":"response.output_audio_transcript.done","response_id":"r1","transcript":"Done."}}`,
				`{"event_id":"s9","type":"response.done","message":{"type":"response.done","response":{"id":"r1","status":"completed"}}}`,
			}
		}
		return nil
	}
	addr := f.start(t)
	s, err := Dial(context.Background(), Config{Provider: Meta, Key: "m-key", Endpoint: addr, Instructions: "be brief",
		Functions: []Function{{Name: "HassTurnOn", Description: "turns on"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Audio(make([]int16, 320)); err != nil {
		t.Fatal(err)
	}
	if err := s.EndOfSpeech(); err != nil {
		t.Fatal(err)
	}
	evs := collect(t, s, Done)
	if kinds(evs) != "heard,audio,saying,said,done" || evs[0].Text != "turn on the kitchen light" ||
		len(evs[1].PCM) != 3 || evs[1].Rate != 24000 || evs[2].Text != "Done" || evs[3].Text != "Done." {
		t.Fatalf("%+v", evs)
	}

	got := f.sent()
	hs := got[0]
	if _, typed := hs["type"]; typed {
		t.Errorf("the handshake is not an event: %s", fmtJSON(hs))
	}
	sess, _ := hs["session"].(map[string]any)
	if hs["model"] != metaModel || sess == nil || sess["instructions"] != "be brief" {
		t.Errorf("handshake %s", fmtJSON(hs))
	}
	if auth, _ := hs["authorization"].(map[string]any); auth == nil || auth["access_token"] != "" {
		t.Errorf("the key went to a ws:// endpoint or was missing: %s", fmtJSON(hs))
	}
	if _, ok := sess["delegation"]; ok || strings.Contains(fmtJSON(hs), "HassTurnOn") {
		t.Errorf("Meta was offered delegation or tools: %s", fmtJSON(hs))
	}
	raw := fmtJSON(hs)
	for _, want := range []string{`"create_response":false`, `"type":"manual_endpointing"`, `"voice":"canopy"`} {
		if !strings.Contains(raw, want) {
			t.Errorf("handshake lacks %s: %s", want, raw)
		}
	}
	if strings.Count(raw, `"rate":24000`) != 2 || strings.Count(raw, `"type":"audio/pcm"`) != 2 {
		t.Errorf("handshake audio formats %s", raw)
	}
	if h := f.header.Get("Authorization"); h != "" {
		t.Errorf("a key went in a header: %q", h)
	}

	for _, typ := range []string{"input_audio_buffer.append", "input_audio_buffer.commit", "response.create"} {
		ms := metaSent(f, typ)
		if len(ms) != 1 {
			t.Fatalf("%d %s events sent", len(ms), typ)
		}
		id, _ := ms[0]["event_id"].(string)
		if !strings.HasPrefix(id, "evt_") || len(id) < 10 {
			t.Errorf("%s event_id %q", typ, id)
		}
		if msg := metaMessage(ms[0]); msg == nil || msg["type"] != typ {
			t.Errorf("%s envelope %s", typ, fmtJSON(ms[0]))
		}
	}
	if msg := metaMessage(metaSent(f, "input_audio_buffer.commit")[0]); len(msg) != 1 {
		t.Errorf("commit carries fields: %s", fmtJSON(msg))
	}
	if msg := metaMessage(metaSent(f, "response.create")[0]); len(msg) != 1 {
		t.Errorf("response.create carries fields: %s", fmtJSON(msg))
	}
	// Speech went up at 24 kHz: 320 samples at 16 kHz are 480.
	app := metaSent(f, "input_audio_buffer.append")[0]
	if pcm := pcmFrom(metaMessage(app)["audio"].(string)); len(pcm) != 480 {
		t.Errorf("audio %d samples, want 480", len(pcm))
	}
	if a, c, r := metaIndex(f, "input_audio_buffer.append"), metaIndex(f, "input_audio_buffer.commit"),
		metaIndex(f, "response.create"); !(a >= 0 && a < c && c < r) {
		t.Errorf("order append %d commit %d response.create %d", a, c, r)
	}
}

// A follow-up keeps the session: StartOfSpeech takes the microphone's audio again, and the second turn
// commits and answers on the same connection.
func TestMetaFollowUp(t *testing.T) {
	f := &fakeServer{}
	commits, replies := 0, 0
	f.script = func(m map[string]any) []string {
		if _, ok := m["authorization"]; ok {
			return []string{metaSessionCreated}
		}
		switch m["type"] {
		case "input_audio_buffer.append":
			return []string{`{"event_id":"s2","type":"input_audio_buffer.speech_started","message":{"type":"input_audio_buffer.speech_started","item_id":"i1"}}`}
		case "input_audio_buffer.commit":
			commits++
			text := "first"
			if commits == 2 {
				text = "second"
			}
			return []string{`{"event_id":"s4","type":"conversation.item.input_audio_transcription.completed","message":{"type":"conversation.item.input_audio_transcription.completed","transcript":"` + text + `"}}`}
		case "response.create":
			replies++
			said := "one"
			if replies == 2 {
				said = "two"
			}
			return []string{
				`{"event_id":"s7","type":"response.output_audio_transcript.delta","message":{"type":"response.output_audio_transcript.delta","delta":"` + said + `"}}`,
				`{"event_id":"s8","type":"response.output_audio_transcript.done","message":{"type":"response.output_audio_transcript.done","transcript":"` + said + `"}}`,
				`{"event_id":"s9","type":"response.done","message":{"type":"response.done","response":{"status":"completed"}}}`,
			}
		}
		return nil
	}
	addr := f.start(t)
	s, err := Dial(context.Background(), Config{Provider: Meta, Key: "m-key", Endpoint: addr, Instructions: "be brief"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	_ = s.Audio(make([]int16, 160))
	_ = s.EndOfSpeech()
	// A trailing frame after EndOfSpeech is dropped, not taken for the next turn.
	_ = s.Audio(make([]int16, 160))
	evs := collect(t, s, Done)
	if kinds(evs) != "heard,saying,said,done" || evs[0].Text != "first" || evs[2].Text != "one" {
		t.Fatalf("turn 1: %+v", evs)
	}

	if err := s.StartOfSpeech(); err != nil {
		t.Fatal(err)
	}
	_ = s.Audio(make([]int16, 160))
	_ = s.EndOfSpeech()
	evs = collect(t, s, Done)
	if kinds(evs) != "heard,saying,said,done" || evs[0].Text != "second" || evs[2].Text != "two" {
		t.Fatalf("turn 2: %+v", evs)
	}
	if a, c, r := len(metaSent(f, "input_audio_buffer.append")), len(metaSent(f, "input_audio_buffer.commit")),
		len(metaSent(f, "response.create")); a != 2 || c != 2 || r != 2 {
		t.Errorf("sent %d appends, %d commits, %d response.creates", a, c, r)
	}
}

// A turn the server heard no speech in is not committed (the server would refuse it), and ends as
// nothing heard once the grace for a late speech_started has passed.
func TestMetaEmptyTurn(t *testing.T) {
	was := metaSpeechGrace
	metaSpeechGrace = 40 * time.Millisecond
	defer func() { metaSpeechGrace = was }()
	f := &fakeServer{script: func(m map[string]any) []string {
		if _, ok := m["authorization"]; ok {
			return []string{metaSessionCreated}
		}
		return nil
	}}
	addr := f.start(t)
	s, err := Dial(context.Background(), Config{Provider: Meta, Key: "m-key", Endpoint: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_ = s.Audio(make([]int16, 160))
	if err := s.EndOfSpeech(); err != nil {
		t.Fatal(err)
	}
	if evs := collect(t, s, Empty); kinds(evs) != "empty" {
		t.Fatalf("%+v", evs)
	}
	time.Sleep(20 * time.Millisecond)
	if n := len(metaSent(f, "input_audio_buffer.commit")); n != 0 {
		t.Errorf("%d commits sent with no speech", n)
	}
	if n := len(metaSent(f, "response.create")); n != 0 {
		t.Errorf("%d response.creates sent with no speech", n)
	}
}

// A handshake refused with an error is returned as that error, not waited out.
func TestMetaHandshakeRefused(t *testing.T) {
	f := &fakeServer{script: func(m map[string]any) []string {
		return []string{`{"event_id":"e1","type":"error","message":{"type":"error","error":{"type":"invalid_request_error","message":"bad key","param":"authorization.access_token"}}}`}
	}}
	addr := f.start(t)
	start := time.Now()
	_, err := Dial(context.Background(), Config{Provider: Meta, Key: "m-key", Endpoint: addr})
	if err == nil || !strings.Contains(err.Error(), "bad key") {
		t.Fatalf("%v", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("Dial waited %v on a refused handshake", d)
	}
}

// The handshake and address: defaults, voice, the key only where it may go, and nothing of delegation.
func TestMetaHandshakeAndAddress(t *testing.T) {
	cd, err := codecFor(Meta)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := cd.address(Config{Provider: Meta}); err != ErrNoKey {
		t.Errorf("no key: %v", err)
	}
	addr, h, err := cd.address(Config{Key: "m-key"})
	if err != nil || addr != metaBase || len(h) != 0 {
		t.Fatalf("address %q %v %v", addr, h, err)
	}
	raw, _ := json.Marshal(cd.setup(Config{Key: "m-key", Instructions: "hi", Functions: []Function{{Name: "HassTurnOn"}}})[0])
	if strings.Contains(string(raw), "HassTurnOn") || strings.Contains(string(raw), "delegation") {
		t.Errorf("delegation or tools in the handshake: %s", raw)
	}
	var hs struct {
		Model         string `json:"model"`
		Authorization struct {
			AccessToken string `json:"access_token"`
		} `json:"authorization"`
		Session struct {
			Instructions string `json:"instructions"`
			Audio        struct {
				Input struct {
					Format        map[string]any `json:"format"`
					TurnDetection struct {
						CreateResponse bool `json:"create_response"`
						VadSettings    struct {
							Type string `json:"type"`
						} `json:"vad_settings"`
					} `json:"turn_detection"`
				} `json:"input"`
				Output struct {
					Format map[string]any `json:"format"`
					Voice  string         `json:"voice"`
				} `json:"output"`
			} `json:"audio"`
		} `json:"session"`
	}
	if err := json.Unmarshal(raw, &hs); err != nil {
		t.Fatal(err)
	}
	if hs.Model != metaModel || hs.Authorization.AccessToken != "m-key" || hs.Session.Instructions != "hi" ||
		hs.Session.Audio.Output.Voice != "canopy" || hs.Session.Audio.Input.TurnDetection.CreateResponse ||
		hs.Session.Audio.Input.TurnDetection.VadSettings.Type != "manual_endpointing" {
		t.Errorf("handshake %s", raw)
	}
	for _, f := range []map[string]any{hs.Session.Audio.Input.Format, hs.Session.Audio.Output.Format} {
		if f["type"] != "audio/pcm" || f["rate"] != float64(24000) {
			t.Errorf("format %v", f)
		}
	}

	// Another model and voice are used as given.
	raw, _ = json.Marshal(cd.setup(Config{Key: "m-key", Model: "m2", Voice: "rain"})[0])
	if !strings.Contains(string(raw), `"model":"m2"`) || !strings.Contains(string(raw), `"voice":"rain"`) {
		t.Errorf("override %s", raw)
	}
	// A key goes to a wss:// relay, not to a plain ws:// one; a relay may hold the key itself (none sent).
	token := func(c Config) string {
		raw, _ := json.Marshal(cd.setup(c)[0])
		var hs struct {
			Authorization struct {
				AccessToken string `json:"access_token"`
			} `json:"authorization"`
		}
		_ = json.Unmarshal(raw, &hs)
		return hs.Authorization.AccessToken
	}
	if got := token(Config{Key: "m-key", Endpoint: "wss://relay.home.arpa/rt"}); got != "m-key" {
		t.Errorf("a wss:// relay got %q", got)
	}
	if got := token(Config{Key: "Bearer m-key"}); got != "m-key" {
		t.Errorf("a key with Bearer got %q", got)
	}
	if got := token(Config{Key: "m-key", Endpoint: "ws://relay.home.arpa/rt"}); got != "" {
		t.Errorf("a ws:// relay got %q", got)
	}
	if got := token(Config{Endpoint: "wss://relay.home.arpa/rt"}); got != "" {
		t.Errorf("a relay with no key got %q", got)
	}
	if _, _, err := cd.address(Config{Key: "m-key", Endpoint: "http://relay"}); err == nil {
		t.Error("an endpoint that is not ws took")
	}
}

// metaProbe is a codec's session: what the codec sends of itself and what it emits.
type metaProbe struct {
	mu   sync.Mutex
	sent []map[string]any
	evs  []Event
}

func (p *metaProbe) send(v any) error {
	b, _ := json.Marshal(v)
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	p.mu.Lock()
	p.sent = append(p.sent, m)
	p.mu.Unlock()
	return nil
}

func (p *metaProbe) emit(e Event) {
	p.mu.Lock()
	p.evs = append(p.evs, e)
	p.mu.Unlock()
}

func (p *metaProbe) messages() []map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]map[string]any(nil), p.sent...)
}

func (p *metaProbe) events() []Event {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]Event(nil), p.evs...)
}

func newMetaProbe(t *testing.T) (*meta, *metaProbe) {
	t.Helper()
	cd, err := codecFor(Meta)
	if err != nil {
		t.Fatal(err)
	}
	m, ok := cd.(*meta)
	if !ok {
		t.Fatalf("codecFor(Meta) is %T", cd)
	}
	p := &metaProbe{}
	m.attach(p.send, p.emit)
	m.setup(Config{})
	if !m.ready([]byte(metaSessionCreated)) {
		t.Fatal("session.created was not taken as the session open")
	}
	t.Cleanup(func() {
		m.mu.Lock()
		if m.idle != nil {
			m.idle.Stop()
			m.idle = nil
		}
		if m.grace != nil {
			m.grace.Stop()
		}
		if m.settle != nil {
			m.settle.Stop()
		}
		m.send = nil
		m.mu.Unlock()
	})
	return m, p
}

func waitMeta(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

// The device's turn: speech_started first, then EndOfSpeech commits; the reply is asked for only once
// the committed turn is transcribed, and an error refuses the session only when it refused that reply.
func TestMetaSpeechThenCommitThenReply(t *testing.T) {
	m, p := newMetaProbe(t)
	m.read(metaEnvelope("input_audio_buffer.speech_started", ""), p.emit)
	out := m.endOfSpeech()
	commit, _ := out[0].(map[string]any)
	if len(out) != 1 || commit["type"] != "input_audio_buffer.commit" {
		t.Fatalf("end of speech: %v", out)
	}
	if m.audio(make([]int16, 160)) != nil {
		t.Error("audio after end of speech was sent")
	}
	if len(p.messages()) != 0 {
		t.Errorf("sent before the commit was written: %v", p.messages())
	}
	m.read(metaEnvelope("conversation.item.input_audio_transcription.completed", `"transcript":" hi "`), p.emit)
	if evs := p.events(); kinds(evs) != "heard" || evs[0].Text != "hi" {
		t.Fatalf("events %+v", evs)
	}
	sent := p.messages()
	if len(sent) != 1 || sent[0]["type"] != "response.create" || len(metaMessage(sent[0])) != 1 {
		t.Fatalf("sent %v", sent)
	}
	// An error for another event leaves the session open: the reply is still coming.
	m.read(metaEnvelope("error", `"error":{"type":"invalid_request_error","message":"bad note","event_id":"evt_other"}`), p.emit)
	if evs := p.events(); len(evs) != 1 {
		t.Errorf("a rejected event failed the turn: %+v", evs)
	}
	// The reply asked for refused: no answer is coming, so the turn fails with its message.
	id := sent[0]["event_id"].(string)
	m.read(metaEnvelope("error", `"error":{"type":"invalid_request_error","message":"busy","event_id":"`+id+`"}`), p.emit)
	evs := p.events()
	if len(evs) != 2 || evs[1].Kind != Failed || !strings.Contains(evs[1].Err.Error(), "busy") {
		t.Errorf("events %+v", evs)
	}
}

// While the reply is awaited, an error that names no client event (Meta names one "when there is
// one") leaves no answer to wait for: the turn fails at once instead of waiting for its time limit.
func TestMetaErrorWithoutEventIDWhileReplying(t *testing.T) {
	m, p := newMetaProbe(t)
	m.read(metaEnvelope("input_audio_buffer.speech_started", ""), p.emit)
	m.endOfSpeech()
	m.read(metaEnvelope("conversation.item.input_audio_transcription.completed", `"transcript":" hi "`), p.emit)
	m.mu.Lock()
	replying := m.replying
	m.mu.Unlock()
	if !replying {
		t.Fatal("no reply was asked for")
	}
	m.read(metaEnvelope("error", `"error":{"type":"server_error","message":"gone wrong"}`), p.emit)
	evs := p.events()
	if kinds(evs) != "heard,failed" || !strings.Contains(evs[1].Err.Error(), "gone wrong") {
		t.Fatalf("events %+v", evs)
	}
	m.mu.Lock()
	replying = m.replying
	m.mu.Unlock()
	if replying {
		t.Error("still waiting for a reply after an error that named no event")
	}
}

// Closing the codec stops its timers and lets the session go.
func TestMetaCloseStopsTimers(t *testing.T) {
	m, _ := newMetaProbe(t)
	m.mu.Lock()
	hadIdle := m.idle != nil
	m.mu.Unlock()
	if !hadIdle {
		t.Fatal("no idle timer after setup")
	}
	m.close()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.idle != nil || m.grace != nil || m.settle != nil || m.send != nil || m.emit != nil {
		t.Errorf("close left timers or callbacks: idle=%v grace=%v settle=%v send=%v emit=%v",
			m.idle != nil, m.grace != nil, m.settle != nil, m.send != nil, m.emit != nil)
	}
}

// A turn with no speech is Empty after the grace, committing nothing; a speech_started that arrives
// within the grace commits the turn from read.
func TestMetaNoSpeechAndLateSpeech(t *testing.T) {
	wasGrace, wasSettle := metaSpeechGrace, metaCommitSettle
	metaSpeechGrace, metaCommitSettle = 40*time.Millisecond, time.Minute
	defer func() { metaSpeechGrace, metaCommitSettle = wasGrace, wasSettle }()

	m, p := newMetaProbe(t)
	if out := m.endOfSpeech(); len(out) != 0 {
		t.Fatalf("end of speech with nothing heard: %v", out)
	}
	waitMeta(t, "Empty", func() bool { return kinds(p.events()) == "empty" })
	if len(p.messages()) != 0 {
		t.Errorf("sent with no speech: %v", p.messages())
	}

	m2, p2 := newMetaProbe(t)
	if out := m2.endOfSpeech(); len(out) != 0 {
		t.Fatalf("end of speech with nothing heard: %v", out)
	}
	m2.read(metaEnvelope("input_audio_buffer.speech_started", ""), p2.emit)
	sent := p2.messages()
	if len(sent) != 1 || sent[0]["type"] != "input_audio_buffer.commit" {
		t.Fatalf("late speech sent %v", sent)
	}
	time.Sleep(80 * time.Millisecond)
	if evs := p2.events(); len(evs) != 0 {
		t.Errorf("a late speech was still empty: %+v", evs)
	}
	// A committed turn the server transcribed as nothing is Empty, with no reply asked for.
	m2.read(metaEnvelope("conversation.item.input_audio_transcription.completed", `"transcript":"   "`), p2.emit)
	if evs := p2.events(); kinds(evs) != "empty" || len(p2.messages()) != 1 {
		t.Errorf("events %+v, sent %v", evs, p2.messages())
	}
}

// A committed turn whose transcript does not come is still asked to be answered after the settle time;
// a transcript that arrives later is still said.
func TestMetaCommitSettleFallback(t *testing.T) {
	was := metaCommitSettle
	metaCommitSettle = 40 * time.Millisecond
	defer func() { metaCommitSettle = was }()
	m, p := newMetaProbe(t)
	m.read(metaEnvelope("input_audio_buffer.speech_started", ""), p.emit)
	if out := m.endOfSpeech(); len(out) != 1 {
		t.Fatalf("end of speech: %v", out)
	}
	waitMeta(t, "response.create", func() bool { return len(p.messages()) == 1 })
	if got := p.messages()[0]["type"]; got != "response.create" {
		t.Fatalf("sent %v", p.messages())
	}
	m.read(metaEnvelope("conversation.item.input_audio_transcription.completed", `"transcript":"later"`), p.emit)
	if evs := p.events(); kinds(evs) != "heard" || evs[0].Text != "later" {
		t.Errorf("events %+v", evs)
	}
	if len(p.messages()) != 1 {
		t.Errorf("a second reply asked for: %v", p.messages())
	}
}

// A turn the server could not transcribe fails, with no reply asked for.
func TestMetaTranscriptionFailed(t *testing.T) {
	m, p := newMetaProbe(t)
	m.read(metaEnvelope("input_audio_buffer.speech_started", ""), p.emit)
	_ = m.endOfSpeech()
	m.read(metaEnvelope("conversation.item.input_audio_transcription.failed", `"error":{"type":"server_error","message":"could not transcribe"}`), p.emit)
	evs := p.events()
	if len(evs) != 1 || evs[0].Kind != Failed || !strings.Contains(evs[0].Err.Error(), "could not transcribe") {
		t.Fatalf("events %+v", evs)
	}
	if len(p.messages()) != 0 {
		t.Errorf("a reply was asked for after a failed transcription: %v", p.messages())
	}
}

// The reply's transcript comes as deltas; done takes its own transcript, or what came as deltas when
// it names none. A reply ends as Done, Interrupt or Failed by its status.
func TestMetaReplyOutcomes(t *testing.T) {
	m, p := newMetaProbe(t)
	m.read(metaEnvelope("response.created", ""), p.emit)
	m.read(metaEnvelope("response.output_audio_transcript.delta", `"delta":"Hel"`), p.emit)
	m.read(metaEnvelope("response.output_audio_transcript.delta", `"delta":"lo"`), p.emit)
	m.read(metaEnvelope("response.output_audio_transcript.done", ""), p.emit)
	evs := p.events()
	if kinds(evs) != "saying,saying,said" || evs[0].Text != "Hel" || evs[2].Text != "Hello" {
		t.Fatalf("events %+v", evs)
	}
	m.read(metaEnvelope("response.output_audio_transcript.done", `"transcript":"Hello."`), p.emit)
	if evs := p.events(); evs[len(evs)-1].Kind != Said || evs[len(evs)-1].Text != "Hello." {
		t.Fatalf("events %+v", evs)
	}

	for _, c := range []struct {
		name, response, kind, why string
	}{
		{"completed", `"response":{"status":"completed"}`, Done, ""},
		{"cancelled", `"response":{"status":"cancelled"}`, Interrupt, ""},
		{"failed", `"response":{"status":"failed","status_details":{"error":{"message":"quota exceeded"}}}`, Failed, "quota exceeded"},
		{"incomplete", `"response":{"status":"incomplete","status_details":{"reason":"max_output_tokens"}}`, Failed, "max_output_tokens"},
	} {
		m, p := newMetaProbe(t)
		m.read(metaEnvelope("response.done", c.response), p.emit)
		evs := p.events()
		if len(evs) != 1 || evs[0].Kind != c.kind || (c.why != "" && !strings.Contains(evs[0].Err.Error(), c.why)) {
			t.Errorf("%s: %+v", c.name, evs)
		}
	}
}

// With no audio sent for a while, silence goes up in real time so the server does not drop the session
// for idleness; it holds no speech, so no turn is opened and nothing is committed.
func TestMetaIdleSilence(t *testing.T) {
	was := metaIdleAfter
	metaIdleAfter = 30 * time.Millisecond
	defer func() { metaIdleAfter = was }()
	m, p := newMetaProbe(t)
	waitMeta(t, "idle silence", func() bool { return len(p.messages()) >= 1 })
	msg := p.messages()[0]
	if msg["type"] != "input_audio_buffer.append" || metaMessage(msg)["type"] != "input_audio_buffer.append" {
		t.Fatalf("idle sent %s", fmtJSON(msg))
	}
	pcm := pcmFrom(metaMessage(msg)["audio"].(string))
	if len(pcm) != metaRate/10 {
		t.Errorf("idle silence %d samples, want %d", len(pcm), metaRate/10)
	}
	for _, s := range pcm {
		if s != 0 {
			t.Fatalf("idle audio is not silence: %d", s)
		}
	}
	if len(p.events()) != 0 {
		t.Errorf("idle silence said %+v", p.events())
	}
	// Real audio goes up again as usual.
	if m.audio(make([]int16, 160)) == nil {
		t.Error("audio after idle silence was dropped")
	}
}

// A note is a developer instruction in the conversation, with no reply asked for and no turn needed.
func TestMetaNote(t *testing.T) {
	cd, _ := codecFor(Meta)
	if cd.note("") != nil {
		t.Error("an empty note sent")
	}
	n := cd.note("the script finished")
	raw, _ := json.Marshal(n)
	for _, want := range []string{`"type":"conversation.item.create"`, `"item":{"content":[{"text":"the script finished","type":"input_text"}],"role":"developer","type":"instruction"}`} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("note %s lacks %s", raw, want)
		}
	}
	if strings.Contains(string(raw), "response.create") {
		t.Errorf("note asks for a reply: %s", raw)
	}
	if cd.toolResult("c", "f", "out") != nil || cd.goOn() != nil {
		t.Error("Meta has no tools or delegation to go on from")
	}
}
