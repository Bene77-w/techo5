package realtime

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// meta is Meta's Muse Realtime Voice (https://dev.meta.ai/docs/muse-realtime-voice).
//
// Its handshake, the first frame of the connection, is the whole session setup, key included; there is
// no session.update and no session.created-only configuration afterwards. It has no device-driven turns
// of its own, so manual_endpointing is asked for: the device commits the user's turn with
// input_audio_buffer.commit, and asks for the reply with response.create once the committed turn is
// transcribed. The server still reports input_audio_buffer.speech_started, and takes a commit only once
// it has (https://dev.meta.ai/docs/muse-realtime-voice#use-push-to-talk): a turn without speech is not
// committed, and is said to be empty.
//
// The voice model calls no function itself: tools go through delegation, to a client-side agent or to a
// Muse model through the Responses API (https://dev.meta.ai/docs/muse-realtime-voice#client-delegation).
// TECHO5 sets up neither, so a Meta session has no session.delegation and offers no Functions: it is
// conversation only. What is heard and said comes in Meta's envelope, {"event_id", "type", "message"},
// with the event's fields inside message.
type meta struct {
	mu sync.Mutex
	// send and emit are the session's, given by attach. They are called with mu let go.
	send func(any) error
	emit func(Event)

	opened    bool // session.created has come
	active    bool // the turn takes the microphone's audio (setup or StartOfSpeech, until EndOfSpeech)
	speech    bool // the server reported speech_started since the last commit
	ending    bool // EndOfSpeech came before speech_started: waiting metaSpeechGrace for it
	committed bool // commit sent: waiting for the turn's transcript before asking for the reply
	replying  bool // response.create sent: waiting for response.done
	replyID   string
	grace     *time.Timer
	settle    *time.Timer
	idle      *time.Timer
	lastAudio time.Time

	// saying is the reply's transcript as it arrives; read only by read.
	saying strings.Builder
}

const (
	metaBase  = "wss://api.meta.ai/v1/voice/realtime"
	metaModel = "muse-realtime-voice-1.0"
	// metaVoice is canopy, a German (Germany) voice: Meta's own default, jade, is English (US). Any voice
	// ID from Meta's voice list can be set instead.
	metaVoice = "canopy"
	metaRate  = 24000
)

// metaSpeechGrace is how long a late speech_started is waited for after EndOfSpeech; the frameworks
// wait a second too (LiveKit's _SPEECH_GRACE). metaCommitSettle is how long a reply is held for the
// transcript of a committed turn before it is asked for anyway (LiveKit's _COMMIT_SETTLE_TIMEOUT).
// metaIdleAfter is how long without audio sent before silence goes up, in real time, so that the
// server does not drop the session for idleness (about two minutes without anything from the client:
// https://dev.meta.ai/docs/muse-realtime-voice#limits); the frameworks do the same after 30 seconds.
// metaSpeechGrace, metaCommitSettle and metaIdleAfter are variables for the tests.
var (
	metaSpeechGrace  = time.Second
	metaCommitSettle = 5 * time.Second
	metaIdleAfter    = 30 * time.Second
)

// metaSilenceStep is how much silence goes up at a time while no audio is sent: a tenth of a second,
// in real time (as LiveKit's _SILENCE_CHUNK_SECONDS and Pipecat's _SILENCE_CHUNK_SECS).
const metaSilenceStep = 100 * time.Millisecond

func (m *meta) address(c Config) (string, http.Header, error) {
	addr, _, err := endpoint(c, metaBase)
	if err != nil {
		return "", nil, err
	}
	if c.Endpoint == "" && c.Key == "" {
		return "", nil, ErrNoKey
	}
	// No header: the key goes in the handshake, and only where it may go (metaAccess).
	return addr, nil, nil
}

// metaAccess is the key for the handshake's authorization.access_token: the key itself, with no Bearer
// prefix, and only where endpoint says a key may go (the provider's own address, or a wss:// relay).
// Empty for a relay that holds the key itself.
func metaAccess(c Config) string {
	_, keyOK, err := endpoint(c, metaBase)
	if err != nil || !keyOK {
		return ""
	}
	key := strings.TrimSpace(c.Key)
	if len(key) > 7 && strings.EqualFold(key[:7], "bearer ") {
		key = strings.TrimSpace(key[7:])
	}
	return key
}

func (m *meta) setup(c Config) []any {
	model := c.Model
	if model == "" {
		model = metaModel
	}
	voice := c.Voice
	if voice == "" {
		voice = metaVoice
	}
	m.mu.Lock()
	m.active = true
	m.lastAudio = time.Now()
	if m.send != nil && m.idle == nil {
		m.idle = time.AfterFunc(metaIdleAfter, m.idleSilence)
	}
	m.mu.Unlock()
	format := func() map[string]any { return map[string]any{"type": "audio/pcm", "rate": metaRate} }
	// No session.delegation and no tools: see the type's comment.
	return []any{map[string]any{
		"model":         model,
		"authorization": map[string]any{"access_token": metaAccess(c)},
		"session": map[string]any{
			"instructions": c.Instructions,
			"audio": map[string]any{
				"input": map[string]any{
					"format": format(),
					// The device ends the turn; the reply is asked for once it is transcribed.
					"turn_detection": map[string]any{
						"create_response": false,
						"vad_settings":    map[string]any{"type": "manual_endpointing"},
					},
				},
				"output": map[string]any{
					"format": format(),
					"voice":  voice,
				},
			},
		},
	}}
}

// attach is the session's write and emit, for what the codec sends or says of itself after a message
// from the provider or a timer.
func (m *meta) attach(send func(any) error, emit func(Event)) {
	m.mu.Lock()
	m.send, m.emit = send, emit
	m.mu.Unlock()
}

// close stops the codec's timers and lets the session go: a session closed while its handshake was
// still being answered must not keep them running.
func (m *meta) close() {
	m.mu.Lock()
	if m.idle != nil {
		m.idle.Stop()
		m.idle = nil
	}
	if m.grace != nil {
		m.grace.Stop()
		m.grace = nil
	}
	if m.settle != nil {
		m.settle.Stop()
		m.settle = nil
	}
	m.send, m.emit = nil, nil
	m.mu.Unlock()
}

func (m *meta) write(ev any) {
	m.mu.Lock()
	send := m.send
	m.mu.Unlock()
	if send != nil {
		_ = send(ev)
	}
}

// askLocked is response.create, with mu held: the reply is being waited for.
func (m *meta) askLocked() any {
	ev := metaEvent("response.create", nil)
	m.replying = true
	m.replyID = ev["event_id"].(string)
	return ev
}

// commitLocked is input_audio_buffer.commit, with mu held: the turn is closed, and the reply waits for
// its transcript (the server takes response.create for a committed turn only after that).
func (m *meta) commitLocked() any {
	m.speech, m.ending, m.committed = false, false, true
	if m.grace != nil {
		m.grace.Stop()
		m.grace = nil
	}
	m.settle = time.AfterFunc(metaCommitSettle, m.commitSettled)
	return metaEvent("input_audio_buffer.commit", nil)
}

// speechGraceOver ends a turn the server heard no speech in as Empty; nothing is committed.
func (m *meta) speechGraceOver() {
	m.mu.Lock()
	if !m.ending {
		m.mu.Unlock()
		return
	}
	m.ending, m.grace = false, nil
	emit := m.emit
	m.mu.Unlock()
	if emit != nil {
		emit(Event{Kind: Empty})
	}
}

// commitSettled asks for the reply when the committed turn's transcript has not come.
func (m *meta) commitSettled() {
	m.mu.Lock()
	if !m.committed {
		m.mu.Unlock()
		return
	}
	m.committed, m.settle = false, nil
	ev := m.askLocked()
	m.mu.Unlock()
	m.write(ev)
}

// idleSilence sends a step of silence when no audio has gone up for metaIdleAfter, and keeps it going
// in real time until audio does. Silence holds no speech, so it opens no turn.
func (m *meta) idleSilence() {
	m.mu.Lock()
	send := m.send
	if send == nil {
		m.idle = nil
		m.mu.Unlock()
		return
	}
	if wait := metaIdleAfter - time.Since(m.lastAudio); wait > 0 {
		m.idle = time.AfterFunc(wait, m.idleSilence)
		m.mu.Unlock()
		return
	}
	m.idle = time.AfterFunc(metaSilenceStep, m.idleSilence)
	m.mu.Unlock()
	if err := send(metaEvent("input_audio_buffer.append", map[string]any{"audio": metaSilenceAudio})); err != nil {
		m.mu.Lock()
		if m.idle != nil {
			m.idle.Stop()
			m.idle = nil
		}
		m.mu.Unlock()
	}
}

func (m *meta) startOfSpeech() []any {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.grace != nil {
		m.grace.Stop()
		m.grace = nil
	}
	if m.settle != nil {
		m.settle.Stop()
		m.settle = nil
	}
	m.active, m.speech, m.ending, m.committed, m.replying = true, false, false, false, false
	m.replyID = ""
	return nil
}

func (m *meta) audio(pcm16k []int16) any {
	m.mu.Lock()
	active := m.active
	if active {
		m.lastAudio = time.Now()
	}
	m.mu.Unlock()
	if !active {
		return nil
	}
	pcm := upTo24k(pcm16k)
	if len(pcm) == 0 {
		return nil
	}
	return metaEvent("input_audio_buffer.append", map[string]any{"audio": pcmBase64(pcm)})
}

func (m *meta) endOfSpeech() []any {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.active {
		return nil
	}
	m.active = false
	if m.speech {
		return []any{m.commitLocked()}
	}
	// Speech is reported only once the server has processed the audio: a speech_started on its way
	// gets metaSpeechGrace to arrive, and the commit goes from read. Without one the turn is empty,
	// and nothing is committed, which the server would refuse (a commit with no speech in the buffer
	// can end the session: https://dev.meta.ai/docs/muse-realtime-voice#use-push-to-talk).
	m.ending = true
	m.grace = time.AfterFunc(metaSpeechGrace, m.speechGraceOver)
	return nil
}

// toolResult and goOn are nothing: no functions are offered (see the type's comment), so no call is
// made and none waits for a result to go on.
func (m *meta) toolResult(string, string, string) []any { return nil }
func (m *meta) goOn() []any                             { return nil }

// note is a developer instruction, which the model keeps in mind without speaking
// (https://dev.meta.ai/docs/muse-realtime-voice#add-context). It never splits a turn.
func (m *meta) note(text string) []any {
	if text == "" {
		return nil
	}
	return []any{metaEvent("conversation.item.create", map[string]any{
		"item": map[string]any{
			"type": "instruction",
			"role": "developer",
			"content": []any{
				map[string]any{"type": "input_text", "text": text},
			},
		},
	})}
}

// ready is session.created, which the server answers the handshake with; nothing is sent before it.
func (m *meta) ready(msg []byte) bool {
	var env struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(msg, &env) != nil || env.Type != "session.created" {
		return false
	}
	m.mu.Lock()
	m.opened = true
	m.mu.Unlock()
	return true
}

func (m *meta) readyFirst() bool { return false }

func (m *meta) read(msg []byte, emit func(Event)) {
	var env struct {
		Type    string `json:"type"`
		Message struct {
			Type       string `json:"type"`
			Delta      string `json:"delta"`
			Transcript string `json:"transcript"`
			Error      struct {
				Type    string `json:"type"`
				Message string `json:"message"`
				Param   string `json:"param"`
				EventID string `json:"event_id"`
			} `json:"error"`
			Response struct {
				Status        string `json:"status"`
				StatusDetails struct {
					Type   string `json:"type"`
					Reason string `json:"reason"`
					Error  struct {
						Message string `json:"message"`
					} `json:"error"`
				} `json:"status_details"`
			} `json:"response"`
		} `json:"message"`
	}
	if json.Unmarshal(msg, &env) != nil {
		return
	}
	typ := env.Type
	if typ == "" {
		typ = env.Message.Type
	}
	switch typ {
	case "session.created":
		m.mu.Lock()
		m.opened = true
		m.mu.Unlock()
	case "input_audio_buffer.speech_started":
		// The server reports speech also with manual_endpointing, and stops a reply being spoken when
		// the user starts talking over it; the reply's end comes as response.done cancelled.
		m.mu.Lock()
		var ev any
		if m.active {
			m.speech = true
		} else if m.ending {
			ev = m.commitLocked()
		}
		m.mu.Unlock()
		if ev != nil {
			m.write(ev)
		}
	case "conversation.item.input_audio_transcription.completed":
		text := strings.TrimSpace(env.Message.Transcript)
		m.mu.Lock()
		var ask any
		empty := false
		if m.committed {
			m.committed = false
			if m.settle != nil {
				m.settle.Stop()
				m.settle = nil
			}
			if text != "" {
				ask = m.askLocked()
			} else {
				empty = true
			}
		}
		m.mu.Unlock()
		if text != "" {
			emit(Event{Kind: Heard, Text: text})
		}
		switch {
		case ask != nil:
			m.write(ask)
		case empty:
			emit(Event{Kind: Empty})
		}
	case "conversation.item.input_audio_transcription.failed":
		m.mu.Lock()
		was := m.committed
		if m.committed {
			m.committed = false
			if m.settle != nil {
				m.settle.Stop()
				m.settle = nil
			}
		}
		m.mu.Unlock()
		if was {
			why := env.Message.Error.Message
			if why == "" {
				why = "what was heard could not be transcribed"
			}
			emit(Event{Kind: Failed, Err: errors.New("realtime: " + why)})
		}
	case "response.created":
		m.saying.Reset()
	case "response.output_audio.delta":
		if pcm := pcmFrom(env.Message.Delta); len(pcm) > 0 {
			emit(Event{Kind: Audio, PCM: pcm, Rate: metaRate})
		}
	case "response.output_audio_transcript.delta":
		if env.Message.Delta != "" {
			m.saying.WriteString(env.Message.Delta)
			emit(Event{Kind: Saying, Text: env.Message.Delta})
		}
	case "response.output_audio_transcript.done":
		text := env.Message.Transcript
		if text == "" {
			text = m.saying.String()
		}
		m.saying.Reset()
		if text != "" {
			emit(Event{Kind: Said, Text: text})
		}
	case "response.done":
		status := env.Message.Response.Status
		if status == "" {
			status = env.Message.Response.StatusDetails.Type
		}
		if status == "" {
			status = "completed"
		}
		m.mu.Lock()
		m.replying, m.replyID = false, ""
		m.mu.Unlock()
		m.saying.Reset()
		switch status {
		case "cancelled":
			emit(Event{Kind: Interrupt})
		case "failed", "incomplete":
			why := env.Message.Response.StatusDetails.Error.Message
			if why == "" {
				why = env.Message.Response.StatusDetails.Reason
			}
			emit(Event{Kind: Failed, Err: errors.New("realtime: the answer " + status + ": " + why)})
		default:
			emit(Event{Kind: Done})
		}
	case "error":
		why := env.Message.Error.Message
		if why == "" {
			why = "unknown error"
		}
		m.mu.Lock()
		// Before session.created it refused the handshake. After it, an error refuses the event it
		// names and leaves the session open (https://dev.meta.ai/docs/muse-realtime-voice#errors).
		// Its event_id names the client event that caused it, when there is one: while the reply is
		// awaited, an error that names the reply asked for, or names nothing, leaves no answer to wait
		// for and fails the turn instead of holding it to its time limit.
		eid := env.Message.Error.EventID
		fatal := !m.opened || m.replying && (eid == "" || eid == m.replyID)
		if fatal && m.opened {
			m.replying, m.replyID = false, ""
		}
		m.mu.Unlock()
		if fatal {
			emit(Event{Kind: Failed, Err: errors.New("realtime: " + why)})
		}
	}
}

var (
	metaEventSeq atomic.Uint64
	// metaSilenceAudio is one step of silence at Meta's rate, base64: 16-bit mono PCM.
	metaSilenceAudio = pcmBase64(make([]int16, metaRate/10))
)

// metaEvent is one client event in Meta's envelope.
func metaEvent(typ string, fields map[string]any) map[string]any {
	msg := map[string]any{"type": typ}
	for k, v := range fields {
		msg[k] = v
	}
	return map[string]any{"event_id": metaEventID(), "type": typ, "message": msg}
}

func metaEventID() string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err == nil {
		return "evt_" + hex.EncodeToString(b[:])
	}
	return fmt.Sprintf("evt_%d", metaEventSeq.Add(1))
}
