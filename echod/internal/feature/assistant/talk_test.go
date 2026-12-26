package assistant

import (
	"strings"
	"testing"
	"time"

	"github.com/HuskerMinion/techo5/echod/internal/config"
)

// A conversation-only realtime model (Meta) is told plainly that it has no tools: no tool names or
// tool instructions, but the same persona, time, place and the user's own prompt.
func TestTalkInstructionsOfferNoTools(t *testing.T) {
	now := time.Date(2026, 12, 26, 8, 0, 0, 0, time.UTC)
	got := talkInstructions(config.Brain{Prompt: "Call me captain."}, now)
	for _, want := range []string{
		"You are the voice assistant of",
		"Saturday, December 26, 2026",
		"You have no tools in this conversation",
		"Call me captain.",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("talkInstructions lack %q:\n%s", want, got)
		}
	}
	for _, bad := range []string{
		"play_radio", "play_news", "play_music", "web_search", "read_page", "show_on_screen",
		"HassTurnOn", "Hass tools", "Use the tools", "call Home Assistant",
	} {
		if strings.Contains(got, bad) {
			t.Errorf("talkInstructions mention a tool it does not have (%q):\n%s", bad, got)
		}
	}
}
