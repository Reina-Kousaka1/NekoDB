package command

import (
	"errors"
	"path/filepath"
	"testing"
)

func TestPersonaResponseVariantsAreBoundedAndDeterministic(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "persona-response.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	definition := Definition{Name: "mention", Version: 1, Kind: KindPersonaResponse, Enabled: true,
		ResponseVariants: []PersonaResponseVariant{
			{ID: "boutique", Context: "mention", Text: "I was just passing by the Neko Boutique. ♡", Weight: 3},
			{ID: "bells", Context: "mention", Text: "A little bell rang, and here I am.", Weight: 1},
			{ID: "thanks", Context: "thanks", Text: "You are very welcome!", Weight: 1},
		}}
	if _, err := engine.PutDefinition("nekotori", "persona", definition); err != nil {
		t.Fatal(err)
	}
	request := Invocation{ApplicationID: "nekotori", Namespace: "persona", Name: "mention", GuildID: "guild-1",
		UserID: "user-1", ResponseContext: "mention", SelectionKey: "discord-message-100"}
	first, err := engine.Execute(request)
	if err != nil || first.Kind != KindPersonaResponse || first.PersonaResponse == "" {
		t.Fatalf("response=%+v err=%v", first, err)
	}
	replay, err := engine.Execute(request)
	if err != nil || replay.PersonaResponse != first.PersonaResponse {
		t.Fatalf("deterministic replay=%+v first=%+v err=%v", replay, first, err)
	}
	request.ResponseContext = "unknown"
	if _, err := engine.Execute(request); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unknown context error=%v", err)
	}
	request.ResponseContext, request.ResponseLocale = "mention", "../../invalid"
	if _, err := engine.Execute(request); !errors.Is(err, ErrInvalid) {
		t.Fatalf("invalid locale error=%v", err)
	}
}

func TestPersonaResponseDefinitionsRejectMentionsAndInvalidWeights(t *testing.T) {
	base := Definition{Name: "mention", Version: 1, Kind: KindPersonaResponse, Enabled: true,
		ResponseVariants: []PersonaResponseVariant{{ID: "safe", Context: "mention", Text: "Hello there!", Weight: 1}}}
	if err := ValidateDefinition(base); err != nil {
		t.Fatalf("valid response definition: %v", err)
	}
	for name, mutate := range map[string]func(*Definition){
		"mass mention":   func(definition *Definition) { definition.ResponseVariants[0].Text = "Hello @everyone" },
		"user mention":   func(definition *Definition) { definition.ResponseVariants[0].Text = "Hello <@123>" },
		"zero weight":    func(definition *Definition) { definition.ResponseVariants[0].Weight = 0 },
		"empty context":  func(definition *Definition) { definition.ResponseVariants[0].Context = "" },
		"invalid locale": func(definition *Definition) { definition.ResponseVariants[0].Locale = "../../secret" },
		"duplicate id": func(definition *Definition) {
			definition.ResponseVariants = append(definition.ResponseVariants, definition.ResponseVariants[0])
		},
	} {
		t.Run(name, func(t *testing.T) {
			definition := base
			definition.ResponseVariants = append([]PersonaResponseVariant(nil), base.ResponseVariants...)
			mutate(&definition)
			if err := ValidateDefinition(definition); !errors.Is(err, ErrInvalid) {
				t.Fatalf("invalid response definition error=%v", err)
			}
		})
	}
}

func TestPersonaResponsesPreferExactThenLanguageThenDefaultLocale(t *testing.T) {
	definition := Definition{Version: 4, ResponseVariants: []PersonaResponseVariant{
		{ID: "default", Context: "mention", Text: "Default response", Weight: 1},
		{ID: "english", Context: "mention", Locale: "en", Text: "English response", Weight: 1},
		{ID: "american", Context: "mention", Locale: "en-US", Text: "US English response", Weight: 1},
		{ID: "german", Context: "mention", Locale: "de", Text: "German response", Weight: 1},
	}}
	for _, test := range []struct {
		name   string
		locale string
		want   string
	}{{"exact locale", "en-US", "US English response"}, {"language fallback", "de-CH", "German response"},
		{"default fallback", "ja-JP", "Default response"}, {"no locale", "", "Default response"}} {
		t.Run(test.name, func(t *testing.T) {
			invocation := Invocation{ApplicationID: "nekotori", Namespace: "persona", Name: "mention", GuildID: "guild-1",
				UserID: "user-1", ResponseContext: "mention", ResponseLocale: test.locale, SelectionKey: "message-1"}
			got, ok := selectPersonaResponse(definition, invocation)
			if !ok || got != test.want {
				t.Fatalf("selectPersonaResponse(locale=%q)=(%q,%t), want %q", test.locale, got, ok, test.want)
			}
		})
	}
}
