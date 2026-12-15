package sessionrun

import (
	"strings"

	acp "github.com/coder/acp-go-sdk"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// MessagesPrompt separates the model's envelope from the original messages
// shown in Desk. The controller injects rules before rendering the result.
type MessagesPrompt struct {
	Body               PromptPart
	Attachments        []acp.ContentBlock
	Presentation       *rpc.PromptPresentation
	context, generated []string
}

// Messages renders claimed messages and prepares their attachments.
func Messages(claimed []domain.Ticket, attachDir, sessionDir string) (MessagesPrompt, error) {
	var batch MessagesPrompt
	var elements []string
	var msgCtx []string
	var generated []string
	presentation := &rpc.PromptPresentation{Version: 1}
	for _, m := range claimed {
		f, _ := domain.DecodeFields[domain.MessageFields](m)
		attached, content, err := conversation.PromptAttachments(attachDir, sessionDir, m, f.Attachments)
		if err != nil {
			return MessagesPrompt{}, err
		}
		batch.Attachments = append(batch.Attachments, content...)
		if f.Context != "" {
			msgCtx = append(msgCtx, f.Context)
		}
		if m.Title == "" && m.Body == "" && attached == "" {
			continue // context only
		}
		// The envelope text is the title, the body on the next line and the
		// attachment lines, as the plain-text form had them.
		text := m.Title
		if m.Body != "" {
			text += "\n" + m.Body
		}
		text += attached
		elements = append(elements, conversation.MessageElement(f.From, m.ID, text))
		// Desk shows the original text, never the envelope.
		original := strings.TrimSpace(strings.Join([]string{m.Title, m.Body}, "\n") + attached)
		if f.From == "controller" {
			generated = append(generated, original)
		} else {
			presentation.Messages = append(presentation.Messages, rpc.PromptMessage{ID: m.ID, From: f.From, Text: original})
		}
	}

	batch.Body = PromptPart{Source: "messages", Text: conversation.Envelope(elements)}
	batch.Presentation, batch.context, batch.generated = presentation, msgCtx, generated
	return batch, nil
}

// Render returns the visible prompt and a separate model-only context.
func (batch MessagesPrompt) Render(parts []PromptPart) Prompt {
	p := Prompt{Text: JoinParts(parts), Attachments: batch.Attachments, Presentation: batch.Presentation}
	var background []PromptPart
	for _, part := range parts {
		if part.Source != "messages" {
			background = append(background, part)
		}
	}
	batch.Presentation.Context = strings.TrimSpace(JoinParts(background) + "\n\n" + strings.Join(batch.context, "\n\n") + "\n\n" + strings.Join(batch.generated, "\n\n"))

	if len(batch.context) > 0 {
		// A message with context is background for the model: the pool
		// prompt, rules and the context go in one block the conversation
		// view does not show, and only the message text stays visible.
		p.Text = JoinParts(parts[len(parts)-1:])
		p.Context = JoinParts(append(parts[:len(parts)-1:len(parts)-1], PromptPart{Text: strings.Join(batch.context, "\n\n")}))
	}
	return p
}
