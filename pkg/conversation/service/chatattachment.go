package service

import (
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// The limits, layout and prompt blocks of message attachments are in
// pkg/conversation (JOB-171). The controller supplies the root and redactor.

// AttachmentDir keeps files outside agent-writable session mounts; they
// are reaped with the session.
func (c *Service) AttachmentDir(session string) string {
	return conversation.AttachmentDir(c.Root.Dir, session)
}

// saveAttachments writes files for a message of session, masking secrets
// in text documents first.
func (c *Service) saveAttachments(sc rpc.Whoami, session, message string, files []rpc.AttachmentContent) ([]domain.MessageAttachment, error) {
	return conversation.SaveAttachments(c.AttachmentDir(session), message, files, func(text *string) {
		c.RedactWrite(sc, "chat attachment", message, text)
	})
}
