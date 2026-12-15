package domain

import "regexp"

var proseURL = regexp.MustCompile(`https?://[^\s<>"'()\[\]` + "`" + `]+`)

// LinkCandidates separates URLs from ticket prose before tracker matching.
func LinkCandidates(text string) []string {
	return proseURL.FindAllString(text, -1)
}
