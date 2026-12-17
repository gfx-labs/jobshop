package pack

// Placeholder is the load-time value of a var filled later (check
// output, scan vars): a reference to itself, left for the later render.
func Placeholder(name string) string {
	return "{{." + name + "}}"
}
