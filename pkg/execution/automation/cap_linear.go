package automation

import "go.starlark.net/starlark"

// GraphQL runs linear.graphql(query, variables={}, team="", timeout="") and
// returns the data object. team (a key such as ENG) selects the identity. A
// transport error, a non-200 status or a response with errors raises, with
// Linear's error messages.
func linearGraphQL(host Host, fn *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
	return graphqlCall(host, fn, args, kwargs, "linear", "team", host.Options().Linear)
}
