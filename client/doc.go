// Package client implements direct publication and subscription with automatic
// broker reconnection and a composed catalog from three local broker origins.
// Connect's context owns the session lifetime. Configure timing fields before
// connecting and close the client when finished. Prefer logical topic IDs over
// ambiguous names. Publish writes UDP best effort: a nil error does not acknowledge
// broker processing or subscriber delivery. Reconnection never replays publications.
// See docs/BIBLIOTECA.md for lifecycle examples and recovery semantics.
package client
