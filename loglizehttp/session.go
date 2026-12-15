package loglizehttp

import "github.com/qoolize-tech/loglize-go"

func startSession(s *loglize.Scope) { loglize.StartRequestSession(s) }

func endSession(h *loglize.Hub, serverError bool) { loglize.EndRequestSession(h, serverError) }
