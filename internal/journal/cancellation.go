package journal

func cancellationKey(requestID, endpointID string) string {
	return requestID + "/" + endpointID
}

// ClientID identifies the journal across WebSocket connections.
func (j *Journal) ClientID() (string, error) {
	j.mu.Lock()
	id := j.state.clientID
	j.mu.Unlock()
	if id != "" {
		return id, nil
	}
	err := j.commit(func(state *snapshot) error {
		if state.clientID == "" {
			var err error
			state.clientID, err = newAttemptID()
			if err != nil {
				return err
			}
		}
		id = state.clientID
		return nil
	})
	return id, err
}

// CancelEndpoint stops future attempts and reports when all earlier attempts have been acknowledged.
func (j *Journal) CancelEndpoint(requestID, endpointID string) (bool, error) {
	if !uuidCanonical.MatchString(requestID) || !uuid4.MatchString(endpointID) {
		return false, ErrInvalidReport
	}
	var ready bool
	err := j.commit(func(state *snapshot) error {
		state.cancelled[cancellationKey(requestID, endpointID)] = true
		if d := state.delivery(requestID, endpointID); d != nil && d.inflight != "" {
			return nil
		}
		for _, report := range state.reports {
			if report.requestID == requestID && report.endpointID == endpointID {
				return nil
			}
		}
		ready = true
		return nil
	})
	return ready && err == nil, err
}
